from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import psycopg
from psycopg.rows import dict_row


RESERVATION_TTL_SECONDS = 30


class ShardUnavailable(Exception):
    pass


class ResourceNotFound(Exception):
    pass


class BookingNotFound(Exception):
    pass


class BookingNotOwned(Exception):
    pass


class IdempotencyConflict(Exception):
    pass


@dataclass
class OperationOutcome:
    status_code: int
    payload: dict
    retry_after: int | None = None


class ShardRepository:
    def __init__(
        self,
        shard_id: str,
        master_dsn: str,
        replica_dsn: str | None = None,
        write_enabled: bool = True,
    ):
        self.shard_id = shard_id
        self.master_dsn = master_dsn
        self.replica_dsn = replica_dsn
        self.write_enabled = write_enabled

    def update_endpoints(
        self,
        master_dsn: str,
        replica_dsn: str | None = None,
        write_enabled: bool = True,
    ) -> None:
        self.master_dsn = master_dsn
        self.replica_dsn = replica_dsn
        self.write_enabled = write_enabled

    def _connect(self, dsn: str):
        try:
            return psycopg.connect(
                dsn,
                connect_timeout=3,
                options="-c statement_timeout=5000 -c lock_timeout=4000",
            )
        except psycopg.Error as exc:
            raise ShardUnavailable(f"Shard {self.shard_id} connection failed") from exc

    def initialize(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS resources (
            res_id BIGINT PRIMARY KEY,
            title TEXT NOT NULL,
            slot_date DATE NOT NULL,
            slot_time TEXT NOT NULL,
            capacity INTEGER NOT NULL CHECK (capacity > 0),
            migrating BOOLEAN NOT NULL DEFAULT FALSE
        );

        CREATE TABLE IF NOT EXISTS slot_seats (
            res_id BIGINT NOT NULL REFERENCES resources(res_id) ON DELETE CASCADE,
            seat_no INTEGER NOT NULL CHECK (seat_no > 0),
            state TEXT NOT NULL DEFAULT 'free' CHECK (state IN ('free', 'reserved', 'booked')),
            reserved_by_user BIGINT NULL,
            reserved_request_id TEXT NULL,
            reserved_until TIMESTAMPTZ NULL,
            booked_by_user BIGINT NULL,
            booking_id BIGINT NULL,
            PRIMARY KEY (res_id, seat_no)
        );

        CREATE TABLE IF NOT EXISTS bookings (
            booking_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            res_id BIGINT NOT NULL REFERENCES resources(res_id) ON DELETE CASCADE,
            seat_no INTEGER NOT NULL,
            user_id BIGINT NOT NULL,
            status TEXT NOT NULL DEFAULT 'confirmed' CHECK (status IN ('confirmed', 'cancelled')),
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT uq_booking_res_seat UNIQUE (res_id, seat_no),
            CONSTRAINT uq_booking_res_user UNIQUE (res_id, user_id)
        );

        CREATE TABLE IF NOT EXISTS idempotency_keys (
            request_id TEXT PRIMARY KEY,
            operation TEXT NOT NULL,
            resource_id BIGINT NOT NULL,
            user_id BIGINT NOT NULL,
            request_hash TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('processing', 'completed')),
            status_code INTEGER NULL,
            response_body JSONB NULL,
            retry_after INTEGER NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        """
        try:
            with self._connect(self.master_dsn) as conn:
                conn.execute(ddl)
        except psycopg.Error as exc:
            raise ShardUnavailable(f"Shard {self.shard_id} init failed") from exc

    def _release_expired_seat_in_tx(self, cur, res_id: int, seat_no: int, now: datetime) -> None:
        row = cur.execute(
            """
            SELECT state, reserved_request_id, reserved_until
            FROM slot_seats
            WHERE res_id = %s AND seat_no = %s
            """,
            (res_id, seat_no),
        ).fetchone()
        if (
            row
            and row["state"] == "reserved"
            and row["reserved_until"] is not None
            and row["reserved_until"] <= now
        ):
            expired_req_id = row["reserved_request_id"]
            cur.execute(
                """
                UPDATE slot_seats
                SET state = 'free',
                    reserved_by_user = NULL,
                    reserved_request_id = NULL,
                    reserved_until = NULL
                WHERE res_id = %s AND seat_no = %s
                """,
                (res_id, seat_no),
            )
            if expired_req_id:
                cur.execute(
                    """
                    UPDATE idempotency_keys
                    SET state = 'completed',
                        status_code = 409,
                        response_body = %s::jsonb,
                        retry_after = NULL,
                        updated_at = %s
                    WHERE request_id = %s AND state = 'processing'
                    """,
                    (json.dumps({"detail": "reservation_expired"}), now, expired_req_id),
                )

    def _finalize_existing_idem(self, cur, idem_row: dict, now: datetime) -> OperationOutcome:
        if idem_row["state"] == "completed":
            return OperationOutcome(
                status_code=int(idem_row["status_code"]),
                payload=idem_row["response_body"] or {},
                retry_after=idem_row["retry_after"],
            )

        res_id = int(idem_row["resource_id"])
        req_id = idem_row["request_id"]
        seat = cur.execute(
            """
            SELECT seat_no, state, reserved_until
            FROM slot_seats
            WHERE res_id = %s AND reserved_request_id = %s
            """,
            (res_id, req_id),
        ).fetchone()
        if seat and seat["state"] == "reserved":
            if seat["reserved_until"] is not None and seat["reserved_until"] <= now:
                lock_key = f"seat:{res_id}:{seat['seat_no']}"
                cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (lock_key,))
                self._release_expired_seat_in_tx(cur, res_id, int(seat["seat_no"]), now)
                payload = {"detail": "reservation_expired"}
                cur.execute(
                    """
                    UPDATE idempotency_keys
                    SET state = 'completed',
                        status_code = 409,
                        response_body = %s::jsonb,
                        retry_after = NULL,
                        updated_at = %s
                    WHERE request_id = %s
                    """,
                    (json.dumps(payload), now, req_id),
                )
                return OperationOutcome(status_code=409, payload=payload)
            return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)

        return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)

    def list_resources(self, prefer_replica: bool = True) -> list[dict]:
        sql = """
        SELECT
            r.res_id,
            to_char(r.slot_date, 'YYYY-MM-DD') AS date,
            r.slot_time AS time,
            r.title,
            r.capacity,
            COUNT(*) FILTER (
                WHERE s.state = 'free'
                   OR (s.state = 'reserved' AND s.reserved_until <= CURRENT_TIMESTAMP)
            ) AS free_places
        FROM resources r
        LEFT JOIN slot_seats s ON s.res_id = r.res_id
        GROUP BY r.res_id, r.title, r.slot_date, r.slot_time, r.capacity
        ORDER BY r.res_id
        """
        dsn = self.replica_dsn if (prefer_replica and self.replica_dsn) else self.master_dsn
        try:
            with self._connect(dsn) as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    rows = cur.execute(sql).fetchall()
            return [dict(r) for r in rows]
        except ShardUnavailable:
            if prefer_replica and self.replica_dsn and self.replica_dsn != self.master_dsn:
                with self._connect(self.master_dsn) as conn:
                    with conn.cursor(row_factory=dict_row) as cur:
                        rows = cur.execute(sql).fetchall()
                return [dict(r) for r in rows]
            raise
        except psycopg.Error as exc:
            raise ShardUnavailable(f"Shard {self.shard_id} query failed") from exc

    def create_booking(
        self,
        res_id: int,
        user_id: int,
        request_id: str,
        request_hash: str,
    ) -> OperationOutcome:
        if not self.write_enabled:
            raise ShardUnavailable(f"Shard {self.shard_id} writes disabled")

        now = datetime.now(timezone.utc)
        req_lock = f"idem:{request_id}"
        try:
            with self._connect(self.master_dsn) as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    locked = cur.execute(
                        "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS locked",
                        (req_lock,),
                    ).fetchone()
                    if not locked or not locked["locked"]:
                        return OperationOutcome(
                            status_code=202,
                            payload={"status": "processing"},
                            retry_after=2,
                        )

                    idem = cur.execute(
                        "SELECT * FROM idempotency_keys WHERE request_id = %s",
                        (request_id,),
                    ).fetchone()
                    if idem:
                        if idem["request_hash"] != request_hash:
                            raise IdempotencyConflict("request_id reused for different payload")
                        return self._finalize_existing_idem(cur, idem, now)

                    res = cur.execute(
                        "SELECT res_id, migrating FROM resources WHERE res_id = %s",
                        (res_id,),
                    ).fetchone()
                    if not res:
                        raise ResourceNotFound()
                    if res["migrating"]:
                        payload = {"detail": "timebook_unavailable", "reason": "resource_migrating"}
                        cur.execute(
                            """
                            INSERT INTO idempotency_keys
                                (request_id, operation, resource_id, user_id, request_hash, state, status_code, response_body, updated_at)
                            VALUES (%s, 'book', %s, %s, %s, 'completed', 503, %s::jsonb, %s)
                            """,
                            (request_id, res_id, user_id, request_hash, json.dumps(payload), now),
                        )
                        return OperationOutcome(status_code=503, payload=payload)

                    existing_booking = cur.execute(
                        """
                        SELECT booking_id
                        FROM bookings
                        WHERE res_id = %s AND user_id = %s AND status = 'confirmed'
                        """,
                        (res_id, user_id),
                    ).fetchone()
                    if existing_booking:
                        payload = {
                            "detail": "already_booked",
                            "booking_id": int(existing_booking["booking_id"]),
                        }
                        cur.execute(
                            """
                            INSERT INTO idempotency_keys
                                (request_id, operation, resource_id, user_id, request_hash, state, status_code, response_body, updated_at)
                            VALUES (%s, 'book', %s, %s, %s, 'completed', 409, %s::jsonb, %s)
                            """,
                            (request_id, res_id, user_id, request_hash, json.dumps(payload), now),
                        )
                        return OperationOutcome(status_code=409, payload=payload)

                    seats = cur.execute(
                        """
                        SELECT seat_no, state, reserved_until
                        FROM slot_seats
                        WHERE res_id = %s
                        ORDER BY seat_no
                        """,
                        (res_id,),
                    ).fetchall()

                    chosen_seat: int | None = None
                    for seat in seats:
                        seat_no = int(seat["seat_no"])
                        seat_lock = f"seat:{res_id}:{seat_no}"
                        acquired = cur.execute(
                            "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS locked",
                            (seat_lock,),
                        ).fetchone()
                        if not acquired or not acquired["locked"]:
                            continue
                        self._release_expired_seat_in_tx(cur, res_id, seat_no, now)
                        fresh = cur.execute(
                            "SELECT state FROM slot_seats WHERE res_id = %s AND seat_no = %s",
                            (res_id, seat_no),
                        ).fetchone()
                        if fresh and fresh["state"] == "free":
                            reserved_until = now + timedelta(seconds=RESERVATION_TTL_SECONDS)
                            cur.execute(
                                """
                                UPDATE slot_seats
                                SET state = 'reserved',
                                    reserved_by_user = %s,
                                    reserved_request_id = %s,
                                    reserved_until = %s
                                WHERE res_id = %s AND seat_no = %s
                                """,
                                (user_id, request_id, reserved_until, res_id, seat_no),
                            )
                            chosen_seat = seat_no
                            break

                    if chosen_seat is None:
                        payload = {"detail": "no_free_places"}
                        cur.execute(
                            """
                            INSERT INTO idempotency_keys
                                (request_id, operation, resource_id, user_id, request_hash, state, status_code, response_body, updated_at)
                            VALUES (%s, 'book', %s, %s, %s, 'completed', 409, %s::jsonb, %s)
                            """,
                            (request_id, res_id, user_id, request_hash, json.dumps(payload), now),
                        )
                        return OperationOutcome(status_code=409, payload=payload)

                    cur.execute(
                        """
                        INSERT INTO idempotency_keys
                            (request_id, operation, resource_id, user_id, request_hash, state, status_code, response_body, retry_after, updated_at)
                        VALUES (%s, 'book', %s, %s, %s, 'processing', 202, %s::jsonb, 2, %s)
                        """,
                        (request_id, res_id, user_id, request_hash, json.dumps({"status": "processing"}), now),
                    )

            with self._connect(self.master_dsn) as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    seat_lock = f"seat:{res_id}:{chosen_seat}"
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (seat_lock,))
                    seat_row = cur.execute(
                        """
                        SELECT state, reserved_by_user, reserved_request_id, reserved_until
                        FROM slot_seats
                        WHERE res_id = %s AND seat_no = %s
                        """,
                        (res_id, chosen_seat),
                    ).fetchone()
                    if (
                        not seat_row
                        or seat_row["state"] != "reserved"
                        or seat_row["reserved_request_id"] != request_id
                        or int(seat_row["reserved_by_user"]) != user_id
                        or (seat_row["reserved_until"] is not None and seat_row["reserved_until"] <= now)
                    ):
                        self._release_expired_seat_in_tx(cur, res_id, chosen_seat, now)
                        payload = {"detail": "reservation_expired"}
                        cur.execute(
                            """
                            UPDATE idempotency_keys
                            SET state = 'completed',
                                status_code = 409,
                                response_body = %s::jsonb,
                                retry_after = NULL,
                                updated_at = %s
                            WHERE request_id = %s
                            """,
                            (json.dumps(payload), now, request_id),
                        )
                        return OperationOutcome(status_code=409, payload=payload)

                    booking_row = cur.execute(
                        """
                        INSERT INTO bookings (res_id, seat_no, user_id, status)
                        VALUES (%s, %s, %s, 'confirmed')
                        ON CONFLICT DO NOTHING
                        RETURNING booking_id
                        """,
                        (res_id, chosen_seat, user_id),
                    ).fetchone()
                    if not booking_row:
                        cur.execute(
                            """
                            UPDATE slot_seats
                            SET state = 'free',
                                reserved_by_user = NULL,
                                reserved_request_id = NULL,
                                reserved_until = NULL
                            WHERE res_id = %s AND seat_no = %s
                            """,
                            (res_id, chosen_seat),
                        )
                        payload = {"detail": "no_free_places"}
                        cur.execute(
                            """
                            UPDATE idempotency_keys
                            SET state = 'completed',
                                status_code = 409,
                                response_body = %s::jsonb,
                                retry_after = NULL,
                                updated_at = %s
                            WHERE request_id = %s
                            """,
                            (json.dumps(payload), now, request_id),
                        )
                        return OperationOutcome(status_code=409, payload=payload)

                    booking_id = int(booking_row["booking_id"])
                    cur.execute(
                        """
                        UPDATE slot_seats
                        SET state = 'booked',
                            booked_by_user = %s,
                            booking_id = %s,
                            reserved_by_user = NULL,
                            reserved_request_id = NULL,
                            reserved_until = NULL
                        WHERE res_id = %s AND seat_no = %s
                        """,
                        (user_id, booking_id, res_id, chosen_seat),
                    )
                    payload = {"booking_id": booking_id, "status": "confirmed"}
                    cur.execute(
                        """
                        UPDATE idempotency_keys
                        SET state = 'completed',
                            status_code = 201,
                            response_body = %s::jsonb,
                            retry_after = NULL,
                            updated_at = %s
                        WHERE request_id = %s
                        """,
                        (json.dumps(payload), now, request_id),
                    )
                    return OperationOutcome(status_code=201, payload=payload)
        except (ResourceNotFound, IdempotencyConflict):
            raise
        except psycopg.Error as exc:
            raise ShardUnavailable(f"Shard {self.shard_id} booking failed") from exc

    def cancel_booking(
        self,
        booking_id: int,
        res_id: int,
        user_id: int,
        request_id: str,
        request_hash: str,
    ) -> OperationOutcome:
        if not self.write_enabled:
            raise ShardUnavailable(f"Shard {self.shard_id} writes disabled")

        now = datetime.now(timezone.utc)
        req_lock = f"idem:{request_id}"
        try:
            with self._connect(self.master_dsn) as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    locked = cur.execute(
                        "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS locked",
                        (req_lock,),
                    ).fetchone()
                    if not locked or not locked["locked"]:
                        return OperationOutcome(
                            status_code=202,
                            payload={"status": "processing"},
                            retry_after=2,
                        )

                    idem = cur.execute(
                        "SELECT * FROM idempotency_keys WHERE request_id = %s",
                        (request_id,),
                    ).fetchone()
                    if idem:
                        if idem["request_hash"] != request_hash:
                            raise IdempotencyConflict("request_id reused for different payload")
                        return self._finalize_existing_idem(cur, idem, now)

                    res = cur.execute(
                        "SELECT res_id, migrating FROM resources WHERE res_id = %s",
                        (res_id,),
                    ).fetchone()
                    if not res:
                        raise ResourceNotFound()
                    if res["migrating"]:
                        payload = {"detail": "timebook_unavailable", "reason": "resource_migrating"}
                        cur.execute(
                            """
                            INSERT INTO idempotency_keys
                                (request_id, operation, resource_id, user_id, request_hash, state, status_code, response_body, updated_at)
                            VALUES (%s, 'cancel', %s, %s, %s, 'completed', 503, %s::jsonb, %s)
                            """,
                            (request_id, res_id, user_id, request_hash, json.dumps(payload), now),
                        )
                        return OperationOutcome(status_code=503, payload=payload)

                    booking = cur.execute(
                        """
                        SELECT booking_id, res_id, seat_no, user_id, status
                        FROM bookings
                        WHERE booking_id = %s AND res_id = %s
                        """,
                        (booking_id, res_id),
                    ).fetchone()
                    if not booking:
                        raise BookingNotFound()
                    if int(booking["user_id"]) != user_id:
                        raise BookingNotOwned()

                    seat_lock = f"seat:{res_id}:{booking['seat_no']}"
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (seat_lock,))
                    cur.execute(
                        """
                        UPDATE bookings
                        SET status = 'cancelled', updated_at = %s
                        WHERE booking_id = %s
                        """,
                        (now, booking_id),
                    )
                    cur.execute(
                        """
                        UPDATE slot_seats
                        SET state = 'free',
                            booked_by_user = NULL,
                            booking_id = NULL,
                            reserved_by_user = NULL,
                            reserved_request_id = NULL,
                            reserved_until = NULL
                        WHERE res_id = %s AND seat_no = %s
                        """,
                        (res_id, booking["seat_no"]),
                    )
                    payload = {
                        "booking_id": int(booking_id),
                        "resource_id": int(res_id),
                        "status": "cancelled",
                    }
                    cur.execute(
                        """
                        INSERT INTO idempotency_keys
                            (request_id, operation, resource_id, user_id, request_hash, state, status_code, response_body, updated_at)
                        VALUES (%s, 'cancel', %s, %s, %s, 'completed', 200, %s::jsonb, %s)
                        """,
                        (request_id, res_id, user_id, request_hash, json.dumps(payload), now),
                    )
                    return OperationOutcome(status_code=200, payload=payload)
        except (ResourceNotFound, BookingNotFound, BookingNotOwned, IdempotencyConflict):
            raise
        except psycopg.Error as exc:
            raise ShardUnavailable(f"Shard {self.shard_id} cancel failed") from exc