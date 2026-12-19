from contextlib import contextmanager
from dataclasses import dataclass
from time import monotonic, sleep
from datetime import datetime, timedelta
import logging
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

if __package__:
    from .hashing import redact_dsn
else:
    from hashing import redact_dsn


RESERVATION_TTL_SECONDS = 30
logger = logging.getLogger("timebook")


class ShardUnavailable(Exception):
    pass


class ResourceNotFound(Exception):
    pass


class SlotNotFound(Exception):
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
        booking_id_start: int = 1,
        instance_id: str = "timebook-1",
    ):
        self.shard_id = shard_id
        self.master_dsn = master_dsn
        self.replica_dsn = replica_dsn
        self.write_enabled = write_enabled
        self.booking_id_start = booking_id_start
        self.instance_id = instance_id

    def update_endpoints(
        self,
        master_dsn: str,
        replica_dsn: str | None = None,
        write_enabled: bool = True,
        booking_id_start: int | None = None,
    ) -> None:
        self.master_dsn = master_dsn
        self.replica_dsn = replica_dsn
        self.write_enabled = write_enabled
        if booking_id_start is not None:
            self.booking_id_start = booking_id_start

    def _connect(self, dsn: str, *, read_only: bool = False):
        try:
            return psycopg.connect(
                dsn,
                connect_timeout=2 if read_only else 3,
                options=("-c statement_timeout=2000 -c lock_timeout=1500" if read_only else
                         "-c statement_timeout=5000 -c lock_timeout=4000"),
            )
        except psycopg.Error as exc:
            logger.warning(
                "db_connect_failed instance=%s shard=%s dsn=%s",
                self.instance_id,
                self.shard_id,
                redact_dsn(dsn),
            )
            raise ShardUnavailable(f"Shard {self.shard_id} connection failed") from exc

    def _sync_replica_ready(self, conn, lsn=None) -> bool:
        row = conn.execute(
            """
            SELECT EXISTS (
                SELECT 1 FROM pg_stat_replication
                WHERE state = 'streaming' AND sync_state IN ('sync', 'quorum')
                  AND flush_lsn IS NOT NULL
                  AND (%s::pg_lsn IS NULL OR flush_lsn >= %s::pg_lsn)
            )
            """,
            (lsn, lsn),
        ).fetchone()
        return bool(row[0])

    @contextmanager
    def _write_connection(self):
        with self._connect(self.master_dsn) as conn:
            conn.autocommit = True
            if conn.execute("SELECT pg_is_in_recovery()").fetchone()[0]:
                raise ShardUnavailable(f"Shard {self.shard_id} master is in recovery")
            if self.replica_dsn and not self._sync_replica_ready(conn):
                raise ShardUnavailable(f"Shard {self.shard_id} has no synchronous replica")
            with conn.transaction():
                conn.execute("SET LOCAL synchronous_commit = 'on'")
                yield conn
            if self.replica_dsn:
                lsn = conn.execute("SELECT pg_current_wal_flush_lsn()").fetchone()[0]
                deadline = monotonic() + 2
                while not self._sync_replica_ready(conn, lsn):
                    if monotonic() >= deadline:
                        raise ShardUnavailable(f"Shard {self.shard_id} commit not confirmed by replica")
                    sleep(0.05)

    def initialize(self) -> None:
        ddl = f"""
        CREATE SEQUENCE IF NOT EXISTS bookings_id_seq START WITH {int(self.booking_id_start)};

        CREATE TABLE IF NOT EXISTS resources (
            res_id BIGINT PRIMARY KEY,
            title TEXT NOT NULL,
            migrating BOOLEAN NOT NULL DEFAULT FALSE
        );

        CREATE TABLE IF NOT EXISTS slots (
            slot_id BIGINT PRIMARY KEY,
            res_id BIGINT NOT NULL REFERENCES resources(res_id) ON DELETE CASCADE,
            slot_date DATE NOT NULL,
            slot_time TEXT NOT NULL,
            capacity INTEGER NOT NULL CHECK (capacity > 0)
        );

        CREATE TABLE IF NOT EXISTS slot_seats (
            slot_id BIGINT NOT NULL REFERENCES slots(slot_id) ON DELETE CASCADE,
            seat_no INTEGER NOT NULL CHECK (seat_no > 0),
            state TEXT NOT NULL DEFAULT 'free' CHECK (state IN ('free', 'reserved', 'booked')),
            reserved_by_user BIGINT NULL,
            reserved_request_id TEXT NULL,
            reserved_until TIMESTAMPTZ NULL,
            booked_by_user BIGINT NULL,
            booking_id BIGINT NULL,
            PRIMARY KEY (slot_id, seat_no)
        );

        CREATE TABLE IF NOT EXISTS bookings (
            booking_id BIGINT PRIMARY KEY DEFAULT nextval('bookings_id_seq'),
            slot_id BIGINT NOT NULL REFERENCES slots(slot_id) ON DELETE CASCADE,
            seat_no INTEGER NOT NULL,
            user_id BIGINT NOT NULL,
            status TEXT NOT NULL DEFAULT 'confirmed' CHECK (status IN ('confirmed', 'cancelled')),
            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT uq_booking_slot_seat UNIQUE (slot_id, seat_no),
            CONSTRAINT uq_booking_slot_user UNIQUE (slot_id, user_id)
        );

        CREATE TABLE IF NOT EXISTS idempotency_keys (
            request_id TEXT PRIMARY KEY,
            operation TEXT NOT NULL,
            resource_id BIGINT NOT NULL,
            slot_id BIGINT NULL,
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

    def _clock_now(self, cur) -> datetime:
        return cur.execute("SELECT clock_timestamp() AS ts").fetchone()["ts"]

    def _release_expired_seat_in_tx(self, cur, slot_id: int, seat_no: int, now: datetime) -> None:
        row = cur.execute(
            """
            SELECT state, reserved_request_id, reserved_until
            FROM slot_seats
            WHERE slot_id = %s AND seat_no = %s
            """,
            (slot_id, seat_no),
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
                WHERE slot_id = %s AND seat_no = %s
                """,
                (slot_id, seat_no),
            )
            if expired_req_id:
                cur.execute(
                    """
                    UPDATE idempotency_keys
                    SET state = 'completed',
                        status_code = 409,
                        response_body = %s,
                        retry_after = NULL,
                        updated_at = %s
                    WHERE request_id = %s AND state = 'processing'
                    """,
                    (Jsonb({"detail": "reservation_expired"}), now, expired_req_id),
                )

    def _finalize_existing_idem(self, cur, idem_row: dict) -> OperationOutcome:
        if idem_row["state"] == "completed":
            return OperationOutcome(
                status_code=int(idem_row["status_code"]),
                payload=idem_row["response_body"] or {},
                retry_after=idem_row["retry_after"],
            )

        slot_id = idem_row["slot_id"]
        req_id = idem_row["request_id"]
        if slot_id is None:
            return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)

        seat = cur.execute(
            """
            SELECT seat_no, state, reserved_until
            FROM slot_seats
            WHERE slot_id = %s AND reserved_request_id = %s
            """,
            (int(slot_id), req_id),
        ).fetchone()
        if seat and seat["state"] == "reserved":
            lock_key = f"seat:{int(slot_id)}:{int(seat['seat_no'])}"
            now = self._clock_now(cur)
            if seat["reserved_until"] is not None and seat["reserved_until"] > now:
                return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)
            locked = cur.execute(
                "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS locked", (lock_key,)
            ).fetchone()
            if not locked["locked"]:
                return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)
            now = self._clock_now(cur)
            fresh_idem = cur.execute(
                "SELECT * FROM idempotency_keys WHERE request_id = %s",
                (req_id,),
            ).fetchone()
            if fresh_idem and fresh_idem["state"] == "completed":
                return OperationOutcome(
                    status_code=int(fresh_idem["status_code"]),
                    payload=fresh_idem["response_body"] or {},
                    retry_after=fresh_idem["retry_after"],
                )
            fresh_seat = cur.execute(
                "SELECT state, reserved_request_id, reserved_until FROM slot_seats WHERE slot_id = %s AND seat_no = %s",
                (int(slot_id), int(seat["seat_no"])),
            ).fetchone()
            if (
                fresh_seat
                and fresh_seat["state"] == "reserved"
                and fresh_seat["reserved_request_id"] == req_id
                and fresh_seat["reserved_until"] is not None
                and fresh_seat["reserved_until"] <= now
            ):
                self._release_expired_seat_in_tx(cur, int(slot_id), int(seat["seat_no"]), now)
                return OperationOutcome(status_code=409, payload={"detail": "reservation_expired"})
            return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)

        return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)

    def _read_with_fallback(self, sql: str, params: tuple = (), prefer_replica: bool = True) -> list[dict]:
        dsn = self.replica_dsn if (prefer_replica and self.replica_dsn) else self.master_dsn
        try:
            with self._connect(dsn, read_only=True) as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    rows = cur.execute(sql, params).fetchall()
            logger.info(
                "op=read instance=%s shard=%s dsn=%s",
                self.instance_id,
                self.shard_id,
                redact_dsn(dsn),
            )
            return [dict(r) for r in rows]
        except (ShardUnavailable, psycopg.Error):
            if prefer_replica and self.replica_dsn and self.replica_dsn != self.master_dsn:
                try:
                    with self._connect(self.master_dsn, read_only=True) as conn:
                        with conn.cursor(row_factory=dict_row) as cur:
                            rows = cur.execute(sql, params).fetchall()
                    logger.info(
                        "op=read_fallback_master instance=%s shard=%s dsn=%s",
                        self.instance_id,
                        self.shard_id,
                        redact_dsn(self.master_dsn),
                    )
                    return [dict(r) for r in rows]
                except psycopg.Error as exc:
                    raise ShardUnavailable(f"Shard {self.shard_id} fallback read failed") from exc
            raise ShardUnavailable(f"Shard {self.shard_id} read failed")

    def list_resources(self, prefer_replica: bool = True) -> list[dict]:
        sql = """
        SELECT res_id, title
        FROM resources
        WHERE migrating = FALSE
        ORDER BY res_id
        """
        return self._read_with_fallback(sql, prefer_replica=prefer_replica)

    def get_schedule(self, res_id: int, prefer_replica: bool = True) -> list[dict]:
        sql = """
        SELECT
            sl.slot_id,
            r.res_id,
            to_char(sl.slot_date, 'YYYY-MM-DD') AS date,
            sl.slot_time AS time,
            sl.capacity,
            COUNT(*) FILTER (
                WHERE s.state = 'free'
                   OR (s.state = 'reserved' AND s.reserved_until <= clock_timestamp())
            ) AS free_seats
        FROM resources r
        LEFT JOIN slots sl ON sl.res_id = r.res_id
        LEFT JOIN slot_seats s ON s.slot_id = sl.slot_id
        WHERE r.res_id = %s
        GROUP BY sl.slot_id, r.res_id, sl.slot_date, sl.slot_time, sl.capacity
        ORDER BY sl.slot_date, sl.slot_time, sl.slot_id
        """
        rows = self._read_with_fallback(sql, (res_id,), prefer_replica=prefer_replica)
        if not rows:
            raise ResourceNotFound()
        return [row for row in rows if row["slot_id"] is not None]

    def create_booking(
        self,
        res_id: int,
        slot_id: int,
        user_id: int,
        request_id: str,
        request_hash: str,
    ) -> OperationOutcome:
        if not self.write_enabled:
            raise ShardUnavailable(f"Shard {self.shard_id} writes disabled")

        req_lock = f"idem:{request_id}"
        try:
            with self._write_connection() as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    locked = cur.execute(
                        "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS locked",
                        (req_lock,),
                    ).fetchone()
                    if not locked or not locked["locked"]:
                        return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)

                    # Completed results are read-only and can be returned even
                    # while the migration holds an exclusive resource lock.
                    idem = cur.execute(
                        "SELECT * FROM idempotency_keys WHERE request_id = %s",
                        (request_id,),
                    ).fetchone()
                    if idem and idem["state"] == "completed":
                        if idem["request_hash"] != request_hash:
                            raise IdempotencyConflict("request_id reused for different payload")
                        return self._finalize_existing_idem(cur, idem)

                    cur.execute("SELECT pg_advisory_xact_lock_shared(hashtext(%s))", (f"res:{res_id}",))
                    res = cur.execute(
                        "SELECT res_id, migrating FROM resources WHERE res_id = %s",
                        (res_id,),
                    ).fetchone()
                    if not res:
                        raise ResourceNotFound()

                    # Re-read after the resource lock: a prepared copy may
                    # have appeared or a pending reservation may have finished.
                    idem = cur.execute(
                        "SELECT * FROM idempotency_keys WHERE request_id = %s",
                        (request_id,),
                    ).fetchone()
                    if idem:
                        if idem["request_hash"] != request_hash:
                            raise IdempotencyConflict("request_id reused for different payload")
                        return self._finalize_existing_idem(cur, idem)

                    # Previously accepted requests retain their result while new
                    # requests are blocked. No idempotency row is created for a
                    # temporary migration refusal.
                    if res["migrating"]:
                        raise ShardUnavailable(f"Shard {self.shard_id} resource {res_id} migrating")

                    slot = cur.execute(
                        "SELECT slot_id FROM slots WHERE slot_id = %s AND res_id = %s",
                        (slot_id, res_id),
                    ).fetchone()
                    if not slot:
                        raise SlotNotFound()

                    existing_booking = cur.execute(
                        """
                        SELECT booking_id
                        FROM bookings
                        WHERE slot_id = %s AND user_id = %s AND status = 'confirmed'
                        """,
                        (slot_id, user_id),
                    ).fetchone()
                    if existing_booking:
                        payload = {
                            "detail": "already_booked",
                            "booking_id": int(existing_booking["booking_id"]),
                        }
                        cur.execute(
                            """
                            INSERT INTO idempotency_keys
                                (request_id, operation, resource_id, slot_id, user_id, request_hash, state, status_code, response_body, updated_at)
                            VALUES (%s, 'book', %s, %s, %s, %s, 'completed', 409, %s, clock_timestamp())
                            """,
                            (request_id, res_id, slot_id, user_id, request_hash, Jsonb(payload)),
                        )
                        return OperationOutcome(status_code=409, payload=payload)

                    seats = cur.execute(
                        "SELECT seat_no FROM slot_seats WHERE slot_id = %s ORDER BY seat_no",
                        (slot_id,),
                    ).fetchall()

                    chosen_seat: int | None = None
                    for seat in seats:
                        seat_no = int(seat["seat_no"])
                        seat_lock = f"seat:{slot_id}:{seat_no}"
                        acquired = cur.execute(
                            "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS locked",
                            (seat_lock,),
                        ).fetchone()
                        if not acquired or not acquired["locked"]:
                            continue
                        now = self._clock_now(cur)
                        self._release_expired_seat_in_tx(cur, slot_id, seat_no, now)
                        fresh = cur.execute(
                            "SELECT state FROM slot_seats WHERE slot_id = %s AND seat_no = %s",
                            (slot_id, seat_no),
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
                                WHERE slot_id = %s AND seat_no = %s
                                """,
                                (user_id, request_id, reserved_until, slot_id, seat_no),
                            )
                            chosen_seat = seat_no
                            break

                    if chosen_seat is None:
                        payload = {"detail": "no_free_places"}
                        cur.execute(
                            """
                            INSERT INTO idempotency_keys
                                (request_id, operation, resource_id, slot_id, user_id, request_hash, state, status_code, response_body, updated_at)
                            VALUES (%s, 'book', %s, %s, %s, %s, 'completed', 409, %s, clock_timestamp())
                            """,
                            (request_id, res_id, slot_id, user_id, request_hash, Jsonb(payload)),
                        )
                        return OperationOutcome(status_code=409, payload=payload)

                    cur.execute(
                        """
                        INSERT INTO idempotency_keys
                            (request_id, operation, resource_id, slot_id, user_id, request_hash, state, status_code, response_body, retry_after, updated_at)
                        VALUES (%s, 'book', %s, %s, %s, %s, 'processing', 202, %s, 2, clock_timestamp())
                        """,
                        (request_id, res_id, slot_id, user_id, request_hash, Jsonb({"status": "processing"})),
                    )

            with self._write_connection() as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    # Do not let a delayed confirmation modify the old copy
                    # after migration has drained the reservations and copied it.
                    cur.execute("SELECT pg_advisory_xact_lock_shared(hashtext(%s))", (f"res:{res_id}",))
                    idem = cur.execute(
                        "SELECT * FROM idempotency_keys WHERE request_id = %s",
                        (request_id,),
                    ).fetchone()
                    if idem is None:
                        # The result may already have moved to another shard.
                        raise ShardUnavailable(f"Shard {self.shard_id} request moved")
                    if idem["request_hash"] != request_hash:
                        raise IdempotencyConflict("request_id reused for different payload")
                    if idem["state"] == "completed":
                        return self._finalize_existing_idem(cur, idem)

                    seat_lock = f"seat:{slot_id}:{chosen_seat}"
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (seat_lock,))
                    now = self._clock_now(cur)
                    seat_row = cur.execute(
                        """
                        SELECT state, reserved_by_user, reserved_request_id, reserved_until
                        FROM slot_seats
                        WHERE slot_id = %s AND seat_no = %s
                        """,
                        (slot_id, chosen_seat),
                    ).fetchone()
                    if (
                        not seat_row
                        or seat_row["state"] != "reserved"
                        or seat_row["reserved_request_id"] != request_id
                        or int(seat_row["reserved_by_user"]) != user_id
                        or (seat_row["reserved_until"] is not None and seat_row["reserved_until"] <= now)
                    ):
                        self._release_expired_seat_in_tx(cur, slot_id, chosen_seat, now)
                        payload = {"detail": "reservation_expired"}
                        cur.execute(
                            """
                            UPDATE idempotency_keys
                            SET state = 'completed',
                                status_code = 409,
                                response_body = %s,
                                retry_after = NULL,
                                updated_at = %s
                            WHERE request_id = %s AND state = 'processing'
                            """,
                            (Jsonb(payload), now, request_id),
                        )
                        return OperationOutcome(status_code=409, payload=payload)

                    booking_row = cur.execute(
                        """
                        INSERT INTO bookings (slot_id, seat_no, user_id, status)
                        VALUES (%s, %s, %s, 'confirmed')
                        ON CONFLICT DO NOTHING
                        RETURNING booking_id
                        """,
                        (slot_id, chosen_seat, user_id),
                    ).fetchone()
                    if not booking_row:
                        cur.execute(
                            """
                            UPDATE slot_seats
                            SET state = 'free',
                                reserved_by_user = NULL,
                                reserved_request_id = NULL,
                                reserved_until = NULL
                            WHERE slot_id = %s AND seat_no = %s
                            """,
                            (slot_id, chosen_seat),
                        )
                        existing = cur.execute(
                            "SELECT booking_id FROM bookings WHERE slot_id = %s AND user_id = %s AND status = 'confirmed'",
                            (slot_id, user_id),
                        ).fetchone()
                        payload = (
                            {"detail": "already_booked", "booking_id": int(existing["booking_id"])}
                            if existing
                            else {"detail": "no_free_places"}
                        )
                        cur.execute(
                            """
                            UPDATE idempotency_keys
                            SET state = 'completed',
                                status_code = 409,
                                response_body = %s,
                                retry_after = NULL,
                                updated_at = %s
                            WHERE request_id = %s
                            """,
                            (Jsonb(payload), now, request_id),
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
                        WHERE slot_id = %s AND seat_no = %s
                        """,
                        (user_id, booking_id, slot_id, chosen_seat),
                    )
                    payload = {"booking_id": booking_id, "slot_id": slot_id, "status": "confirmed"}
                    cur.execute(
                        """
                        UPDATE idempotency_keys
                        SET state = 'completed',
                            status_code = 201,
                            response_body = %s,
                            retry_after = NULL,
                            updated_at = %s
                        WHERE request_id = %s
                        """,
                        (Jsonb(payload), now, request_id),
                    )
                    logger.info(
                        "op=book instance=%s shard=%s dsn=%s request_id=%s booking_id=%s",
                        self.instance_id,
                        self.shard_id,
                        redact_dsn(self.master_dsn),
                        request_id,
                        booking_id,
                    )
                    return OperationOutcome(status_code=201, payload=payload)
        except (ResourceNotFound, SlotNotFound, IdempotencyConflict):
            raise
        except psycopg.Error as exc:
            raise ShardUnavailable(f"Shard {self.shard_id} booking failed") from exc
