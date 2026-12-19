from dataclasses import dataclass
import logging
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

if __package__:
    from .hashing import redact_dsn
else:
    from hashing import redact_dsn


logger = logging.getLogger("timebook")


class ShardUnavailable(Exception):
    pass


class ResourceNotFound(Exception):
    pass


class SlotNotFound(Exception):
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

    def _connect(self, dsn: str):
        try:
            return psycopg.connect(
                dsn,
                connect_timeout=3,
                options="-c statement_timeout=5000 -c lock_timeout=4000",
            )
        except psycopg.Error as exc:
            logger.warning(
                "db_connect_failed instance=%s shard=%s dsn=%s",
                self.instance_id,
                self.shard_id,
                redact_dsn(dsn),
            )
            raise ShardUnavailable(f"Shard {self.shard_id} connection failed") from exc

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

    def _read_with_fallback(self, sql: str, params: tuple = (), prefer_replica: bool = True) -> list[dict]:
        dsn = self.replica_dsn if (prefer_replica and self.replica_dsn) else self.master_dsn
        try:
            with self._connect(dsn) as conn:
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
                    with self._connect(self.master_dsn) as conn:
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
        check_sql = "SELECT res_id, migrating FROM resources WHERE res_id = %s"
        rows = self._read_with_fallback(check_sql, (res_id,), prefer_replica=prefer_replica)
        if not rows:
            raise ResourceNotFound()
        if rows[0]["migrating"]:
            raise ShardUnavailable(f"Shard {self.shard_id} resource {res_id} migrating")

        sql = """
        SELECT
            sl.slot_id,
            sl.res_id,
            to_char(sl.slot_date, 'YYYY-MM-DD') AS date,
            sl.slot_time AS time,
            sl.capacity,
            COUNT(*) FILTER (WHERE s.state = 'free') AS free_seats
        FROM slots sl
        LEFT JOIN slot_seats s ON s.slot_id = sl.slot_id
        WHERE sl.res_id = %s
        GROUP BY sl.slot_id, sl.res_id, sl.slot_date, sl.slot_time, sl.capacity
        ORDER BY sl.slot_date, sl.slot_time, sl.slot_id
        """
        return self._read_with_fallback(sql, (res_id,), prefer_replica=prefer_replica)

    def _finish_idem(self, cur, request_id: str, status_code: int, payload: dict) -> OperationOutcome:
        cur.execute(
            """
            UPDATE idempotency_keys
            SET state = 'completed',
                status_code = %s,
                response_body = %s,
                retry_after = NULL,
                updated_at = clock_timestamp()
            WHERE request_id = %s
            """,
            (status_code, Jsonb(payload), request_id),
        )
        return OperationOutcome(status_code=status_code, payload=payload)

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

        try:
            with self._connect(self.master_dsn) as conn:
                with conn.cursor(row_factory=dict_row) as cur:
                    res = cur.execute(
                        "SELECT res_id, migrating FROM resources WHERE res_id = %s FOR SHARE",
                        (res_id,),
                    ).fetchone()
                    if not res:
                        raise ResourceNotFound()
                    if res["migrating"]:
                        raise ShardUnavailable(f"Shard {self.shard_id} resource {res_id} migrating")

                    inserted = cur.execute(
                        """
                        INSERT INTO idempotency_keys
                            (request_id, operation, resource_id, slot_id, user_id, request_hash, state, status_code, response_body, updated_at)
                        VALUES (%s, 'book', %s, %s, %s, %s, 'processing', NULL, NULL, clock_timestamp())
                        ON CONFLICT (request_id) DO NOTHING
                        RETURNING request_id
                        """,
                        (request_id, res_id, slot_id, user_id, request_hash),
                    ).fetchone()

                    if not inserted:
                        existing = cur.execute(
                            """
                            SELECT request_hash, state, status_code, response_body, retry_after
                            FROM idempotency_keys
                            WHERE request_id = %s
                            FOR UPDATE
                            """,
                            (request_id,),
                        ).fetchone()
                        if not existing:
                            raise ShardUnavailable(f"Shard {self.shard_id} idempotency state missing")
                        if existing["request_hash"] != request_hash:
                            raise IdempotencyConflict("request_id reused for different payload")
                        if existing["state"] == "completed":
                            return OperationOutcome(
                                status_code=int(existing["status_code"]),
                                payload=existing["response_body"] or {},
                                retry_after=existing["retry_after"],
                            )
                        return OperationOutcome(status_code=202, payload={"status": "processing"}, retry_after=2)

                    slot = cur.execute(
                        "SELECT slot_id, capacity FROM slots WHERE slot_id = %s AND res_id = %s FOR UPDATE",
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
                        return self._finish_idem(
                            cur,
                            request_id,
                            409,
                            {"detail": "already_booked", "booking_id": int(existing_booking["booking_id"])},
                        )

                    seat = cur.execute(
                        """
                        SELECT seat_no
                        FROM slot_seats
                        WHERE slot_id = %s AND state = 'free'
                        ORDER BY seat_no
                        LIMIT 1
                        FOR UPDATE
                        """,
                        (slot_id,),
                    ).fetchone()
                    if not seat:
                        return self._finish_idem(cur, request_id, 409, {"detail": "no_free_places"})

                    seat_no = int(seat["seat_no"])
                    booking_row = cur.execute(
                        """
                        INSERT INTO bookings (slot_id, seat_no, user_id, status)
                        VALUES (%s, %s, %s, 'confirmed')
                        RETURNING booking_id
                        """,
                        (slot_id, seat_no, user_id),
                    ).fetchone()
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
                        (user_id, booking_id, slot_id, seat_no),
                    )
                    payload = {"booking_id": booking_id, "slot_id": slot_id, "status": "confirmed"}
                    outcome = self._finish_idem(cur, request_id, 201, payload)
                    logger.info(
                        "op=book instance=%s shard=%s dsn=%s request_id=%s booking_id=%s",
                        self.instance_id,
                        self.shard_id,
                        redact_dsn(self.master_dsn),
                        request_id,
                        booking_id,
                    )
                    return outcome
        except (ResourceNotFound, SlotNotFound, IdempotencyConflict):
            raise
        except psycopg.Error as exc:
            raise ShardUnavailable(f"Shard {self.shard_id} booking failed") from exc