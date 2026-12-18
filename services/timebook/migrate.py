import argparse
import time
from pathlib import Path
import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

if __package__:
    from .hashing import load_cluster_config
else:
    from hashing import load_cluster_config


def wait_and_expire_reservations(
    source_dsn: str,
    res_id: int,
    poll_interval: float = 0.2,
    timeout: float = 35.0,
) -> None:
    deadline = time.monotonic() + timeout
    while True:
        with psycopg.connect(source_dsn) as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                expired = cur.execute(
                    """
                    SELECT s.slot_id, s.seat_no, s.reserved_request_id
                    FROM slot_seats s
                    JOIN slots sl ON sl.slot_id = s.slot_id
                    WHERE sl.res_id = %s
                      AND s.state = 'reserved'
                      AND s.reserved_until IS NOT NULL
                      AND s.reserved_until <= clock_timestamp()
                    """,
                    (res_id,),
                ).fetchall()
                for row in expired:
                    lock_key = f"seat:{row['slot_id']}:{row['seat_no']}"
                    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (lock_key,))
                    cur.execute(
                        """
                        UPDATE slot_seats
                        SET state = 'free',
                            reserved_by_user = NULL,
                            reserved_request_id = NULL,
                            reserved_until = NULL
                        WHERE slot_id = %s AND seat_no = %s AND state = 'reserved'
                        """,
                        (row["slot_id"], row["seat_no"]),
                    )
                    if row["reserved_request_id"]:
                        cur.execute(
                            """
                            UPDATE idempotency_keys
                            SET state = 'completed',
                                status_code = 409,
                                response_body = %s,
                                retry_after = NULL,
                                updated_at = clock_timestamp()
                            WHERE request_id = %s AND state = 'processing'
                            """,
                            (Jsonb({"detail": "reservation_expired"}), row["reserved_request_id"]),
                        )

                active = cur.execute(
                    """
                    SELECT COUNT(*) AS cnt
                    FROM slot_seats s
                    JOIN slots sl ON sl.slot_id = s.slot_id
                    WHERE sl.res_id = %s
                      AND s.state = 'reserved'
                      AND (s.reserved_until IS NULL OR s.reserved_until > clock_timestamp())
                    """,
                    (res_id,),
                ).fetchone()
        if not active or int(active["cnt"]) == 0:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Active reservation timeout for resource {res_id}")
        time.sleep(poll_interval)


def migrate_resource(source_dsn: str, target_dsn: str, res_id: int) -> None:
    with psycopg.connect(source_dsn) as src_conn:
        src_conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"res:{res_id}",))
        src_conn.execute("UPDATE resources SET migrating = TRUE WHERE res_id = %s", (res_id,))
        src_conn.commit()

    wait_and_expire_reservations(source_dsn, res_id)

    with psycopg.connect(source_dsn) as src_conn, psycopg.connect(target_dsn) as dst_conn:
        with src_conn.cursor(row_factory=dict_row) as s_cur:
            res = s_cur.execute("SELECT * FROM resources WHERE res_id = %s", (res_id,)).fetchone()
            if not res:
                raise ValueError(f"Resource {res_id} not found in source shard")
            slots = s_cur.execute("SELECT * FROM slots WHERE res_id = %s ORDER BY slot_id", (res_id,)).fetchall()
            slot_ids = [int(sl["slot_id"]) for sl in slots]
            seats = (
                s_cur.execute(
                    "SELECT * FROM slot_seats WHERE slot_id = ANY(%s) ORDER BY slot_id, seat_no",
                    (slot_ids,),
                ).fetchall()
                if slot_ids
                else []
            )
            bookings = (
                s_cur.execute(
                    "SELECT * FROM bookings WHERE slot_id = ANY(%s) ORDER BY booking_id",
                    (slot_ids,),
                ).fetchall()
                if slot_ids
                else []
            )
            idem_rows = s_cur.execute(
                "SELECT * FROM idempotency_keys WHERE resource_id = %s",
                (res_id,),
            ).fetchall()

        with dst_conn.cursor() as d_cur:
            d_cur.execute(
                """
                INSERT INTO resources (res_id, title, migrating)
                VALUES (%s, %s, TRUE)
                ON CONFLICT (res_id) DO UPDATE SET title = EXCLUDED.title, migrating = TRUE
                """,
                (res["res_id"], res["title"]),
            )
            for sl in slots:
                d_cur.execute(
                    """
                    INSERT INTO slots (slot_id, res_id, slot_date, slot_time, capacity)
                    VALUES (%s, %s, %s, %s, %s)
                    ON CONFLICT (slot_id) DO NOTHING
                    """,
                    (sl["slot_id"], sl["res_id"], sl["slot_date"], sl["slot_time"], sl["capacity"]),
                )
            for seat in seats:
                d_cur.execute(
                    """
                    INSERT INTO slot_seats
                        (slot_id, seat_no, state, reserved_by_user, reserved_request_id, reserved_until, booked_by_user, booking_id)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (slot_id, seat_no) DO NOTHING
                    """,
                    (
                        seat["slot_id"],
                        seat["seat_no"],
                        seat["state"],
                        seat["reserved_by_user"],
                        seat["reserved_request_id"],
                        seat["reserved_until"],
                        seat["booked_by_user"],
                        seat["booking_id"],
                    ),
                )
            for booking in bookings:
                d_cur.execute(
                    """
                    INSERT INTO bookings (booking_id, slot_id, seat_no, user_id, status, created_at, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (booking_id) DO NOTHING
                    """,
                    (
                        booking["booking_id"],
                        booking["slot_id"],
                        booking["seat_no"],
                        booking["user_id"],
                        booking["status"],
                        booking["created_at"],
                        booking["updated_at"],
                    ),
                )
            for idem in idem_rows:
                d_cur.execute(
                    """
                    INSERT INTO idempotency_keys
                        (request_id, operation, resource_id, slot_id, user_id, request_hash, state, status_code, response_body, retry_after, updated_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (request_id) DO NOTHING
                    """,
                    (
                        idem["request_id"],
                        idem["operation"],
                        idem["resource_id"],
                        idem["slot_id"],
                        idem["user_id"],
                        idem["request_hash"],
                        idem["state"],
                        idem["status_code"],
                        Jsonb(idem["response_body"]) if idem["response_body"] is not None else None,
                        idem["retry_after"],
                        idem["updated_at"],
                    ),
                )
            d_cur.execute("UPDATE resources SET migrating = FALSE WHERE res_id = %s", (res_id,))
        dst_conn.commit()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--resource-id", type=int, required=True)
    args = parser.parse_args()

    ring, endpoints = load_cluster_config(args.config)
    target_shard = ring.get_shard(args.resource_id)
    target_dsn = endpoints[target_shard].master_dsn

    source_shard = None
    for shard_id, ep in endpoints.items():
        if shard_id == target_shard:
            continue
        with psycopg.connect(ep.master_dsn) as conn:
            row = conn.execute("SELECT 1 FROM resources WHERE res_id = %s", (args.resource_id,)).fetchone()
            if row:
                source_shard = shard_id
                break

    if not source_shard:
        print("Resource not in another shard")
        return 0

    migrate_resource(endpoints[source_shard].master_dsn, target_dsn, args.resource_id)
    print(f"Migrated resource {args.resource_id} from {source_shard} to {target_shard}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())