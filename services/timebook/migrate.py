"""Prepare, verify and activate a migration of TimeBook resources."""
import argparse
import json
import os
import stat
import tempfile
import time
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import httpx
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

if __package__:
    from .database import ShardRepository
    from .hashing import (
        ConsistentHashRing, ShardEndpoints,
        parse_cluster_config, routing_revision,
    )
else:
    from database import ShardRepository
    from hashing import (
        ConsistentHashRing, ShardEndpoints,
        parse_cluster_config, routing_revision,
    )


class MigrationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Migration:
    res_id: int
    source: ShardEndpoints
    target: ShardEndpoints
    delete_source: bool = True


def repo(endpoint: ShardEndpoints) -> ShardRepository:
    return ShardRepository(endpoint.shard_id, endpoint.master_dsn, endpoint.replica_dsn)


def atomic_write_json(path: Path, data: dict) -> None:
    # The temporary file must be in the same directory as the live file.
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=f".{path.name}.", delete=False) as file:
            tmp_path = Path(file.name)
            json.dump(data, file, indent=2, ensure_ascii=False)
            file.write("\n")
            file.flush()
            os.fsync(file.fileno())
        # Preserve the shared config's permissions when replacing it. The
        # newly created migration journal keeps its restrictive default mode.
        if path.exists():
            os.chmod(tmp_path, stat.S_IMODE(path.stat().st_mode))
        os.replace(tmp_path, path)
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


ROLE_FIELDS = ("master_dsn", "replica_dsn", "write_enabled")


def with_live_roles(config: dict, live: dict) -> dict:
    """Keep the shard layout but use the current roles of retained shards."""
    result = deepcopy(config)
    for shard_id, shard in result["shards"].items():
        if shard_id not in live["shards"]:
            continue
        active = live["shards"][shard_id]
        for field in ROLE_FIELDS:
            if field in active:
                shard[field] = active[field]
            else:
                shard.pop(field, None)
    return result


def same_config_except_roles(first: dict, second: dict) -> bool:
    return with_live_roles(first, second) == second


@contextmanager
def exclusive_lock(path: Path, busy_message: str):
    try:
        file = path.open("x", encoding="utf-8")
    except FileExistsError as exc:
        raise MigrationError(busy_message) from exc
    try:
        with file:
            file.write(f"TimeBook migration PID {os.getpid()}\n")
        yield
    finally:
        path.unlink(missing_ok=True)


def lock_resource(conn, res_id: int) -> None:
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"res:{res_id}",))


def freeze_source(migration: Migration) -> None:
    with repo(migration.source)._write_connection() as conn:
        lock_resource(conn, migration.res_id)
        status = conn.execute(
            "SELECT migrating FROM resources WHERE res_id = %s", (migration.res_id,)
        ).fetchone()
        if status is None:
            raise MigrationError(f"Resource {migration.res_id} not found on source")
        if not status[0]:
            conn.execute("UPDATE resources SET migrating = TRUE WHERE res_id = %s", (migration.res_id,))


def wait_and_expire_reservations(
    source_dsn: str,
    res_id: int,
    poll_interval: float = 0.2,
    timeout: float = 35.0,
    *,
    source_replica_dsn: str | None = None,
) -> None:
    source = ShardRepository("migration-source", source_dsn, source_replica_dsn)
    deadline = time.monotonic() + timeout
    while True:
        with source._write_connection() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute("SELECT pg_advisory_xact_lock_shared(hashtext(%s))", (f"res:{res_id}",))
                expired = cur.execute(
                    """
                    SELECT s.slot_id, s.seat_no
                    FROM slot_seats s JOIN slots sl ON sl.slot_id = s.slot_id
                    WHERE sl.res_id = %s AND s.state = 'reserved'
                      AND s.reserved_until <= clock_timestamp()
                    ORDER BY s.slot_id, s.seat_no
                    """,
                    (res_id,),
                ).fetchall()
                for row in expired:
                    lock_key = f"seat:{row['slot_id']}:{row['seat_no']}"
                    acquired = cur.execute(
                        "SELECT pg_try_advisory_xact_lock(hashtext(%s)) AS locked", (lock_key,)
                    ).fetchone()
                    if acquired["locked"]:
                        # Recheck the seat under the very same lock as booking
                        # confirmation and store the expiry result with its release.
                        source._release_expired_seat_in_tx(
                            cur, row["slot_id"], row["seat_no"], source._clock_now(cur)
                        )
                active = cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1 FROM slot_seats s JOIN slots sl ON sl.slot_id = s.slot_id
                        WHERE sl.res_id = %s AND s.state = 'reserved'
                    ) OR EXISTS (
                        SELECT 1 FROM idempotency_keys WHERE resource_id = %s AND state = 'processing'
                    ) AS pending
                    """,
                    (res_id, res_id),
                ).fetchone()["pending"]
        if not active:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Unfinished reservations or requests for resource {res_id}")
        time.sleep(poll_interval)


# The order also respects foreign keys when inserting a copy.
COLUMNS = {
    "resources": ("res_id", "title", "migrating"),
    "slots": ("slot_id", "res_id", "slot_date", "slot_time", "capacity"),
    "slot_seats": ("slot_id", "seat_no", "state", "reserved_by_user", "reserved_request_id",
                   "reserved_until", "booked_by_user", "booking_id"),
    "bookings": ("booking_id", "slot_id", "seat_no", "user_id", "status", "created_at", "updated_at"),
    "idempotency_keys": ("request_id", "operation", "resource_id", "slot_id", "user_id", "request_hash",
                         "state", "status_code", "response_body", "retry_after", "updated_at"),
}


def snapshot(conn, res_id: int) -> dict[str, list[dict]]:
    queries = {
        "resources": "SELECT * FROM resources WHERE res_id = %s",
        "slots": "SELECT * FROM slots WHERE res_id = %s ORDER BY slot_id",
        "slot_seats": """SELECT s.* FROM slot_seats s JOIN slots sl ON sl.slot_id = s.slot_id
                         WHERE sl.res_id = %s ORDER BY s.slot_id, s.seat_no""",
        "bookings": """SELECT b.* FROM bookings b JOIN slots sl ON sl.slot_id = b.slot_id
                       WHERE sl.res_id = %s ORDER BY b.booking_id""",
        "idempotency_keys": "SELECT * FROM idempotency_keys WHERE resource_id = %s ORDER BY request_id",
    }
    with conn.cursor(row_factory=dict_row) as cur:
        return {table: cur.execute(query, (res_id,)).fetchall() for table, query in queries.items()}


def require_frozen(data: dict, res_id: int) -> None:
    resources = data["resources"]
    if len(resources) != 1 or not resources[0]["migrating"]:
        raise MigrationError(f"Resource {res_id} is not frozen")
    if any(row["state"] == "reserved" for row in data["slot_seats"]):
        raise MigrationError(f"Resource {res_id} still has reservations")
    if any(row["state"] != "completed" for row in data["idempotency_keys"]):
        raise MigrationError(f"Resource {res_id} still has unfinished requests")


def verify_copy(expected: dict, actual: dict, res_id: int) -> None:
    for table in COLUMNS:
        if expected[table] != actual[table]:
            raise MigrationError(
                f"Resource {res_id}: copied {table} differs from source "
                f"(source rows: {len(expected[table])}, target rows: {len(actual[table])})"
            )


def verify_active_copy(expected: dict, actual: dict, res_id: int) -> None:
    # After opening the target new bookings are legitimate. The transferred
    # resources, slots, confirmed bookings and completed request results must
    # still be present, including after failover between activation and cleanup.
    resources = [{**row, "migrating": False} for row in expected["resources"]]
    if resources != actual["resources"]:
        raise MigrationError(f"Resource {res_id}: activated resources differ from source")
    keys = {"slots": "slot_id", "bookings": "booking_id", "idempotency_keys": "request_id"}
    for table, key in keys.items():
        target_rows = {row[key]: row for row in actual[table]}
        if any(target_rows.get(row[key]) != row for row in expected[table]):
            raise MigrationError(f"Resource {res_id}: activated {table} lost transferred data")
    seats = {(row["slot_id"], row["seat_no"]): row for row in actual["slot_seats"]}
    for row in expected["slot_seats"]:
        target = seats.get((row["slot_id"], row["seat_no"]))
        if target is None or (row["state"] == "booked" and target != row):
            raise MigrationError(f"Resource {res_id}: activated slot_seats lost transferred data")


def copy_rows(conn, data: dict) -> None:
    with conn.cursor() as cur:
        for table, columns in COLUMNS.items():
            # Names come only from the fixed schema above. Existing rows are
            # allowed for a retry, but their contents must match exactly.
            statement = (
                f"INSERT INTO {table} ({', '.join(columns)}) "
                f"VALUES ({', '.join(['%s'] * len(columns))}) ON CONFLICT DO NOTHING"
            )
            for row in data[table]:
                values = tuple(Jsonb(row[col]) if col == "response_body" and row[col] is not None
                               else row[col] for col in columns)
                cur.execute(statement, values)


def lock_booking_sequence(conn) -> None:
    # ALTER SEQUENCE acquires a lock that prevents concurrent nextval/setval
    # until this transaction ends. The TimeBook schema uses a non-cycling
    # sequence with increment and cache size of one.
    conn.execute("ALTER SEQUENCE bookings_id_seq NO CYCLE")
    increment, cache = conn.execute(
        """SELECT seqincrement, seqcache FROM pg_sequence
           WHERE seqrelid = 'bookings_id_seq'::regclass"""
    ).fetchone()
    if increment != 1 or cache != 1:
        raise MigrationError("bookings_id_seq must use increment 1 and cache 1")


def advance_booking_sequence(conn) -> None:
    # The caller already holds the sequence lock. Consider both the largest
    # booking ID and numbers already allocated by concurrent transactions.
    last_value, is_called = conn.execute(
        "SELECT last_value, is_called FROM bookings_id_seq"
    ).fetchone()
    next_value = last_value + int(is_called)
    highest_id = conn.execute("SELECT MAX(booking_id) FROM bookings").fetchone()[0]
    if highest_id is not None and highest_id >= next_value:
        # RESTART is transactional: a failed migration rolls this back with
        # its inserted rows. The next nextval will return highest_id + 1.
        conn.execute(sql.SQL("ALTER SEQUENCE bookings_id_seq RESTART WITH {}").format(
            sql.Literal(highest_id + 1)
        ))


def prepare_migration(migration: Migration) -> None:
    if migration.source.master_dsn == migration.target.master_dsn:
        raise MigrationError("Source and target must be different shards")
    if not migration.target.write_enabled:
        raise MigrationError(f"Target shard {migration.target.shard_id} is not writable")
    res_id = migration.res_id
    freeze_source(migration)
    wait_and_expire_reservations(
        migration.source.master_dsn, res_id, source_replica_dsn=migration.source.replica_dsn,
    )
    with repo(migration.source)._write_connection() as src_conn:
        lock_resource(src_conn, res_id)
        expected = snapshot(src_conn, res_id)
        require_frozen(expected, res_id)
        with repo(migration.target)._write_connection() as dst_conn:
            lock_resource(dst_conn, res_id)
            if expected["bookings"]:
                lock_booking_sequence(dst_conn)
            copy_rows(dst_conn, expected)
            # In case of any discrepancy the destination transaction rolls back.
            verify_copy(expected, snapshot(dst_conn, res_id), res_id)
            if expected["bookings"]:
                advance_booking_sequence(dst_conn)
        # _write_connection has committed the verified copy and checked
        # synchronous replication, where configured. Both copies remain frozen.


def migrate_resource(source_dsn: str, target_dsn: str, res_id: int, delete_source: bool = True,
                     *, source_replica_dsn: str | None = None,
                     target_replica_dsn: str | None = None) -> Migration:
    """Prepare a single copy. Activation and source cleanup require the CLI's routing barrier."""
    migration = Migration(res_id, ShardEndpoints("migration-source", source_dsn, source_replica_dsn),
                          ShardEndpoints("migration-target", target_dsn, target_replica_dsn), delete_source)
    prepare_migration(migration)
    return migration


def verify_prepared(migration: Migration) -> None:
    with repo(migration.source)._write_connection() as src_conn:
        lock_resource(src_conn, migration.res_id)
        expected = snapshot(src_conn, migration.res_id)
        require_frozen(expected, migration.res_id)
        with repo(migration.target)._write_connection() as dst_conn:
            lock_resource(dst_conn, migration.res_id)
            verify_copy(expected, snapshot(dst_conn, migration.res_id), migration.res_id)


def _activate_migration(migration: Migration, *, resume: bool = False) -> None:
    """Called only after all serving instances have acknowledged the new topology."""
    with repo(migration.source)._write_connection() as src_conn:
        lock_resource(src_conn, migration.res_id)
        expected = snapshot(src_conn, migration.res_id)
        require_frozen(expected, migration.res_id)
        with repo(migration.target)._write_connection() as dst_conn:
            lock_resource(dst_conn, migration.res_id)
            actual = snapshot(dst_conn, migration.res_id)
            if resume and actual["resources"] and not actual["resources"][0]["migrating"]:
                # The durable activation phase was saved before changing the flag.
                # A previous attempt may have committed it before being interrupted.
                verify_active_copy(expected, actual, migration.res_id)
                return
            verify_copy(expected, actual, migration.res_id)
            dst_conn.execute("UPDATE resources SET migrating = FALSE WHERE res_id = %s", (migration.res_id,))


def _cleanup_source(migration: Migration) -> None:
    if not migration.delete_source:
        return
    with repo(migration.source)._write_connection() as src_conn:
        lock_resource(src_conn, migration.res_id)
        data = snapshot(src_conn, migration.res_id)
        already_cleaned = not data["resources"] and not data["idempotency_keys"]
        if not already_cleaned:
            require_frozen(data, migration.res_id)
        with repo(migration.target)._write_connection() as dst_conn:
            lock_resource(dst_conn, migration.res_id)
            actual = snapshot(dst_conn, migration.res_id)
            if not actual["resources"] or actual["resources"][0]["migrating"]:
                raise MigrationError(f"Resource {migration.res_id} not active on target")
            if not already_cleaned:
                verify_active_copy(data, actual, migration.res_id)
        if already_cleaned:
            return  # cleanup already committed
        src_conn.execute("DELETE FROM idempotency_keys WHERE resource_id = %s", (migration.res_id,))
        src_conn.execute("DELETE FROM resources WHERE res_id = %s", (migration.res_id,))


def find_resources_to_migrate(old_endpoints: dict, new_ring: ConsistentHashRing,
                              old_ring: ConsistentHashRing | None = None) -> list[tuple[int, str, str]]:
    old_ring = old_ring or ConsistentHashRing(list(old_endpoints), new_ring.vnodes_per_shard)
    plan = []
    for shard_id, endpoint in old_endpoints.items():
        with repo(endpoint)._write_connection() as conn:
            rows = conn.execute("SELECT res_id FROM resources ORDER BY res_id").fetchall()
        for (res_id,) in rows:
            rid = int(res_id)
            if old_ring.get_shard(rid) != shard_id:
                continue  # retained copy from an earlier migration
            target_shard = new_ring.get_shard(rid)
            if target_shard != shard_id:
                plan.append((rid, shard_id, target_shard))
    return plan


def normalize_instance_urls(urls: list[str]) -> list[str]:
    normalized = [url.rstrip("/") for url in urls]
    for url in normalized:
        parts = urlsplit(url)
        if (parts.scheme not in {"http", "https"} or not parts.hostname or parts.path
                or parts.username or parts.password or parts.query or parts.fragment):
            raise MigrationError(f"Invalid direct TimeBook instance URL: {parts.hostname}")
    if len(set(normalized)) != len(normalized):
        raise MigrationError("TimeBook instance URLs must be distinct")
    return sorted(normalized)


def wait_for_instances(instance_urls: list[str], revision: str, timeout: float = 30.0) -> None:
    instance_urls = normalize_instance_urls(instance_urls)
    if len(instance_urls) < 2:
        raise MigrationError("Specify the direct URLs of all TimeBook instances (at least two)")
    deadline = time.monotonic() + timeout
    with httpx.Client(timeout=2, trust_env=False, follow_redirects=False) as client:
        while True:
            acknowledged = {}
            for url in instance_urls:
                try:
                    response = client.get(url + "/cluster/routing", headers={"Cache-Control": "no-cache"})
                    response.raise_for_status()
                    data = response.json()
                    if (isinstance(data, dict) and data.get("revision") == revision
                            and isinstance(data.get("instance"), str) and data["instance"]):
                        acknowledged[url] = data["instance"]
                except (httpx.HTTPError, ValueError):
                    continue
            if len(acknowledged) == len(instance_urls) and len(set(acknowledged.values())) == len(instance_urls):
                for url, instance in acknowledged.items():
                    print(f"routing acknowledged: {instance} ({url})", flush=True)
                return
            if time.monotonic() >= deadline:
                pending = sorted(set(instance_urls) - set(acknowledged))
                raise TimeoutError(f"Routing not confirmed by every instance; pending: {pending}, "
                                   f"instance IDs: {list(acknowledged.values())}")
            time.sleep(0.25)


def run_migration(config_path: Path, desired: dict, resource_id: int | None,
                  *, apply_config: bool, delete_source: bool, instance_urls: list[str],
                  timeout: float) -> None:
    """Persist the plan so an interrupted cutover can be resumed safely."""
    instance_urls = normalize_instance_urls(instance_urls)
    if apply_config and len(instance_urls) < 2:
        raise MigrationError("Activation requires the URLs of all TimeBook instances (at least two)")
    if timeout <= 0:
        raise MigrationError("Routing timeout must be positive")
    config_path = config_path.resolve()
    state_path = config_path.with_name(f".{config_path.name}.migration.json")
    lock_path = state_path.with_suffix(".lock")
    # Failover Manager and rejoin_replica.py already acquire this exact lock
    # in the directory containing the live configuration.
    manager_lock = config_path.parent / "manager.lock"
    with exclusive_lock(manager_lock, "manager.lock is held: stop the failover manager and wait for recovery to finish before migration"):
        with exclusive_lock(lock_path, "Another migration is running or its lock was left after an interruption"):
            _run_migration(config_path, state_path, desired, resource_id, apply_config,
                           delete_source, instance_urls, timeout)


def _run_migration(config_path: Path, state_path: Path, desired: dict, resource_id: int | None,
                   apply_config: bool, delete_source: bool, instance_urls: list[str], timeout: float) -> None:
    current = read_json(config_path)
    if state_path.exists():
        state = read_json(state_path)
        requested = state.get("requested", state["new"])
        same_request = (requested == desired if resource_id is None
                        else same_config_except_roles(requested, desired))
        if not same_request or state["resource_id"] != resource_id or state["delete_source"] != delete_source:
            raise MigrationError(f"Resume the existing migration with the same arguments: {state_path}")
        if not any(same_config_except_roles(saved, current) for saved in (state["old"], state["new"])):
            raise MigrationError("Live shard layout changed during migration")
        # A previous invocation may have released the lock on failure and
        # allowed failover/rejoin. Rebase both saved layouts onto the currently
        # published roles before using any master or replica DSN again.
        state["requested"] = requested
        state["old"] = with_live_roles(state["old"], current)
        state["new"] = with_live_roles(state["new"], current)
    else:
        requested = desired
        if resource_id is not None and not same_config_except_roles(requested, current):
            raise MigrationError("Live shard layout changed before single resource migration")
        # A desired config prepared before failover can contain the address of
        # a fenced master. Layout changes do not override existing shard roles.
        desired = with_live_roles(desired, current)
        if resource_id is not None:
            desired = current
        old_ring, old_endpoints = parse_cluster_config(current)
        new_ring, new_endpoints = parse_cluster_config(desired)
        if resource_id is None:
            plan = find_resources_to_migrate(old_endpoints, new_ring, old_ring)
        else:
            target = new_ring.get_shard(resource_id)
            plan = []
            for shard_id, endpoint in old_endpoints.items():
                if shard_id != target:
                    with repo(endpoint)._write_connection() as conn:
                        if conn.execute("SELECT 1 FROM resources WHERE res_id = %s", (resource_id,)).fetchone():
                            plan.append((resource_id, shard_id, target))
            if len(plan) > 1:
                raise MigrationError(f"Resource {resource_id} has multiple possible sources")
        state = {"old": current, "new": desired, "requested": requested,
                 "resource_id": resource_id, "delete_source": delete_source,
                 "instances": [], "plan": [{"res_id": rid, "source": src, "target": dst, "phase": "pending"}
                                             for rid, src, dst in plan]}

    # All publishing and acknowledgement below uses the rebased topology,
    # never the possibly stale addresses in the proposed input file.
    desired = state["new"]
    atomic_write_json(state_path, state)

    if apply_config:
        if len(instance_urls) < 2:
            raise MigrationError("Activation requires --instance-url for every TimeBook instance (at least two)")
        if state["instances"] and state["instances"] != instance_urls:
            raise MigrationError("Resume with the same list of TimeBook instances")
        state["instances"] = instance_urls
        atomic_write_json(state_path, state)
    if not apply_config and current == state["new"] and current != state["old"]:
        raise MigrationError("Configuration already published; resume with --apply-config")

    _, old_endpoints = parse_cluster_config(state["old"])
    new_ring, new_endpoints = parse_cluster_config(state["new"])
    entries = [(entry, Migration(entry["res_id"], old_endpoints[entry["source"]],
                                new_endpoints[entry["target"]], delete_source)) for entry in state["plan"]]
    for _, migration in entries:
        if not migration.target.write_enabled or migration.source.master_dsn == migration.target.master_dsn:
            raise MigrationError(f"Invalid migration target for resource {migration.res_id}")
    if current != state["old"] and any(entry["phase"] == "pending" for entry, _ in entries):
        raise MigrationError("New routing was published before all resources were prepared")
    if current != state["new"] and any(entry["phase"] in {"activating", "activated", "done"} for entry, _ in entries):
        raise MigrationError("Live configuration reverted after activation started")

    # Close all affected resources to new requests before copying any of them.
    for entry, migration in entries:
        if entry["phase"] == "pending":
            freeze_source(migration)
    for entry, migration in entries:
        if entry["phase"] == "pending":
            prepare_migration(migration)
            entry["phase"] = "prepared"
            atomic_write_json(state_path, state)
            print(f"verified res_id={migration.res_id} {migration.source.shard_id} -> {migration.target.shard_id}", flush=True)
        elif entry["phase"] == "prepared":
            verify_prepared(migration)
    if not apply_config:
        print(f"Prepared {len(entries)} resources; both copies remain frozen. Resume with --apply-config.")
        return

    # Publish only after every affected resource has a verified durable copy.
    live = read_json(config_path)
    if live != current:
        raise MigrationError("Live configuration changed before cutover")
    if live != desired:
        atomic_write_json(config_path, desired)
    revision = routing_revision(new_ring, new_endpoints)
    wait_for_instances(instance_urls, revision, timeout)

    for entry, migration in entries:
        if read_json(config_path) != desired:
            raise MigrationError("Live configuration changed before activating the target")
        if entry["phase"] in {"prepared", "activating"}:
            resume = entry["phase"] == "activating"
            if not resume:
                verify_prepared(migration)
                entry["phase"] = "activating"
                atomic_write_json(state_path, state)
            _activate_migration(migration, resume=resume)
            entry["phase"] = "activated"
            atomic_write_json(state_path, state)
        if entry["phase"] == "activated":
            _cleanup_source(migration)
            entry["phase"] = "done"
            atomic_write_json(state_path, state)
            print(f"migrated res_id={migration.res_id} {migration.source.shard_id} -> {migration.target.shard_id}", flush=True)
    state_path.unlink()
    print(f"done: {len(entries)} resources migrated")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path)
    parser.add_argument("--resource-id", type=int)
    parser.add_argument("--old-config", type=Path)
    parser.add_argument("--new-config", type=Path)
    parser.add_argument("--apply-config", action="store_true")
    parser.add_argument("--keep-source", action="store_true")
    parser.add_argument("--instance-url", action="append", default=[],
                        help="Direct URL of a TimeBook instance; repeat for every instance")
    parser.add_argument("--routing-timeout", type=float, default=30.0)
    args = parser.parse_args()

    batch = args.old_config is not None or args.new_config is not None
    if batch:
        if not args.old_config or not args.new_config or args.config is not None or args.resource_id is not None:
            parser.error("Provide --old-config and --new-config for a ring migration")
        config_path = args.old_config
        desired = read_json(args.new_config)
        apply_config = args.apply_config
    else:
        if not args.config or args.resource_id is None:
            parser.error("Provide --config and --resource-id for a single resource migration")
        config_path = args.config
        desired = read_json(config_path)
        apply_config = True
    if apply_config and len(args.instance_url) < 2:
        parser.error("Provide --instance-url for each TimeBook instance (at least two) before activation")
    if args.routing_timeout <= 0:
        parser.error("--routing-timeout must be positive")
    run_migration(config_path, desired, args.resource_id, apply_config=apply_config,
                  delete_source=not args.keep_source, instance_urls=normalize_instance_urls(args.instance_url),
                  timeout=args.routing_timeout)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
