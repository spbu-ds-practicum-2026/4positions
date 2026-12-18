"""Rebuild one fenced node from the active primary, preserving its old data."""
import argparse
import json
import time
from urllib.parse import urlsplit

from failover_manager import Docker, RUNTIME, mark, publish


def wait_for(predicate, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(1)
    raise RuntimeError("Timed out waiting for replication")


def rejoin(shard_id):
    path = RUNTIME / "config.json"
    cfg = json.loads(path.read_text(encoding="utf-8"))
    shard = cfg["shards"][shard_id]
    if shard["replica_dsn"]:
        raise RuntimeError("Shard already has a configured replica")
    master = urlsplit(shard["master_dsn"]).hostname
    members = {f"{shard_id}_master", f"{shard_id}_replica"}
    if master not in members:
        raise RuntimeError("Not a local Compose shard")
    old = (members - {master}).pop()
    db = urlsplit(shard["master_dsn"]).path.lstrip("/")
    if not (RUNTIME / f"fenced-{old}").exists():
        raise RuntimeError(f"No fencing marker for {old}")
    docker = Docker()
    if docker.role(master, db) != "master":
        raise RuntimeError("The active primary is unavailable. Recover confirmed data first.")
    docker.fence(old)
    # This one-off container mounts the stopped node's volume and takes a fresh backup.
    docker.run("compose", "run", "--rm", "--no-deps", "--entrypoint", "bash",
               "-e", f"REJOIN_SOURCE={master}", old, "/docker/rejoin.sh", timeout=240)
    mark(RUNTIME, f"rejoined-{old}")
    (RUNTIME / f"promoted-{old}").unlink(missing_ok=True)
    (RUNTIME / f"fenced-{old}").unlink()
    try:
        docker.run("compose", "start", old)
        wait_for(lambda: docker.role(old, db) == "replica")
        lsn = docker.sql(master, db, "SELECT pg_current_wal_flush_lsn()")
        # Confirm catch-up before enabling synchronous commits.
        wait_for(lambda: docker.sql(master, db,
            f"SELECT EXISTS (SELECT 1 FROM pg_stat_replication WHERE application_name='replica' AND state='streaming' AND replay_lsn >= '{lsn}'::pg_lsn)") == "t")
        docker.sql(master, db, "ALTER SYSTEM SET synchronous_standby_names = 'FIRST 1 (replica)'")
        docker.sql(master, db, "SELECT pg_reload_conf()")
        wait_for(lambda: docker.sql(master, db,
            "SELECT EXISTS (SELECT 1 FROM pg_stat_replication WHERE application_name='replica' AND state='streaming' AND sync_state='sync')") == "t")
        shard["replica_dsn"] = shard["master_dsn"].replace(f"@{master}:", f"@{old}:")
        publish(path, cfg)
        print(f"{old} is now a synchronous replica of {master}.")
    except Exception:
        # Keep the new primary authoritative; the recovered node cannot become
        # writable by itself. A future recovery must verify the live topology.
        mark(RUNTIME, f"fenced-{old}")
        try:
            docker.fence(old)
            if docker.role(master, db) == "master":
                docker.sql(master, db, "ALTER SYSTEM SET synchronous_standby_names = ''")
                docker.sql(master, db, "SELECT pg_reload_conf()")
        except Exception:
            pass
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shard", choices=["shard_1", "shard_2", "shard_3"])
    args = parser.parse_args()
    # Use the same lock as the monitor, to prevent concurrent failover.
    lock = RUNTIME / "manager.lock"
    try:
        with lock.open("x", encoding="utf-8") as file:
            file.write("rejoin")
    except FileExistsError:
        parser.error("Stop the failover manager before recovering a replica.")
    try:
        rejoin(args.shard)
    finally:
        lock.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
