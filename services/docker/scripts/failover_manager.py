"""Local Docker Compose failover coordinator. Run one copy on the host."""
import argparse
import json
import os
import subprocess
import time
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[3]
RUNTIME = ROOT / "runtime"


class Docker:
    @staticmethod
    def run(*args, timeout=12):
        return subprocess.run(
            ["docker", *args], cwd=ROOT, check=True, capture_output=True,
            text=True, timeout=timeout,
        ).stdout.strip()

    def sql(self, node, database, statement):
        return self.run("compose", "exec", "-T", node, "psql", "-X", "-v",
                        "ON_ERROR_STOP=1", "-U", "timebook_user", "-d", database,
                        "-Atc", statement)

    def role(self, node, database):
        try:
            result = self.sql(node, database, "SELECT pg_is_in_recovery()")
            return {"t": "replica", "f": "master"}.get(result)
        except (OSError, subprocess.SubprocessError):
            return None

    def fence(self, node):
        ids = self.run("compose", "ps", "-a", "-q", node).splitlines()
        if len(ids) != 1:
            raise RuntimeError(f"Cannot identify one container for {node}")
        container_id = ids[0]
        if self.run("inspect", "-f", "{{.State.Status}}", container_id) != "exited":
            self.run("stop", "-t", "0", container_id)
        if self.run("inspect", "-f", "{{.State.Status}}", container_id) != "exited":
            raise RuntimeError(f"Container {node} not confirmed stopped")


def mark(directory, name):
    (directory / name).touch(exist_ok=True)


def publish(path, config):
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", encoding="utf-8") as file:
        json.dump(config, file, indent=2)
        file.write("\n")
        file.flush()
        os.fsync(file.fileno())
    # Replace atomically. Both services mount the directory, not just one file.
    os.replace(tmp, path)


def failover(config_path, shard_id, docker):
    config = json.loads(config_path.read_text(encoding="utf-8"))
    shard = config["shards"][shard_id]
    if not shard.get("replica_dsn"):
        return False
    master = urlsplit(shard["master_dsn"]).hostname
    replica = urlsplit(shard["replica_dsn"]).hostname
    database = urlsplit(shard["master_dsn"]).path.lstrip("/")
    if {master, replica} != {f"{shard_id}_master", f"{shard_id}_replica"}:
        raise ValueError(f"{shard_id}: not a local Compose shard")
    directory = config_path.parent
    promoted = directory / f"promoted-{replica}"
    role = docker.role(replica, database)
    if role != "replica" and not (role == "master" and promoted.exists()):
        raise RuntimeError(f"{shard_id}: standby unavailable or unexpected role")
    # Startup scripts prevent a fenced container from restarting as a primary.
    mark(directory, f"fenced-{master}")
    docker.fence(master)  # Mandatory: no promotion without confirmed stop.
    mark(directory, f"promoted-{replica}")
    if role == "replica":
        if docker.sql(replica, database, "SELECT pg_promote(true, 10)") != "t":
            raise RuntimeError(f"{replica}: promotion not confirmed")
    if docker.role(replica, database) != "master":
        raise RuntimeError(f"{replica}: not a primary")
    docker.sql(replica, database, "ALTER SYSTEM SET synchronous_standby_names = ''")
    if docker.sql(replica, database, "SELECT pg_reload_conf()") != "t":
        raise RuntimeError(f"{replica}: reload failed")
    for _ in range(20):
        if docker.sql(replica, database, "SHOW synchronous_standby_names") == "":
            break
        time.sleep(0.25)
    else:
        raise RuntimeError(f"{replica}: sync setting not applied")
    shard["master_dsn"] = shard["replica_dsn"]
    shard["replica_dsn"] = None
    shard["write_enabled"] = True
    publish(config_path, config)
    print(f"{shard_id}: {master} fenced, {replica} promoted", flush=True)
    return True


def monitor(config_path, docker, interval=2, threshold=3):
    failures = {}
    while True:
        config = json.loads(config_path.read_text(encoding="utf-8"))
        for shard_id, shard in config["shards"].items():
            if not shard.get("replica_dsn") or not shard.get("write_enabled", True):
                continue
            node = urlsplit(shard["master_dsn"]).hostname
            db = urlsplit(shard["master_dsn"]).path.lstrip("/")
            fenced = (config_path.parent / f"fenced-{node}").exists()
            if docker.role(node, db) == "master" and not fenced:
                failures[shard_id] = 0
                continue
            failures[shard_id] = failures.get(shard_id, 0) + 1
            if failures[shard_id] >= threshold or fenced:
                try:
                    failover(config_path, shard_id, docker)
                    failures[shard_id] = 0
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as exc:
                    print(f"{shard_id}: failover deferred ({type(exc).__name__})", flush=True)
        time.sleep(interval)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval", type=float, default=2)
    parser.add_argument("--threshold", type=int, default=3)
    args = parser.parse_args()
    if args.interval <= 0 or args.threshold < 1:
        parser.error("interval and threshold must be positive")
    path = RUNTIME / "config.json"
    if not path.is_file():
        parser.error("Run services/docker/scripts/prepare_local.py first")
    lock = RUNTIME / "manager.lock"
    try:
        fd = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        parser.error("Manager lock exists. Check that the previous manager has stopped before removing it.")
    try:
        with os.fdopen(fd, "w") as file:
            file.write(str(os.getpid()))
        print("Monitoring masters; Ctrl+C to stop.", flush=True)
        monitor(path, Docker(), args.interval, args.threshold)
    except KeyboardInterrupt:
        print("Manager stopped.")
    finally:
        lock.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
