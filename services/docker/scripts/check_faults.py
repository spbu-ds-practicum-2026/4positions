"""Fresh local Compose cluster only. Runs HTTP tests and reversible node stops."""
import argparse
import time
import json

from check_local import run, call, check
from failover_manager import Docker, RUNTIME, failover
from rejoin_replica import rejoin


def wait_sync(docker, master, db):
    for _ in range(60):
        try:
            if docker.sql(master, db,
                "SELECT EXISTS (SELECT 1 FROM pg_stat_replication WHERE state='streaming' AND sync_state='sync')") == "t":
                return
        except Exception:
            pass
        time.sleep(1)
    raise RuntimeError(f"No synchronous standby for {master}")


def wait_instance(docker, name):
    for _ in range(30):
        try:
            docker.run("compose", "exec", "-T", name, "python", "-c",
                       "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8001/health', timeout=2)")
            return
        except Exception:
            time.sleep(1)
    raise RuntimeError(f"{name} did not become ready")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--failover", action="store_true",
                        help="Also promote shard 1 replica and rebuild the old master.")
    args = parser.parse_args()
    base = args.url.rstrip("/")
    config_path = RUNTIME / "config.json"
    cfg = json.loads(config_path.read_text(encoding="utf-8"))
    for i in range(1, 4):
        shard = cfg["shards"][f"shard_{i}"]
        if not (f"@shard_{i}_master:" in shard["master_dsn"] and
                shard["replica_dsn"] and f"@shard_{i}_replica:" in shard["replica_dsn"]):
            parser.error("Use a fresh cluster with original master/replica roles")
    lock = RUNTIME / "manager.lock"
    try:
        with lock.open("x", encoding="utf-8") as file:
            file.write("fault tests")
    except FileExistsError:
        parser.error("Stop the failover manager before running controlled fault tests")
    docker = Docker()
    try:
        for i in range(1, 4):
            wait_sync(docker, f"shard_{i}_master", f"timebook_shard_{i}")
        result = run(base)
        tokens = result["tokens"]
        def book(token, resource, slot, key):
            return call(base, "POST", "/api/bookings",
                        {"resource_id": resource, "slot_id": slot, "request_id": key}, token)
        from uuid import uuid4
        key = str(uuid4())
        # Stop only shard 2 standby, then the whole shard; always restore both.
        try:
            docker.run("compose", "stop", "-t", "0", "shard_2_replica")
            check(call(base, "GET", "/api/resources/8/schedule", token=tokens[0]), 200,
                  "Read fallback after replica failure")
            check(book(tokens[0], 8, 80, key), 503, "Write refused without synchronous replica")
            check(book(tokens[1], 9, 90, str(uuid4())), 201, "Another shard is still writable")
            docker.run("compose", "stop", "-t", "0", "shard_2_master")
            partial = check(call(base, "GET", "/api/resources", token=tokens[0]), 200, "Partial catalog")
            assert partial["partial"] is True and {r["res_id"] for r in partial["items"]} == {7, 9}
        finally:
            docker.run("compose", "start", "shard_2_master")
            docker.run("compose", "start", "shard_2_replica")
            wait_sync(docker, "shard_2_master", "timebook_shard_2")
        check(book(tokens[0], 8, 80, key), 201, "Write resumes after standby recovery")
        try:
            docker.run("compose", "stop", "-t", "0", "timebook_1")
            for _ in range(2):
                check(call(base, "GET", "/api/resources", token=tokens[0]), 200, "Remaining TimeBook instance")
        finally:
            docker.run("compose", "start", "timebook_1")
            wait_instance(docker, "timebook_1")
        if args.failover:
            # The operator explicitly requests the topology change.
            docker.run("compose", "stop", "-t", "0", "shard_1_master")
            assert failover(config_path, "shard_1", docker)
            replay = check(call(base, "POST", "/api/bookings", result["bodies"][result["winner"]],
                                tokens[result["winner"]]), 201, "Replay after promotion")
            assert replay == result["confirmed"]
            try:
                docker.run("compose", "stop", "-t", "0", "shard_1_replica")
                check(book(tokens[0], 7, 71, str(uuid4())), 503, "Promoted master unavailable")
            finally:
                docker.run("compose", "start", "shard_1_replica")
            for _ in range(60):
                if docker.role("shard_1_replica", "timebook_shard_1") == "master":
                    break
                time.sleep(1)
            else:
                raise RuntimeError("Promoted primary did not recover")
            rejoin("shard_1")
            assert docker.role("shard_1_master", "timebook_shard_1") == "replica"
            print("PASS old master recovered as synchronous replica")
    finally:
        lock.unlink(missing_ok=True)
    print("Controlled fault checks passed.")


if __name__ == "__main__":
    main()
