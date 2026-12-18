import json
import tempfile
import unittest
from pathlib import Path

from failover_manager import failover


class Controller:
    def __init__(self, fail_fence=False):
        self.events = []
        self.fail_fence = fail_fence
        self.promoted = False

    def role(self, node, database):
        return "master" if self.promoted else "replica"

    def fence(self, node):
        self.events.append("fence")
        if self.fail_fence:
            raise RuntimeError("Docker did not confirm stop")

    def sql(self, node, database, statement):
        if "pg_promote" in statement:
            self.events.append("promote")
            self.promoted = True
            return "t"
        if "ALTER SYSTEM" in statement:
            self.events.append("disable_sync_wait")
            return ""
        if "pg_reload_conf" in statement:
            self.events.append("reload")
            return "t"
        if "SHOW synchronous_standby_names" in statement:
            return ""
        raise AssertionError(statement)


class FailoverTest(unittest.TestCase):
    def config(self, directory):
        path = Path(directory) / "config.json"
        path.write_text(json.dumps({"shards": {"shard_1": {
            "master_dsn": "postgresql://user:pass@shard_1_master/db",
            "replica_dsn": "postgresql://user:pass@shard_1_replica/db",
            "write_enabled": True,
        }}}))
        return path

    def test_refuses_promotion_without_fencing(self):
        with tempfile.TemporaryDirectory() as directory:
            p = self.config(directory)
            original = p.read_bytes()
            docker = Controller(fail_fence=True)
            with self.assertRaises(RuntimeError):
                failover(p, "shard_1", docker)
            self.assertEqual(docker.events, ["fence"])
            self.assertEqual(p.read_bytes(), original)
            self.assertFalse((p.parent / "promoted-shard_1_replica").exists())

    def test_promotes_only_after_fencing_and_publishes(self):
        with tempfile.TemporaryDirectory() as directory:
            p = self.config(directory)
            docker = Controller()
            self.assertTrue(failover(p, "shard_1", docker))
            self.assertEqual(docker.events, ["fence", "promote", "disable_sync_wait", "reload"])
            shard = json.loads(p.read_text())["shards"]["shard_1"]
            self.assertIn("@shard_1_replica/", shard["master_dsn"])
            self.assertIsNone(shard["replica_dsn"])
            self.assertTrue((p.parent / "fenced-shard_1_master").exists())
            self.assertFalse(failover(p, "shard_1", docker))


if __name__ == "__main__":
    unittest.main()
