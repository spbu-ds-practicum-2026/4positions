"""Regression checks for the migration ordering and idempotent replies."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient

import migrate
from database import ShardRepository, ShardUnavailable
from hashing import parse_cluster_config, routing_revision
from main import create_app


OLD = {"vnodes_per_shard": 100, "shards": {
    "shard_1": {"master_dsn": "postgresql://test:password@one:5432/db"},
}}
NEW = {"vnodes_per_shard": 100, "shards": {
    **OLD["shards"],
    "shard_2": {"master_dsn": "postgresql://test:password@two:5432/db"},
}}
INSTANCES = ["http://timebook-1:8001", "http://timebook-2:8001"]


def test_verification_rejects_different_contents_even_with_same_row_count():
    expected = {table: [] for table in migrate.COLUMNS}
    expected["resources"] = [{"res_id": 7, "title": "Yoga", "migrating": True}]
    expected["bookings"] = [{"booking_id": 1, "user_id": 3}]
    actual = deepcopy(expected)
    migrate.verify_copy(expected, actual, 7)
    actual["bookings"][0]["user_id"] = 4
    with pytest.raises(migrate.MigrationError, match="copied bookings differs"):
        migrate.verify_copy(expected, actual, 7)


def test_activated_copy_allows_new_bookings_but_not_loss_of_original_data():
    expected = {table: [] for table in migrate.COLUMNS}
    expected["resources"] = [{"res_id": 7, "title": "Yoga", "migrating": True}]
    expected["slots"] = [{"slot_id": 70, "res_id": 7}]
    expected["slot_seats"] = [{"slot_id": 70, "seat_no": 1, "state": "booked", "booking_id": 2},
                              {"slot_id": 70, "seat_no": 2, "state": "free", "booking_id": None}]
    expected["bookings"] = [{"booking_id": 2, "user_id": 5}]
    expected["idempotency_keys"] = [{"request_id": "old", "response_body": {"booking_id": 2}}]
    actual = deepcopy(expected)
    actual["resources"][0]["migrating"] = False
    actual["slot_seats"][1].update(state="booked", booking_id=3)
    actual["bookings"].append({"booking_id": 3, "user_id": 6})
    actual["idempotency_keys"].append({"request_id": "new", "response_body": {"booking_id": 3}})
    migrate.verify_active_copy(expected, actual, 7)
    actual["bookings"].pop(0)
    with pytest.raises(migrate.MigrationError, match="activated bookings lost transferred data"):
        migrate.verify_active_copy(expected, actual, 7)


@pytest.mark.parametrize("last_value,is_called,highest_id,restart", [
    (10, True, 20, 21), (10, False, 10, 11), (30, True, 20, None), (30, False, 20, None),
])
def test_sequence_restart_never_reuses_allocated_or_transferred_ids(last_value, is_called, highest_id, restart):
    class SequenceConnection:
        def __init__(self):
            self.result = None
            self.commands = []

        def execute(self, query):
            if not isinstance(query, str):
                query = query.as_string()
            self.commands.append(query)
            if "FROM pg_sequence" in query:
                self.result = (1, 1)
            elif "SELECT last_value" in query:
                self.result = (last_value, is_called)
            elif "MAX(booking_id)" in query:
                self.result = (highest_id,)
            return self

        def fetchone(self):
            return self.result

    conn = SequenceConnection()
    migrate.lock_booking_sequence(conn)
    migrate.advance_booking_sequence(conn)
    assert conn.commands[0] == "ALTER SEQUENCE bookings_id_seq NO CYCLE"
    restarts = [cmd for cmd in conn.commands if "RESTART WITH" in cmd]
    assert restarts == ([] if restart is None else [f"ALTER SEQUENCE bookings_id_seq RESTART WITH {restart}"])


def test_cutover_stays_frozen_if_an_instance_has_not_switched(tmp_path, monkeypatch):
    config = tmp_path / "config.json"
    migrate.atomic_write_json(config, OLD)
    called = []
    monkeypatch.setattr(migrate, "find_resources_to_migrate", lambda *_: [(7, "shard_1", "shard_2")])
    monkeypatch.setattr(migrate, "freeze_source", lambda *_: called.append("freeze"))
    monkeypatch.setattr(migrate, "prepare_migration", lambda *_: called.append("copy+verify"))
    monkeypatch.setattr(migrate, "verify_prepared", lambda *_: called.append("verify"))
    monkeypatch.setattr(migrate, "_activate_migration", lambda *_, **kw: called.append("activate"))
    monkeypatch.setattr(migrate, "_cleanup_source", lambda *_: called.append("cleanup"))

    def no_ack(*_):
        assert migrate.read_json(config) == NEW
        assert (tmp_path / "manager.lock").exists()
        called.append("wait")
        raise TimeoutError("second instance still on the old ring")

    monkeypatch.setattr(migrate, "wait_for_instances", no_ack)
    options = dict(apply_config=True, delete_source=True, instance_urls=INSTANCES, timeout=1)
    with pytest.raises(TimeoutError):
        migrate.run_migration(config, NEW, None, **options)
    assert called == ["freeze", "copy+verify", "wait"]
    state_path = tmp_path / ".config.json.migration.json"
    assert migrate.read_json(state_path)["plan"][0]["phase"] == "prepared"
    assert not (tmp_path / "manager.lock").exists()

    def ack(*_):
        assert migrate.read_json(config) == NEW
        assert (tmp_path / "manager.lock").exists()
        called.append("ack")

    monkeypatch.setattr(migrate, "wait_for_instances", ack)
    migrate.run_migration(config, NEW, None, **options)
    assert called[-5:] == ["verify", "ack", "verify", "activate", "cleanup"]
    assert not state_path.exists()
    assert not (tmp_path / "manager.lock").exists()


def test_manager_lock_prevents_any_migration_work(tmp_path, monkeypatch):
    config = tmp_path / "config.json"
    migrate.atomic_write_json(config, OLD)
    lock = tmp_path / "manager.lock"
    lock.write_text("failover manager", encoding="utf-8")
    monkeypatch.setattr(migrate, "_run_migration", lambda *a, **kw: pytest.fail("migration started"))
    with pytest.raises(migrate.MigrationError, match="manager.lock is held"):
        migrate.run_migration(config, NEW, None, apply_config=True, delete_source=True,
                              instance_urls=INSTANCES, timeout=1)
    assert lock.read_text(encoding="utf-8") == "failover manager"
    assert migrate.read_json(config) == OLD
    assert not (tmp_path / ".config.json.migration.json").exists()


def promoted(config, shard_id, address):
    result = deepcopy(config)
    result["shards"][shard_id].update(master_dsn=address, replica_dsn=None, write_enabled=True)
    return result


@pytest.mark.parametrize("interruption", ["before_prepare", "after_prepare", "after_publish"])
def test_failover_addresses_are_preserved_after_resuming_migration(tmp_path, monkeypatch, interruption):
    config = tmp_path / "config.json"
    migrate.atomic_write_json(config, OLD)
    called = []
    monkeypatch.setattr(migrate, "find_resources_to_migrate", lambda *_: [(7, "shard_1", "shard_2")])
    monkeypatch.setattr(migrate, "freeze_source", lambda migration: called.append(("freeze", migration)))
    monkeypatch.setattr(migrate, "prepare_migration", lambda migration: called.append(("prepare", migration)))
    monkeypatch.setattr(migrate, "verify_prepared", lambda migration: called.append(("verify", migration)))
    monkeypatch.setattr(migrate, "_activate_migration", lambda migration, **kw: called.append(("activate", migration)))
    monkeypatch.setattr(migrate, "_cleanup_source", lambda migration: called.append(("cleanup", migration)))
    options = dict(delete_source=True, instance_urls=INSTANCES, timeout=1)

    if interruption == "after_prepare":
        migrate.run_migration(config, NEW, None, apply_config=False, **options)
    elif interruption == "after_publish":
        def no_ack(*_):
            raise TimeoutError("not all instances have switched")
        monkeypatch.setattr(migrate, "wait_for_instances", no_ack)
        with pytest.raises(TimeoutError):
            migrate.run_migration(config, NEW, None, apply_config=True, **options)

    # While migration is stopped the coordinator can acquire the same lock.
    assert not (tmp_path / "manager.lock").exists()
    shard = "shard_2" if interruption == "after_publish" else "shard_1"
    new_master = "postgresql://test:password@promoted:5432/db"
    live = promoted(migrate.read_json(config), shard, new_master)
    migrate.atomic_write_json(config, live)

    def ack(_, revision, __):
        active = migrate.read_json(config)
        assert active["shards"][shard]["master_dsn"] == new_master
        assert active["shards"][shard]["replica_dsn"] is None
        assert revision == routing_revision(*parse_cluster_config(active))

    monkeypatch.setattr(migrate, "wait_for_instances", ack)
    migrate.run_migration(config, NEW, None, apply_config=True, **options)
    assert migrate.read_json(config)["shards"][shard] == live["shards"][shard]
    last_migration = called[-1][1]
    endpoint = last_migration.source if shard == "shard_1" else last_migration.target
    assert endpoint.master_dsn == new_master and endpoint.replica_dsn is None
    assert len([item for item in called if item[0] == "prepare"]) == 1
    assert not (tmp_path / "manager.lock").exists()


def test_resume_rejects_an_unrelated_change_to_the_shard_layout(tmp_path, monkeypatch):
    config = tmp_path / "config.json"
    migrate.atomic_write_json(config, OLD)
    monkeypatch.setattr(migrate, "find_resources_to_migrate", lambda *_: [(7, "shard_1", "shard_2")])
    monkeypatch.setattr(migrate, "freeze_source", lambda *_: None)
    monkeypatch.setattr(migrate, "prepare_migration", lambda *_: None)
    options = dict(delete_source=True, instance_urls=INSTANCES, timeout=1)
    migrate.run_migration(config, NEW, None, apply_config=False, **options)
    unrelated = deepcopy(OLD)
    unrelated["vnodes_per_shard"] = 200
    migrate.atomic_write_json(config, unrelated)
    with pytest.raises(migrate.MigrationError, match="Live shard layout changed"):
        migrate.run_migration(config, NEW, None, apply_config=True, **options)
    assert migrate.read_json(config) == unrelated
    assert not (tmp_path / "manager.lock").exists()


def test_verification_failure_never_publishes_new_ring(tmp_path, monkeypatch):
    config = tmp_path / "config.json"
    migrate.atomic_write_json(config, OLD)
    monkeypatch.setattr(migrate, "find_resources_to_migrate", lambda *_: [(7, "shard_1", "shard_2")])
    monkeypatch.setattr(migrate, "freeze_source", lambda *_: None)

    def bad_copy(*_):
        raise migrate.MigrationError("copied slots differs from source")

    monkeypatch.setattr(migrate, "prepare_migration", bad_copy)
    with pytest.raises(migrate.MigrationError, match="copied slots differs"):
        migrate.run_migration(config, NEW, None, apply_config=True, delete_source=True,
                              instance_urls=INSTANCES, timeout=1)
    assert migrate.read_json(config) == OLD


@pytest.mark.parametrize("second_revision,second_id,accepted", [
    ("new", "two", True), ("old", "two", False), ("new", "one", False),
])
def test_barrier_requires_distinct_instances_with_exact_revision(monkeypatch, second_revision, second_id, accepted):
    def respond(request):
        first = request.url.host == "timebook-1"
        return httpx.Response(200, json={"revision": "new" if first else second_revision,
                                         "instance": "one" if first else second_id})

    original_client = httpx.Client
    monkeypatch.setattr(migrate.httpx, "Client",
                        lambda **kw: original_client(transport=httpx.MockTransport(respond), **kw))
    if accepted:
        migrate.wait_for_instances(INSTANCES, "new", 0.01)
    else:
        with pytest.raises(TimeoutError):
            migrate.wait_for_instances(INSTANCES, "new", 0.01)


def test_routing_acknowledges_the_configuration_loaded_by_timebook(tmp_path):
    config = tmp_path / "config.json"
    migrate.atomic_write_json(config, OLD)
    with TestClient(create_app(config_path=config)) as client:
        response = client.get("/cluster/routing")
        assert response.json()["revision"] == routing_revision(*parse_cluster_config(OLD))
        migrate.atomic_write_json(config, NEW)
        response = client.get("/cluster/routing")
        assert response.json()["revision"] == routing_revision(*parse_cluster_config(NEW))
        assert "password" not in response.text


class BookingCursor:
    def __init__(self, idem):
        self.idem = idem
        self.result = None
        self.statements = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def cursor(self, **kw):
        return self

    def execute(self, query, params=()):
        query = " ".join(query.split())
        self.statements.append(query)
        if query.startswith("SELECT pg_try_advisory_xact_lock"):
            self.result = {"locked": True}
        elif query.startswith("SELECT pg_advisory_xact_lock_shared"):
            self.result = None
        elif query.startswith("SELECT res_id, migrating"):
            self.result = {"res_id": 7, "migrating": True}
        elif query.startswith("SELECT * FROM idempotency_keys"):
            self.result = self.idem
        elif query.startswith("SELECT seat_no, state, reserved_until"):
            self.result = {"seat_no": 1, "state": "reserved", "reserved_until": datetime.now(timezone.utc) + timedelta(seconds=30)}
        elif query.startswith("SELECT clock_timestamp()"):
            self.result = {"ts": datetime.now(timezone.utc)}
        else:
            raise AssertionError(f"Unexpected SQL during migration: {query}")
        return self

    def fetchone(self):
        return self.result


@pytest.mark.parametrize("state,expected", [("completed", 201), ("processing", 202), (None, 503)])
def test_migration_admits_only_previously_registered_requests(monkeypatch, state, expected):
    repository = ShardRepository("source", "fake")
    idem = {"request_id": "same-id", "request_hash": "same-hash", "slot_id": 70,
            "state": state, "status_code": 201, "response_body": {"booking_id": 1}, "retry_after": None}
    cursor = BookingCursor(idem if state else None)

    @contextmanager
    def connection():
        yield cursor

    monkeypatch.setattr(repository, "_write_connection", connection)
    if state is None:
        with pytest.raises(ShardUnavailable, match="migrating"):
            repository.create_booking(7, 70, 5, "same-id", "same-hash")
    else:
        result = repository.create_booking(7, 70, 5, "same-id", "same-hash")
        assert result.status_code == expected
        if state == "completed":
            assert result.payload == {"booking_id": 1}
            assert not any("pg_advisory_xact_lock_shared" in query for query in cursor.statements)
    assert not any(query.startswith(("INSERT", "UPDATE", "DELETE")) for query in cursor.statements)
