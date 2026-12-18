from fastapi.testclient import TestClient

from database import (
    IdempotencyConflict,
    OperationOutcome,
    ResourceNotFound,
    ShardUnavailable,
    SlotNotFound,
)
from hashing import ConsistentHashRing
from main import create_app


class FakeShardRepo:
    def __init__(
        self,
        shard_id: str,
        items: list[dict] | None = None,
        slots: dict[int, list[dict]] | None = None,
        down: bool = False,
    ):
        self.shard_id = shard_id
        self.items = list(items or [])
        self.slots = dict(slots or {})
        self.down = down
        self.idem: dict[str, tuple[str, OperationOutcome]] = {}
        self._seq = 100

    def initialize(self) -> None:
        return

    def update_endpoints(
        self,
        master_dsn: str,
        replica_dsn: str | None = None,
        write_enabled: bool = True,
        booking_id_start: int | None = None,
    ) -> None:
        return

    def list_resources(self, prefer_replica: bool = True) -> list[dict]:
        if self.down:
            raise ShardUnavailable(self.shard_id)
        return list(self.items)

    def get_schedule(self, res_id: int, prefer_replica: bool = True) -> list[dict]:
        if self.down:
            raise ShardUnavailable(self.shard_id)
        if res_id not in self.slots:
            raise ResourceNotFound()
        return list(self.slots[res_id])

    def create_booking(
        self,
        res_id: int,
        slot_id: int,
        user_id: int,
        request_id: str,
        request_hash: str,
    ) -> OperationOutcome:
        if self.down:
            raise ShardUnavailable(self.shard_id)
        if request_id in self.idem:
            prev_hash, prev_out = self.idem[request_id]
            if prev_hash != request_hash:
                raise IdempotencyConflict()
            return prev_out
        if res_id not in self.slots:
            raise ResourceNotFound()
        slot = next((s for s in self.slots[res_id] if s["slot_id"] == slot_id), None)
        if not slot:
            raise SlotNotFound()
        if slot["free_seats"] <= 0:
            out = OperationOutcome(status_code=409, payload={"detail": "no_free_places"})
            self.idem[request_id] = (request_hash, out)
            return out
        slot["free_seats"] -= 1
        self._seq += 1
        out = OperationOutcome(
            status_code=201,
            payload={"booking_id": self._seq, "slot_id": slot_id, "status": "confirmed"},
        )
        self.idem[request_id] = (request_hash, out)
        return out


def test_ring_deterministic_300_vnodes():
    ring = ConsistentHashRing(["shard_1", "shard_2", "shard_3"], vnodes_per_shard=100)
    assert len(ring._ring) == 300
    assert ring.get_shard(7) == ring.get_shard(7)


def test_catalog_partial_on_shard_down():
    ring = ConsistentHashRing(["shard_1", "shard_2"], vnodes_per_shard=10)
    r1 = FakeShardRepo("shard_1", items=[{"res_id": 7, "title": "Yoga"}])
    r2 = FakeShardRepo("shard_2", down=True)
    app = create_app(ring=ring, repositories={"shard_1": r1, "shard_2": r2})
    with TestClient(app) as client:
        res = client.get("/resources", headers={"X-User-ID": "5"})
        assert res.status_code == 200
        assert res.json() == {"items": [{"res_id": 7, "title": "Yoga"}], "partial": True}


def test_schedule_and_booking_idempotency():
    ring = ConsistentHashRing(["shard_1"], vnodes_per_shard=10)
    r1 = FakeShardRepo(
        "shard_1",
        items=[{"res_id": 7, "title": "Yoga"}],
        slots={7: [{"slot_id": 70, "res_id": 7, "date": "2026-12-20", "time": "10:00-11:00", "capacity": 1, "free_seats": 1}]},
    )
    app = create_app(ring=ring, repositories={"shard_1": r1})
    with TestClient(app) as client:
        sched = client.get("/resources/7/schedule", headers={"X-User-ID": "3"})
        assert sched.status_code == 200
        assert sched.json()["slots"][0]["free_seats"] == 1

        b1 = client.post(
            "/booking",
            headers={"X-User-ID": "3"},
            json={"res_id": 7, "slot_id": 70, "usr_id": 3, "request_id": "req-1"},
        )
        assert b1.status_code == 201
        bid = b1.json()["booking_id"]

        b1_retry = client.post(
            "/booking",
            headers={"X-User-ID": "3"},
            json={"res_id": 7, "slot_id": 70, "usr_id": 3, "request_id": "req-1"},
        )
        assert b1_retry.status_code == 201
        assert b1_retry.json()["booking_id"] == bid

        missing_slot = client.post(
            "/booking",
            headers={"X-User-ID": "3"},
            json={"res_id": 7, "slot_id": 999, "usr_id": 3, "request_id": "req-2"},
        )
        assert missing_slot.status_code == 404
def test_catalog_partial_on_slow_shard(monkeypatch):
    import time
    import main

    class SlowRepo(FakeShardRepo):
        def list_resources(self, prefer_replica=True):
            time.sleep(0.15)
            return self.items

    monkeypatch.setattr(main, "SCATTER_TIMEOUT_SECONDS", 0.03)
    ring = ConsistentHashRing(["shard_1", "shard_2"])
    app = create_app(ring=ring, repositories={
        "shard_1": FakeShardRepo("shard_1", items=[{"res_id": 7, "title": "Yoga"}]),
        "shard_2": SlowRepo("shard_2", items=[{"res_id": 8, "title": "Other"}]),
    })
    with TestClient(app) as client:
        response = client.get("/resources", headers={"X-User-ID": "5"})
        assert response.json() == {"items": [{"res_id": 7, "title": "Yoga"}], "partial": True}
