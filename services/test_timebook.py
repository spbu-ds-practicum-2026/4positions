from fastapi.testclient import TestClient

from database import (
    BookingNotFound,
    BookingNotOwned,
    IdempotencyConflict,
    OperationOutcome,
    ResourceNotFound,
    ShardUnavailable,
)
from hashing import ConsistentHashRing
from main import create_app


class FakeShardRepo:
    def __init__(self, shard_id: str, items: list[dict] | None = None, down: bool = False):
        self.shard_id = shard_id
        self.items = list(items or [])
        self.down = down
        self.bookings: dict[int, dict] = {}
        self.idem: dict[str, tuple[str, OperationOutcome]] = {}
        self._seq = 100

    def initialize(self) -> None:
        return

    def update_endpoints(
        self,
        master_dsn: str,
        replica_dsn: str | None = None,
        write_enabled: bool = True,
    ) -> None:
        return

    def list_resources(self, prefer_replica: bool = True) -> list[dict]:
        if self.down:
            raise ShardUnavailable(self.shard_id)
        return list(self.items)

    def create_booking(
        self,
        res_id: int,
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

        item = next((x for x in self.items if x["res_id"] == res_id), None)
        if not item:
            raise ResourceNotFound()
        if item["free_places"] <= 0:
            out = OperationOutcome(status_code=409, payload={"detail": "no_free_places"})
            self.idem[request_id] = (request_hash, out)
            return out

        item["free_places"] -= 1
        self._seq += 1
        booking_id = self._seq
        self.bookings[booking_id] = {
            "booking_id": booking_id,
            "res_id": res_id,
            "user_id": user_id,
            "status": "confirmed",
        }
        out = OperationOutcome(status_code=201, payload={"booking_id": booking_id, "status": "confirmed"})
        self.idem[request_id] = (request_hash, out)
        return out

    def cancel_booking(
        self,
        booking_id: int,
        res_id: int,
        user_id: int,
        request_id: str,
        request_hash: str,
    ) -> OperationOutcome:
        if self.down:
            raise ShardUnavailable(self.shard_id)
        if request_id in self.idem:
            return self.idem[request_id][1]
        item = next((x for x in self.items if x["res_id"] == res_id), None)
        if not item:
            raise ResourceNotFound()
        booking = self.bookings.get(booking_id)
        if not booking or booking["res_id"] != res_id:
            raise BookingNotFound()
        if booking["user_id"] != user_id:
            raise BookingNotOwned()
        if booking["status"] == "confirmed":
            booking["status"] = "cancelled"
            item["free_places"] += 1
        out = OperationOutcome(
            status_code=200,
            payload={"booking_id": booking_id, "resource_id": res_id, "status": "cancelled"},
        )
        self.idem[request_id] = (request_hash, out)
        return out


def test_ring_deterministic_300_vnodes():
    ring = ConsistentHashRing(["shard_1", "shard_2", "shard_3"], vnodes_per_shard=100)
    assert len(ring._ring) == 300
    assert ring.get_shard(42) == ring.get_shard(42)


def test_catalog_partial_on_shard_down():
    ring = ConsistentHashRing(["shard_1", "shard_2"], vnodes_per_shard=10)
    r1 = FakeShardRepo("shard_1", items=[{"res_id": 7, "date": "2026-12-01", "time": "10:00-11:00", "free_places": 1}])
    r2 = FakeShardRepo("shard_2", down=True)
    app = create_app(ring=ring, repositories={"shard_1": r1, "shard_2": r2}, initialize_db=False)
    with TestClient(app) as client:
        res = client.get("/resources", headers={"X-User-ID": "5"})
        assert res.status_code == 200
        assert res.json() == {
            "items": [{"res_id": 7, "date": "2026-12-01", "time": "10:00-11:00", "free_places": 1}],
            "partial": True,
        }


def test_booking_idempotency_and_owner_check():
    ring = ConsistentHashRing(["shard_1"], vnodes_per_shard=10)
    r1 = FakeShardRepo("shard_1", items=[{"res_id": 7, "date": "2026-12-01", "time": "10:00-11:00", "free_places": 1}])
    app = create_app(ring=ring, repositories={"shard_1": r1}, initialize_db=False)
    with TestClient(app) as client:
        b1 = client.post(
            "/booking",
            headers={"X-User-ID": "3"},
            json={"res_id": 7, "usr_id": 3, "request_id": "req-1"},
        )
        assert b1.status_code == 201
        bid = b1.json()["booking_id"]

        b1_retry = client.post(
            "/booking",
            headers={"X-User-ID": "3"},
            json={"res_id": 7, "usr_id": 3, "request_id": "req-1"},
        )
        assert b1_retry.status_code == 201
        assert b1_retry.json()["booking_id"] == bid

        other_cancel = client.post(
            f"/booking/{bid}/cancel",
            headers={"X-User-ID": "99"},
            json={"resource_id": 7, "request_id": "req-2"},
        )
        assert other_cancel.status_code == 403