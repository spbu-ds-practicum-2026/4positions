import bisect
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit


@dataclass(frozen=True)
class ShardEndpoints:
    shard_id: str
    master_dsn: str
    replica_dsn: str | None = None
    write_enabled: bool = True
    booking_id_start: int = 1


def redact_dsn(dsn: str) -> str:
    try:
        parts = urlsplit(dsn)
        host = parts.hostname or "unknown"
        port = f":{parts.port}" if parts.port else ""
        db = parts.path.lstrip("/")
        return f"{parts.scheme}://{host}{port}/{db}"
    except ValueError:
        return "invalid-dsn"


class ConsistentHashRing:
    def __init__(self, shard_ids: list[str], vnodes_per_shard: int = 100):
        if vnodes_per_shard < 1:
            raise ValueError("vnodes_per_shard must be >= 1")
        self.vnodes_per_shard = vnodes_per_shard
        self._ring: list[tuple[int, str]] = []
        self._keys: list[int] = []
        self._rebuild(shard_ids)

    @staticmethod
    def _digest(value: str) -> int:
        return int.from_bytes(
            hashlib.blake2b(value.encode("utf-8"), digest_size=16).digest(),
            "big",
        )

    def _rebuild(self, shard_ids: list[str]) -> None:
        entries: list[tuple[int, str]] = []
        for shard_id in sorted(set(shard_ids)):
            for idx in range(self.vnodes_per_shard):
                digest = self._digest(f"{shard_id}#vnode_{idx}")
                entries.append((digest, shard_id))
        entries.sort(key=lambda item: (item[0], item[1]))
        self._ring = entries
        self._keys = [item[0] for item in entries]

    @property
    def shards(self) -> list[str]:
        return sorted({shard_id for _, shard_id in self._ring})

    def get_shard(self, resource_id: int) -> str:
        if not self._ring:
            raise RuntimeError("Hash ring has no shards")
        digest = self._digest(f"resource:{resource_id}")
        pos = bisect.bisect_left(self._keys, digest)
        if pos == len(self._ring):
            pos = 0
        return self._ring[pos][1]


def load_cluster_config(config_path: Path) -> tuple[ConsistentHashRing, dict[str, ShardEndpoints]]:
    return parse_cluster_config(json.loads(config_path.read_text(encoding="utf-8")))


def parse_cluster_config(raw: dict) -> tuple[ConsistentHashRing, dict[str, ShardEndpoints]]:
    vnodes = int(raw.get("vnodes_per_shard", 100))
    shards_raw = raw.get("shards") or {}
    if not shards_raw:
        raise ValueError("shards must not be empty")

    endpoints: dict[str, ShardEndpoints] = {}
    for idx, (shard_id, cfg) in enumerate(sorted(shards_raw.items())):
        if not isinstance(cfg, dict) or "master_dsn" not in cfg:
            raise ValueError(f"Invalid config for shard {shard_id}")
        endpoints[shard_id] = ShardEndpoints(
            shard_id=shard_id,
            master_dsn=cfg["master_dsn"],
            replica_dsn=cfg.get("replica_dsn"),
            write_enabled=bool(cfg.get("write_enabled", True)),
            booking_id_start=int(cfg.get("booking_id_start", idx * 1_000_000 + 1)),
        )

    ring = ConsistentHashRing(list(endpoints.keys()), vnodes_per_shard=vnodes)
    return ring, endpoints


def routing_revision(ring: ConsistentHashRing, endpoints: dict[str, ShardEndpoints]) -> str:
    """Identify the loaded topology without exposing database credentials."""
    topology = {
        "vnodes_per_shard": ring.vnodes_per_shard,
        "shards": {
            shard_id: {
                "master": redact_dsn(ep.master_dsn),
                "replica": redact_dsn(ep.replica_dsn) if ep.replica_dsn else None,
                "write_enabled": ep.write_enabled,
                "booking_id_start": ep.booking_id_start,
            }
            for shard_id, ep in sorted(endpoints.items())
        },
    }
    return hashlib.sha256(json.dumps(topology, sort_keys=True).encode("utf-8")).hexdigest()
