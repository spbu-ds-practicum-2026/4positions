import asyncio
import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Path as ApiPath
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

if __package__:
    from .database import (
        IdempotencyConflict,
        ResourceNotFound,
        ShardRepository,
        ShardUnavailable,
        SlotNotFound,
    )
    from .hashing import ConsistentHashRing, load_cluster_config, routing_revision
else:
    from database import (
        IdempotencyConflict,
        ResourceNotFound,
        ShardRepository,
        ShardUnavailable,
        SlotNotFound,
    )
    from hashing import ConsistentHashRing, load_cluster_config, routing_revision


ROOT = Path(__file__).resolve().parent
PositiveID = Annotated[int, ApiPath(gt=0, le=2**63 - 1)]
SCATTER_TIMEOUT_SECONDS = 7.5
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


class BookingBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    res_id: Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
    slot_id: Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
    usr_id: Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
    request_id: Annotated[str, StringConstraints(min_length=1, max_length=128, pattern=r"\S")]


def _payload_hash(obj: dict) -> str:
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def create_app(
    config_path: Path | None = None,
    ring: ConsistentHashRing | None = None,
    repositories: dict[str, ShardRepository] | None = None,
    initialize_db: bool = False,
) -> FastAPI:
    instance_id = os.getenv("TIMEBOOK_INSTANCE_ID", "timebook-1")
    cfg_file = config_path or Path(os.getenv("TIMEBOOK_CONFIG_FILE", str(ROOT / "config.json")))
    reload_config = ring is None or repositories is None
    revision = None
    if reload_config:
        loaded_ring, endpoints = load_cluster_config(cfg_file)
        ring = loaded_ring
        revision = routing_revision(ring, endpoints)
        repositories = {
            shard_id: ShardRepository(
                shard_id=ep.shard_id,
                master_dsn=ep.master_dsn,
                replica_dsn=ep.replica_dsn,
                write_enabled=ep.write_enabled,
                booking_id_start=ep.booking_id_start,
                instance_id=instance_id,
            )
            for shard_id, ep in endpoints.items()
        }

    if initialize_db:
        for repo in repositories.values():
            repo.initialize()

    app = FastAPI(title="TimeBook Service", version="0.3.0")
    app.state.config_path = cfg_file
    app.state.ring = ring
    app.state.repos = repositories
    app.state.instance_id = instance_id
    app.state.routing_revision = revision

    def reload_endpoints() -> None:
        if not reload_config or not app.state.config_path.exists():
            return
        try:
            new_ring, new_endpoints = load_cluster_config(app.state.config_path)
        except (OSError, ValueError, KeyError, json.JSONDecodeError):
            return
        # Replace the mapping rather than modifying an active transaction's DSN.
        app.state.ring = new_ring
        app.state.repos = {
            shard_id: ShardRepository(
                shard_id=ep.shard_id,
                master_dsn=ep.master_dsn,
                replica_dsn=ep.replica_dsn,
                write_enabled=ep.write_enabled,
                booking_id_start=ep.booking_id_start,
                instance_id=app.state.instance_id,
            )
            for shard_id, ep in new_endpoints.items()
        }
        app.state.routing_revision = routing_revision(new_ring, new_endpoints)

    def repo_for_resource(resource_id: int) -> ShardRepository:
        reload_endpoints()
        shard_id = app.state.ring.get_shard(resource_id)
        return app.state.repos[shard_id]

    @app.get("/health")
    def health():
        return {"status": "ok", "service": "timebook", "instance": app.state.instance_id}

    @app.get("/cluster/routing", include_in_schema=False)
    async def current_routing():
        # Acknowledge only the topology actually installed in this process.
        reload_endpoints()
        return JSONResponse(
            {"instance": app.state.instance_id, "revision": app.state.routing_revision},
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/resources")
    async def resources(x_user_id: Annotated[int, Header(gt=0)]):
        reload_endpoints()
        shard_repos = list(app.state.repos.values())

        async def fetch_one(repo: ShardRepository):
            try:
                rows = await asyncio.wait_for(
                    asyncio.to_thread(repo.list_resources, True), SCATTER_TIMEOUT_SECONDS
                )
                return True, rows
            except (ShardUnavailable, TimeoutError):
                return False, []

        results = await asyncio.gather(*(fetch_one(r) for r in shard_repos))
        by_id: dict[int, dict] = {}
        partial = False
        for ok, rows in results:
            if not ok:
                partial = True
            else:
                for row in rows:
                    by_id.setdefault(int(row["res_id"]), row)
        items = sorted(by_id.values(), key=lambda item: item["res_id"])
        return {"items": items, "partial": partial}

    @app.get("/resources/{resource_id}/schedule")
    async def schedule(resource_id: PositiveID, x_user_id: Annotated[int, Header(gt=0)]):
        repo = repo_for_resource(resource_id)
        try:
            slots = await asyncio.wait_for(
                asyncio.to_thread(repo.get_schedule, resource_id, True), SCATTER_TIMEOUT_SECONDS
            )
        except ResourceNotFound:
            raise HTTPException(status_code=404, detail="resource_not_found")
        except (ShardUnavailable, TimeoutError):
            return JSONResponse(status_code=503, content={"detail": "timebook_unavailable"})
        return {"res_id": resource_id, "slots": slots}

    @app.post("/booking", status_code=201)
    async def create_booking(body: BookingBody, x_user_id: Annotated[int, Header(gt=0)]):
        if body.usr_id != x_user_id:
            raise HTTPException(status_code=403, detail="booking_not_owned")

        req_hash = _payload_hash(
            {
                "op": "book",
                "res_id": body.res_id,
                "slot_id": body.slot_id,
                "usr_id": body.usr_id,
                "request_id": body.request_id,
            }
        )

        for attempt in range(2):
            repo = repo_for_resource(body.res_id)
            try:
                outcome = await asyncio.to_thread(
                    repo.create_booking,
                    body.res_id,
                    body.slot_id,
                    body.usr_id,
                    body.request_id,
                    req_hash,
                )
                break
            except ShardUnavailable:
                if attempt == 0:
                    reload_endpoints()
                    continue
                return JSONResponse(
                    status_code=503,
                    content={
                        "code": "timebook_unavailable",
                        "result": "unknown",
                        "retry_with_same_request_id": True,
                    },
                    headers={"Cache-Control": "no-store"},
                )
            except ResourceNotFound:
                # A request already handed to the former owner can arrive
                # there after the source copy has been deleted. If the owner
                # changed, repeat on the new owner with the same request ID.
                if attempt == 0 and repo_for_resource(body.res_id).shard_id != repo.shard_id:
                    continue
                raise HTTPException(status_code=404, detail="resource_not_found")
            except SlotNotFound:
                raise HTTPException(status_code=404, detail="slot_not_found")
            except IdempotencyConflict:
                raise HTTPException(status_code=409, detail="idempotency_conflict")

        headers = {"Cache-Control": "no-store"}
        if outcome.retry_after is not None:
            headers["Retry-After"] = str(outcome.retry_after)
        return JSONResponse(status_code=outcome.status_code, content=outcome.payload, headers=headers)

    return app


if __name__ == "__main__":
    import uvicorn

    port = int(os.getenv("TIMEBOOK_PORT", "8001"))
    host = os.getenv("TIMEBOOK_HOST", "0.0.0.0")
    init_db = os.getenv("TIMEBOOK_INIT_DB", "0") == "1"
    uvicorn.run(create_app(initialize_db=init_db), host=host, port=port)
