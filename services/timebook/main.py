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
    from .hashing import ConsistentHashRing, load_cluster_config
else:
    from database import (
        IdempotencyConflict,
        ResourceNotFound,
        ShardRepository,
        ShardUnavailable,
        SlotNotFound,
    )
    from hashing import ConsistentHashRing, load_cluster_config


ROOT = Path(__file__).resolve().parent
PositiveID = Annotated[int, ApiPath(gt=0, le=2**63 - 1)]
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
    if ring is None or repositories is None:
        loaded_ring, endpoints = load_cluster_config(cfg_file)
        ring = loaded_ring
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

    app = FastAPI(title="TimeBook Service", version="0.4.0")
    app.state.config_path = cfg_file
    app.state.ring = ring
    app.state.repos = repositories
    app.state.instance_id = instance_id

    def reload_endpoints() -> None:
        if not app.state.config_path.exists():
            return
        try:
            new_ring, new_endpoints = load_cluster_config(app.state.config_path)
        except (OSError, ValueError, KeyError, json.JSONDecodeError):
            return
        app.state.ring = new_ring
        for shard_id, ep in new_endpoints.items():
            if shard_id in app.state.repos:
                app.state.repos[shard_id].update_endpoints(
                    ep.master_dsn,
                    ep.replica_dsn,
                    ep.write_enabled,
                    ep.booking_id_start,
                )
            else:
                app.state.repos[shard_id] = ShardRepository(
                    shard_id=ep.shard_id,
                    master_dsn=ep.master_dsn,
                    replica_dsn=ep.replica_dsn,
                    write_enabled=ep.write_enabled,
                    booking_id_start=ep.booking_id_start,
                    instance_id=app.state.instance_id,
                )

    def repo_for_resource(resource_id: int) -> ShardRepository:
        reload_endpoints()
        shard_id = app.state.ring.get_shard(resource_id)
        return app.state.repos[shard_id]

    @app.get("/health")
    def health():
        return {"status": "ok", "service": "timebook", "instance": app.state.instance_id}

    @app.get("/resources")
    async def resources(x_user_id: Annotated[int, Header(gt=0)]):
        reload_endpoints()
        shard_repos = list(app.state.repos.values())

        async def fetch_one(repo: ShardRepository):
            try:
                rows = await asyncio.to_thread(repo.list_resources, True)
                return True, rows
            except ShardUnavailable:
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
            slots = await asyncio.to_thread(repo.get_schedule, resource_id, True)
        except ResourceNotFound:
            raise HTTPException(status_code=404, detail="resource_not_found")
        except ShardUnavailable:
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

        async def execute_once():
            repo = repo_for_resource(body.res_id)
            return await asyncio.to_thread(
                repo.create_booking,
                body.res_id,
                body.slot_id,
                body.usr_id,
                body.request_id,
                req_hash,
            )

        for attempt in range(2):
            try:
                outcome = await execute_once()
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