import asyncio
import hashlib
import json
import os
from pathlib import Path
from typing import Annotated

from fastapi import FastAPI, Header, HTTPException, Path as ApiPath
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

if __package__:
    from .database import (
        BookingNotFound,
        BookingNotOwned,
        IdempotencyConflict,
        ResourceNotFound,
        ShardRepository,
        ShardUnavailable,
    )
    from .hashing import ConsistentHashRing, load_cluster_config
else:
    from database import (
        BookingNotFound,
        BookingNotOwned,
        IdempotencyConflict,
        ResourceNotFound,
        ShardRepository,
        ShardUnavailable,
    )
    from hashing import ConsistentHashRing, load_cluster_config


ROOT = Path(__file__).resolve().parent
PositiveID = Annotated[int, ApiPath(gt=0, le=2**63 - 1)]


class BookingBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    res_id: Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
    usr_id: Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
    request_id: Annotated[str, StringConstraints(min_length=1, max_length=128, pattern=r"\S")]


class CancelBody(BaseModel):
    model_config = ConfigDict(extra="forbid")
    resource_id: Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
    request_id: Annotated[str, StringConstraints(min_length=1, max_length=128, pattern=r"\S")]


def _payload_hash(obj: dict) -> str:
    canonical = json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def create_app(
    config_path: Path | None = None,
    ring: ConsistentHashRing | None = None,
    repositories: dict[str, ShardRepository] | None = None,
    initialize_db: bool = True,
) -> FastAPI:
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
            )
            for shard_id, ep in endpoints.items()
        }

    if initialize_db:
        for repo in repositories.values():
            repo.initialize()

    app = FastAPI(title="TimeBook Service", version="0.2.0")
    app.state.config_path = cfg_file
    app.state.ring = ring
    app.state.repos = repositories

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
                )
            else:
                app.state.repos[shard_id] = ShardRepository(
                    shard_id=ep.shard_id,
                    master_dsn=ep.master_dsn,
                    replica_dsn=ep.replica_dsn,
                    write_enabled=ep.write_enabled,
                )

    def repo_for_resource(resource_id: int) -> ShardRepository:
        shard_id = app.state.ring.get_shard(resource_id)
        return app.state.repos[shard_id]

    @app.get("/health")
    def health():
        return {"status": "ok", "service": "timebook"}

    @app.get("/resources")
    async def resources(x_user_id: Annotated[int, Header(gt=0)]):
        shard_repos = list(app.state.repos.values())

        async def fetch_one(repo: ShardRepository):
            try:
                rows = await asyncio.to_thread(repo.list_resources, True)
                return True, rows
            except ShardUnavailable:
                reload_endpoints()
                try:
                    rows = await asyncio.to_thread(repo.list_resources, True)
                    return True, rows
                except ShardUnavailable:
                    return False, []

        results = await asyncio.gather(*(fetch_one(r) for r in shard_repos))
        items: list[dict] = []
        partial = False
        for ok, rows in results:
            if not ok:
                partial = True
            else:
                items.extend(rows)
        items.sort(key=lambda item: item["res_id"])
        return {"items": items, "partial": partial}

    @app.post("/booking", status_code=201)
    async def create_booking(body: BookingBody, x_user_id: Annotated[int, Header(gt=0)]):
        if body.usr_id != x_user_id:
            raise HTTPException(status_code=403, detail="booking_not_owned")

        req_hash = _payload_hash(
            {
                "op": "book",
                "res_id": body.res_id,
                "usr_id": body.usr_id,
                "request_id": body.request_id,
            }
        )

        async def attempt():
            repo = repo_for_resource(body.res_id)
            return await asyncio.to_thread(
                repo.create_booking,
                body.res_id,
                body.usr_id,
                body.request_id,
                req_hash,
            )

        try:
            outcome = await attempt()
        except ShardUnavailable:
            reload_endpoints()
            try:
                outcome = await attempt()
            except ShardUnavailable:
                return JSONResponse(status_code=503, content={"detail": "timebook_unavailable"})
        except ResourceNotFound:
            raise HTTPException(status_code=404, detail="resource_not_found")
        except IdempotencyConflict:
            raise HTTPException(status_code=409, detail="idempotency_conflict")

        headers = {"Cache-Control": "no-store"}
        if outcome.retry_after is not None:
            headers["Retry-After"] = str(outcome.retry_after)
        return JSONResponse(status_code=outcome.status_code, content=outcome.payload, headers=headers)

    @app.post("/booking/{booking_id}/cancel")
    async def cancel_booking(
        booking_id: PositiveID,
        body: CancelBody,
        x_user_id: Annotated[int, Header(gt=0)],
    ):
        req_hash = _payload_hash(
            {
                "op": "cancel",
                "booking_id": booking_id,
                "resource_id": body.resource_id,
                "user_id": x_user_id,
                "request_id": body.request_id,
            }
        )

        async def attempt():
            repo = repo_for_resource(body.resource_id)
            return await asyncio.to_thread(
                repo.cancel_booking,
                booking_id,
                body.resource_id,
                x_user_id,
                body.request_id,
                req_hash,
            )

        try:
            outcome = await attempt()
        except ShardUnavailable:
            reload_endpoints()
            try:
                outcome = await attempt()
            except ShardUnavailable:
                return JSONResponse(status_code=503, content={"detail": "timebook_unavailable"})
        except ResourceNotFound:
            raise HTTPException(status_code=404, detail="resource_not_found")
        except BookingNotFound:
            raise HTTPException(status_code=404, detail="booking_not_found")
        except BookingNotOwned:
            raise HTTPException(status_code=403, detail="booking_not_owned")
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
    host = os.getenv("TIMEBOOK_HOST", "127.0.0.1")
    uvicorn.run(create_app(), host=host, port=port)