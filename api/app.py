"""FastAPI + SSE read-only bridge for the StreamGuard dashboard."""

from __future__ import annotations

import asyncio
import json
import queue
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

from .settings import DashboardSettings
from .store import EVENT_KINDS, EventHub


settings = DashboardSettings.from_env()
hub = EventHub(settings)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    hub.start()
    yield
    hub.stop()


app = FastAPI(title="StreamGuard Dashboard Bridge", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[origin.strip() for origin in settings.cors_origins if origin.strip()],
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"],
)


@app.get("/api/health")
def health() -> dict:
    return hub.health()


@app.get("/api/stats")
def stats() -> dict:
    return hub.store.stats()


@app.get("/api/events")
def events(
    kind: Literal["all", "raw", "trusted", "review", "historical"] = Query("all"),
    limit: int = Query(50, ge=1, le=500),
    vehicle_id: str | None = Query(None, alias="vehicleId"),
) -> dict:
    return {"events": hub.store.events(kind=kind, limit=limit, vehicle_id=vehicle_id)}


@app.get("/api/vehicles")
def vehicles() -> dict:
    return {"vehicles": hub.store.vehicles()}


@app.get("/api/vehicles/{vehicle_id}")
def vehicle(vehicle_id: str) -> dict:
    result = hub.store.vehicle(vehicle_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Vehicle not found")
    return result


@app.get("/api/events/stream")
async def event_stream(request: Request):
    subscriber: queue.Queue = queue.Queue(maxsize=100)
    hub.subscribe(subscriber)

    async def generate():
        try:
            while not await request.is_disconnected():
                try:
                    event = await asyncio.to_thread(subscriber.get, True, 15)
                    yield f"data: {json.dumps(event, separators=(',', ':'))}\n\n"
                except queue.Empty:
                    yield ": keepalive\n\n"
        finally:
            hub.unsubscribe(subscriber)

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )
