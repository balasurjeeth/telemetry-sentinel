import asyncio
import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse

from app.engine import TelemetryEngine
from app.models import TelemetryBatch
from app.storage import SQLiteStore

store = SQLiteStore(os.getenv("TELEMETRY_DB", "telemetry.db"))
engine = TelemetryEngine(store)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await store.initialize()
    await engine.start()
    try:
        yield
    finally:
        await engine.stop()


app = FastAPI(title="Telemetry Sentinel", version="0.1.0", lifespan=lifespan)


@app.get("/")
async def dashboard() -> FileResponse:
    return FileResponse("app/static/index.html")


@app.post("/api/telemetry", status_code=202)
async def ingest(batch: TelemetryBatch) -> dict[str, Any]:
    accepted, dropped = engine.submit(batch.points)
    return {
        "accepted": accepted,
        "dropped": dropped,
        "total_dropped": engine.dropped_samples,
        "queue_depth": engine.queue.qsize(),
    }


@app.get("/api/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "queue_depth": engine.queue.qsize(),
        "dropped_samples": engine.dropped_samples,
        "write_errors": engine.write_errors,
    }


@app.get("/api/history")
async def history(
    limit: int = Query(default=300, ge=1, le=1000),
    sensor_id: str | None = None,
    metric: str | None = None,
    seconds: int | None = Query(default=None, ge=1, le=604800),
) -> list[dict[str, Any]]:
    return await store.history(limit, sensor_id, metric, seconds)


@app.get("/api/alerts")
async def alerts(limit: int = Query(default=100, ge=1, le=1000)) -> list[dict[str, Any]]:
    return await store.recent_alerts(limit)


@app.websocket("/ws")
async def live(websocket: WebSocket) -> None:
    await websocket.accept()
    subscriber = engine.subscribe()
    try:
        while True:
            event = await subscriber.get()
            await websocket.send_json(event)
    except (WebSocketDisconnect, asyncio.CancelledError):
        pass
    finally:
        engine.unsubscribe(subscriber)
