# telemetry-sentinel

A small real-time telemetry starter: an async FastAPI ingestion API, a bounded `asyncio` queue, SQLite in WAL mode with batched writes, rolling Z-score anomaly detection, and a live browser dashboard.

## Run locally

Requires Python 3.11+.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn app.main:app --reload
```

Open <http://127.0.0.1:8000>. The database defaults to `telemetry.db`; set `TELEMETRY_DB` to change its path. API docs are at `/docs`.

In another terminal, generate sample motor current and temperature readings (including occasional spikes):

```powershell
pip install -r requirements-dev.txt
python simulator.py
```

## Ingest

`POST /api/telemetry` accepts batches of up to 1,000 points:

```json
{
  "points": [
    {"sensor_id": "motor-1", "metric": "current", "value": 2.4},
    {"sensor_id": "motor-1", "metric": "temperature", "value": 41.2}
  ]
}
```

`timestamp` is optional and defaults to the current UTC time. A successful response means the points were accepted into the in-memory queue; SQLite writes are batched asynchronously. A full queue returns HTTP 503 so senders can retry with backoff.

- `GET /api/health` — queue depth and write errors
- `GET /api/history?limit=300&sensor_id=motor-1&metric=current&seconds=3600` — recent readings
- `GET /api/alerts?limit=100` — persisted anomalies
- `WS /ws` — live readings and alert events

## Detection and storage

The detector maintains a bounded per-sensor/per-metric rolling baseline. Once it has 20 baseline samples, it flags values with an absolute Z-score of at least 3. Flagged values are excluded from the baseline to reduce contamination. Tune `window_size`, `min_samples`, and `threshold` in `app/engine.py` for your equipment and sampling rate; validate thresholds against real operating data before relying on alerts.

SQLite uses WAL mode, `synchronous=NORMAL`, indexed UTC timestamps, and batched transactions. All database work runs in a worker thread so requests and WebSocket handling don't block on synchronous SQLite calls. The queue is intentionally bounded; production senders should handle 503 responses, and deployments requiring durability across process crashes should add a durable broker before acknowledging ingestion.

## Tests

```powershell
pip install -r requirements-dev.txt
pytest
```
