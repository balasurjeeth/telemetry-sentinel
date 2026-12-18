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
    {
      "sensor_id": "motor-1",
      "metric": "current",
      "value": 2.4,
      "device_uptime_ms": 12500,
      "host_monotonic_ns": 987654321000
    },
    {"sensor_id": "motor-1", "metric": "temperature", "value": 41.2}
  ]
}
```

`timestamp` is optional and defaults to the current UTC time. `device_uptime_ms` is an optional non-negative device clock; `host_monotonic_ns` defaults to the collector's `time.monotonic_ns()` when omitted. Pydantic rejects non-finite numeric values.

The ingestion queue is bounded and non-blocking: when it fills, the oldest queued samples are discarded so the newest live data can be admitted. Oversized incoming batches retain their newest points. The response includes `accepted` (incoming points retained), `dropped` (all samples discarded to make room for this request), and cumulative `total_dropped`; `GET /api/health` exposes the cumulative count as `dropped_samples`. SQLite writes remain batched asynchronously, and anomaly detection and alert publishing are unchanged.

- `GET /api/health` - queue depth, dropped sample count, and write errors
- `GET /api/history?limit=300&sensor_id=motor-1&metric=current&seconds=3600` — recent readings
- `GET /api/alerts?limit=100` — persisted anomalies
- `WS /ws` — live readings and alert events

## Detection and storage

The detector maintains a bounded per-sensor/per-metric rolling baseline. Once it has 20 baseline samples, it flags values with an absolute Z-score of at least 3. Flagged values are excluded from the baseline to reduce contamination. Tune `window_size`, `min_samples`, and `threshold` in `app/engine.py` for your equipment and sampling rate; validate thresholds against real operating data before relying on alerts.

SQLite uses WAL mode, `synchronous=NORMAL`, indexed UTC timestamps, and batched transactions. The writer flushes at 500 rows or after 250 ms, whichever comes first. A background retention task removes telemetry and alerts older than seven days at startup and hourly thereafter. A startup migration adds nullable `device_uptime_ms` and `host_monotonic_ns` columns to existing telemetry and alert tables; new samples persist both clocks. All database work runs in a worker thread so requests and WebSocket handling don't block on synchronous SQLite calls. Deployments requiring durability across process crashes should add a durable broker before acknowledging ingestion.

For serial or other byte-stream readers, `app/framing.py` provides a hardware-independent incremental parser. Frames use `0xAA55`, a 16-bit big-endian payload length, payload bytes, and CRC-16/CCITT-FALSE over the length plus payload. `FrameParser.feed()` buffers fragments, rejects bad CRC/oversized frames, and resynchronizes without raising on corrupt input.

## Tests

```powershell
pip install -r requirements-dev.txt
pytest
```
