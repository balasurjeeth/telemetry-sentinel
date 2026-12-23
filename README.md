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

The detector maintains a bounded per-sensor/per-metric rolling baseline. Once it has 20 baseline samples, it flags values with an absolute Z-score of at least 3. An EWMA detector also tracks gradual drift against the initial 20-sample calibration baseline; its default alpha is 0.2 and it triggers at 3 standard deviations, clearing below 1.5. Both detectors can be tuned per metric or channel through `TELEMETRY_ALERT_CONFIG`.

Temperature channels default to a high alert at 70 and clear at 65. Trigger alerts are suppressed by a per-channel 60-second cooldown; active threshold alerts do not repeat while values remain outside the hysteresis band. Low thresholds can also be configured. Heartbeat monitoring tracks channels after their first accepted sample and emits `NODE_OFFLINE` after three expected intervals without telemetry; a returning channel resolves the alert. Defaults are configurable with a JSON environment variable, for example:

```powershell
$env:TELEMETRY_ALERT_CONFIG = '{"defaults":{"cooldown_seconds":60,"expected_interval_seconds":60,"ewma_alpha":0.2,"drift_threshold":3},"metrics":{"temperature":{"high_trigger":70,"high_clear":65}},"channels":{"motor-1":{"temperature":{"expected_interval_seconds":30,"high_trigger":80,"high_clear":75}}}}'
```

Metric policies override defaults, and channel policies override metric policies. A channel-specific policy can set high/low thresholds and clear levels, cooldown, heartbeat interval, EWMA alpha, and drift threshold. Channels that have never sent a sample are not known to the heartbeat monitor.

SQLite uses WAL mode, `synchronous=NORMAL`, indexed UTC timestamps, and batched transactions. The writer flushes at 500 rows or after 250 ms, whichever comes first. A background retention task removes telemetry and alerts older than seven days at startup and hourly thereafter. A startup migration adds nullable `device_uptime_ms` and `host_monotonic_ns` columns to existing telemetry and alert tables; new samples persist both clocks. All database work runs in a worker thread so requests and WebSocket handling don't block on synchronous SQLite calls. Deployments requiring durability across process crashes should add a durable broker before acknowledging ingestion.

For serial or other byte-stream readers, `app/framing.py` provides a hardware-independent incremental parser. Frames use `0xAA55`, a 16-bit big-endian payload length, payload bytes, and CRC-16/CCITT-FALSE over the length plus payload. `FrameParser.feed()` buffers fragments, rejects bad CRC/oversized frames, and resynchronizes without raising on corrupt input.

## Tests

```powershell
pip install -r requirements-dev.txt
pytest
```
