import asyncio
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


class SQLiteStore:
    def __init__(self, path: str) -> None:
        self.path = path

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=5)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout = 5000")
        connection.execute("PRAGMA synchronous = NORMAL")
        return connection

    async def initialize(self) -> None:
        await asyncio.to_thread(self._initialize)

    def _initialize(self) -> None:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS telemetry (
                    id INTEGER PRIMARY KEY,
                    timestamp TEXT NOT NULL,
                    sensor_id TEXT NOT NULL,
                    metric TEXT NOT NULL,
                    value REAL NOT NULL,
                    anomaly INTEGER NOT NULL DEFAULT 0,
                    score REAL,
                    device_uptime_ms INTEGER,
                    host_monotonic_ns INTEGER
                );
                CREATE INDEX IF NOT EXISTS idx_telemetry_time
                    ON telemetry(timestamp DESC);
                CREATE INDEX IF NOT EXISTS idx_telemetry_sensor_metric_time
                    ON telemetry(sensor_id, metric, timestamp DESC);
                CREATE TABLE IF NOT EXISTS alerts (
                    id INTEGER PRIMARY KEY,
                    timestamp TEXT NOT NULL,
                    sensor_id TEXT NOT NULL,
                    metric TEXT NOT NULL,
                    value REAL NOT NULL,
                    score REAL NOT NULL,
                    reason TEXT NOT NULL,
                    device_uptime_ms INTEGER,
                    host_monotonic_ns INTEGER,
                    alert_code TEXT NOT NULL DEFAULT 'ANOMALY',
                    status TEXT NOT NULL DEFAULT 'triggered'
                );
                CREATE INDEX IF NOT EXISTS idx_alerts_time
                    ON alerts(timestamp DESC);
                """
            )
            for table in ("telemetry", "alerts"):
                columns = {
                    row["name"] for row in connection.execute(f"PRAGMA table_info({table})")
                }
                for name in ("device_uptime_ms", "host_monotonic_ns"):
                    if name not in columns:
                        connection.execute(f"ALTER TABLE {table} ADD COLUMN {name} INTEGER")
                if table == "alerts":
                    if "alert_code" not in columns:
                        connection.execute(
                            "ALTER TABLE alerts ADD COLUMN alert_code TEXT NOT NULL "
                            "DEFAULT 'ANOMALY'"
                        )
                    if "status" not in columns:
                        connection.execute(
                            "ALTER TABLE alerts ADD COLUMN status TEXT NOT NULL "
                            "DEFAULT 'triggered'"
                        )

    async def write_batch(
        self, rows: list[tuple[Any, ...]], alerts: list[tuple[Any, ...]]
    ) -> None:
        await asyncio.to_thread(self._write_batch, rows, alerts)

    def _write_batch(
        self, rows: list[tuple[Any, ...]], alerts: list[tuple[Any, ...]]
    ) -> None:
        with self._connect() as connection:
            connection.executemany(
                "INSERT INTO telemetry(timestamp, sensor_id, metric, value, anomaly, score, "
                "device_uptime_ms, host_monotonic_ns) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                rows,
            )
            if alerts:
                connection.executemany(
                    "INSERT INTO alerts(timestamp, sensor_id, metric, value, score, reason, "
                    "device_uptime_ms, host_monotonic_ns, alert_code, status) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    alerts,
                )

    async def write_alert_events(self, alerts: list[tuple[Any, ...]]) -> None:
        await asyncio.to_thread(self._write_alert_events, alerts)

    def _write_alert_events(self, alerts: list[tuple[Any, ...]]) -> None:
        with self._connect() as connection:
            connection.executemany(
                "INSERT INTO alerts(timestamp, sensor_id, metric, value, score, reason, "
                "device_uptime_ms, host_monotonic_ns, alert_code, status) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                alerts,
            )

    async def prune_before(self, cutoff: datetime) -> tuple[int, int]:
        return await asyncio.to_thread(self._prune_before, cutoff)

    def _prune_before(self, cutoff: datetime) -> tuple[int, int]:
        cutoff_text = cutoff.astimezone(timezone.utc).isoformat()
        with self._connect() as connection:
            telemetry_deleted = connection.execute(
                "DELETE FROM telemetry WHERE timestamp < ?", (cutoff_text,)
            ).rowcount
            alerts_deleted = connection.execute(
                "DELETE FROM alerts WHERE timestamp < ?", (cutoff_text,)
            ).rowcount
        return telemetry_deleted, alerts_deleted

    async def history(
        self,
        limit: int,
        sensor_id: str | None = None,
        metric: str | None = None,
        seconds: int | None = None,
    ) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._history, limit, sensor_id, metric, seconds)

    def _history(
        self,
        limit: int,
        sensor_id: str | None,
        metric: str | None,
        seconds: int | None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if sensor_id is not None:
            clauses.append("sensor_id = ?")
            params.append(sensor_id)
        if metric is not None:
            clauses.append("metric = ?")
            params.append(metric)
        if seconds is not None:
            clauses.append("timestamp >= ?")
            cutoff = datetime.now(timezone.utc) - timedelta(seconds=seconds)
            params.append(cutoff.isoformat())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._connect() as connection:
            rows = connection.execute(
                f"SELECT timestamp, sensor_id, metric, value, anomaly, score, "
                f"device_uptime_ms, host_monotonic_ns "
                f"FROM telemetry {where} ORDER BY timestamp DESC LIMIT ?",
                (*params, limit),
            ).fetchall()
        return [dict(row) for row in reversed(rows)]

    async def recent_alerts(self, limit: int) -> list[dict[str, Any]]:
        return await asyncio.to_thread(self._recent_alerts, limit)

    def _recent_alerts(self, limit: int) -> list[dict[str, Any]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT timestamp, sensor_id, metric, value, score, reason, "
                "device_uptime_ms, host_monotonic_ns, alert_code, status "
                "FROM alerts ORDER BY timestamp DESC, id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [dict(row) for row in rows]
