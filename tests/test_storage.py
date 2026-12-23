import asyncio
import sqlite3
from datetime import datetime, timedelta, timezone

from app.storage import SQLiteStore


def test_startup_migrates_existing_database_and_persists_timestamps(tmp_path) -> None:
    path = tmp_path / "legacy.db"
    timestamp = datetime.now(timezone.utc).isoformat()
    legacy_timestamp = "2020-01-01T00:00:00+00:00"
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            CREATE TABLE telemetry (
                id INTEGER PRIMARY KEY, timestamp TEXT NOT NULL, sensor_id TEXT NOT NULL,
                metric TEXT NOT NULL, value REAL NOT NULL, anomaly INTEGER NOT NULL DEFAULT 0,
                score REAL
            );
            CREATE TABLE alerts (
                id INTEGER PRIMARY KEY, timestamp TEXT NOT NULL, sensor_id TEXT NOT NULL,
                metric TEXT NOT NULL, value REAL NOT NULL, score REAL NOT NULL, reason TEXT NOT NULL
            );
            """
        )
        connection.execute(
            "INSERT INTO telemetry(timestamp, sensor_id, metric, value) VALUES (?, ?, ?, ?)",
            (legacy_timestamp, "motor-1", "current", 1.0),
        )

    store = SQLiteStore(str(path))
    asyncio.run(store.initialize())
    asyncio.run(
        store.write_batch(
            [(timestamp, "motor-1", "current", 2.4, 0, None, 1250, 987654321)],
            [
                (
                    timestamp, "motor-1", "current", 9.0, 4.2, "spike", 1250,
                    987654322, "ANOMALY", "triggered",
                )
            ],
        )
    )

    history = asyncio.run(store.history(10))
    assert history[0]["device_uptime_ms"] is None
    assert history[1]["device_uptime_ms"] == 1250
    assert history[1]["host_monotonic_ns"] == 987654321

    alerts = asyncio.run(store.recent_alerts(10))
    assert alerts[0]["device_uptime_ms"] == 1250
    assert alerts[0]["host_monotonic_ns"] == 987654322
    assert alerts[0]["alert_code"] == "ANOMALY"
    assert alerts[0]["status"] == "triggered"


def test_write_alert_events_persists_code_and_resolution(tmp_path) -> None:
    store = SQLiteStore(str(tmp_path / "events.db"))
    asyncio.run(store.initialize())
    timestamp = datetime.now(timezone.utc).isoformat()
    asyncio.run(
        store.write_alert_events(
            [
                (
                    timestamp,
                    "motor-1",
                    "temperature",
                    72.0,
                    0.0,
                    "temperature reached 72",
                    None,
                    123,
                    "THRESHOLD_HIGH",
                    "triggered",
                ),
                (
                    timestamp,
                    "motor-1",
                    "temperature",
                    64.0,
                    0.0,
                    "temperature returned to the clear range",
                    None,
                    124,
                    "THRESHOLD_HIGH",
                    "resolved",
                ),
            ]
        )
    )

    alerts = asyncio.run(store.recent_alerts(10))

    assert [alert["status"] for alert in alerts] == ["resolved", "triggered"]
    assert all(alert["alert_code"] == "THRESHOLD_HIGH" for alert in alerts)


def test_prune_before_removes_expired_telemetry_and_alerts(tmp_path) -> None:
    store = SQLiteStore(str(tmp_path / "retention.db"))
    asyncio.run(store.initialize())
    old_timestamp = (datetime.now(timezone.utc) - timedelta(days=8)).isoformat()
    recent_timestamp = datetime.now(timezone.utc).isoformat()
    asyncio.run(
        store.write_batch(
            [
                (old_timestamp, "motor-1", "current", 1.0, 0, None, None, None),
                (recent_timestamp, "motor-1", "current", 2.0, 0, None, None, None),
            ],
            [
                (
                    old_timestamp, "motor-1", "current", 8.0, 4.0, "spike",
                    None, None, "ANOMALY", "triggered",
                ),
                (
                    recent_timestamp, "motor-1", "current", 9.0, 4.5, "spike",
                    None, None, "ANOMALY", "triggered",
                ),
            ],
        )
    )

    deleted = asyncio.run(
        store.prune_before(datetime.now(timezone.utc) - timedelta(days=7))
    )

    assert deleted == (1, 1)
    assert len(asyncio.run(store.history(10))) == 1
    assert len(asyncio.run(store.recent_alerts(10))) == 1
