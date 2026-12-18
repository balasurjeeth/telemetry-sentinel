import asyncio

from app import main
from app.engine import TelemetryEngine
from app.models import TelemetryBatch, TelemetryPoint


def test_ingest_and_health_report_overload_drops(monkeypatch) -> None:
    engine = TelemetryEngine(store=None, queue_size=1)
    monkeypatch.setattr(main, "engine", engine)
    batch = TelemetryBatch(
        points=[
            TelemetryPoint(sensor_id="motor-1", metric="current", value=value)
            for value in (1, 2)
        ]
    )

    response = asyncio.run(main.ingest(batch))
    health = asyncio.run(main.health())

    assert response == {"accepted": 1, "dropped": 1, "total_dropped": 1, "queue_depth": 1}
    assert health["dropped_samples"] == 1
    assert health["queue_depth"] == 1
