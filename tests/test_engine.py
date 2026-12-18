import asyncio
from datetime import datetime, timezone
from threading import Event

from app.engine import RollingZScore
from app.models import TelemetryPoint


def point(value: float, metric: str = "current", sensor: str = "motor-1") -> TelemetryPoint:
    return TelemetryPoint(
        sensor_id=sensor,
        metric=metric,
        value=value,
        timestamp=datetime.now(timezone.utc),
    )


def test_detector_waits_for_baseline_then_flags_spike_without_contaminating_window() -> None:
    detector = RollingZScore(window_size=10, min_samples=5, threshold=3)
    for value in (2.0, 2.1, 1.9, 2.0, 2.0):
        score, reason = detector.check(point(value))
        assert score is None
        assert reason is None

    score, reason = detector.check(point(8.0))
    assert score is not None and score >= 3
    assert reason is not None
    assert len(detector._windows[("motor-1", "current")]) == 5


def test_detector_tracks_metrics_and_sensors_independently() -> None:
    detector = RollingZScore(window_size=10, min_samples=2, threshold=3)
    detector.check(point(1.0))
    detector.check(point(1.1))

    score, reason = detector.check(point(1.0, metric="temperature"))
    assert score is None
    assert reason is None
    score, reason = detector.check(point(1.0, sensor="motor-2"))
    assert score is None
    assert reason is None


def test_submit_drops_oldest_samples_and_admits_newest() -> None:
    from app.engine import TelemetryEngine

    engine = TelemetryEngine(store=None, queue_size=3, batch_size=2)

    assert engine.submit([point(1), point(2)]) == (2, 0)
    assert engine.submit([point(3), point(4)]) == (2, 1)
    assert [item.value for item in engine.queue._queue] == [2, 3, 4]
    assert engine.submit([point(value) for value in (5, 6, 7, 8, 9)]) == (3, 5)
    queued = [engine.queue.get_nowait() for _ in range(3)]
    assert [item.value for item in queued] == [7, 8, 9]
    for _ in queued:
        engine.queue.task_done()
    assert engine.dropped_samples == 6


def test_partial_batch_flushes_after_interval() -> None:
    from app.engine import TelemetryEngine

    class Store:
        def __init__(self) -> None:
            self.written = Event()
            self.row_count = 0

        async def write_batch(self, rows, alerts) -> None:
            self.row_count = len(rows)
            self.written.set()

    async def run() -> None:
        store = Store()
        engine = TelemetryEngine(
            store=store, batch_size=10, flush_interval_seconds=0.01
        )
        await engine.start()
        engine.submit([point(1.0)])
        try:
            assert await asyncio.to_thread(store.written.wait, 1)
            assert store.row_count == 1
        finally:
            await engine.stop()

    asyncio.run(run())
