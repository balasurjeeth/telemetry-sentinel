from datetime import datetime, timezone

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
