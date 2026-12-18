import pytest
from pydantic import ValidationError

from app.models import TelemetryPoint


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_telemetry_rejects_non_finite_values(value: float) -> None:
    with pytest.raises(ValidationError):
        TelemetryPoint(sensor_id="motor-1", metric="current", value=value)


def test_telemetry_timestamp_fields_default_and_accept_device_uptime() -> None:
    point = TelemetryPoint(
        sensor_id="motor-1",
        metric="current",
        value=2.4,
        device_uptime_ms=1250,
    )

    assert point.device_uptime_ms == 1250
    assert point.timestamp.tzinfo is not None
    assert point.host_monotonic_ns > 0


def test_telemetry_rejects_negative_device_uptime() -> None:
    with pytest.raises(ValidationError):
        TelemetryPoint(
            sensor_id="motor-1",
            metric="current",
            value=2.4,
            device_uptime_ms=-1,
        )
