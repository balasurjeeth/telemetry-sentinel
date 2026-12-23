import pytest

from app.alerts import AlertPolicies, HysteresisAlerts
from app.models import TelemetryPoint


def point(value: float, sensor_id: str = "motor-1") -> TelemetryPoint:
    return TelemetryPoint(sensor_id=sensor_id, metric="temperature", value=value)


def test_temperature_hysteresis_triggers_and_clears_inside_deadband() -> None:
    alerts = HysteresisAlerts(AlertPolicies())

    assert alerts.observe(point(69.9), now=0) is None
    triggered = alerts.observe(point(70), now=1)
    assert triggered is not None
    assert (triggered.code, triggered.status) == ("THRESHOLD_HIGH", "triggered")
    assert alerts.observe(point(66), now=2) is None

    cleared = alerts.observe(point(65), now=3)
    assert cleared is not None
    assert (cleared.code, cleared.status) == ("THRESHOLD_HIGH", "resolved")


def test_per_channel_policy_overrides_metric_default_and_cooldown_is_scoped() -> None:
    policies = AlertPolicies.from_json(
        '{"channels":{"motor-1":{"temperature":{'
        '"high_trigger":80,"high_clear":75,"cooldown_seconds":10}}}}'
    )
    alerts = HysteresisAlerts(policies)

    assert alerts.observe(point(80), now=0) is not None
    assert alerts.observe(point(75), now=1).status == "resolved"
    assert alerts.observe(point(80), now=2) is None
    assert alerts.observe(point(80), now=10.1) is not None
    assert alerts.observe(point(70, "motor-2"), now=0) is not None


def test_alert_policy_rejects_invalid_hysteresis() -> None:
    with pytest.raises(ValueError, match="high_trigger"):
        AlertPolicies.from_json(
            '{"metrics":{"temperature":{"high_trigger":65,"high_clear":70}}}'
        )


def test_channel_overrides_inherit_defaults_and_temperature_hysteresis() -> None:
    policies = AlertPolicies.from_json(
        '{"defaults":{"cooldown_seconds":5},'
        '"metrics":{"temperature":{"cooldown_seconds":7}},'
        '"channels":{"motor-1":{"temperature":{"expected_interval_seconds":30}}}}'
    )

    policy = policies.for_channel("motor-1", "temperature")

    assert (policy.high_trigger, policy.high_clear) == (70.0, 65.0)
    assert policy.cooldown_seconds == 7
    assert policy.expected_interval_seconds == 30
    assert policy.ewma_alpha == 0.2


def test_alert_policy_rejects_non_numeric_fields() -> None:
    with pytest.raises(ValueError, match="cooldown_seconds must be a number"):
        AlertPolicies.from_json('{"defaults":{"cooldown_seconds":"soon"}}')
