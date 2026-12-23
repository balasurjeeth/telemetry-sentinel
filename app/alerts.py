import json
from dataclasses import dataclass, fields
from typing import Any

from app.models import TelemetryPoint


@dataclass(frozen=True)
class ChannelPolicy:
    high_trigger: float | None = None
    high_clear: float | None = None
    low_trigger: float | None = None
    low_clear: float | None = None
    cooldown_seconds: float | None = None
    expected_interval_seconds: float | None = None
    ewma_alpha: float | None = None
    drift_threshold: float | None = None

    def validate(self) -> None:
        if (self.high_trigger is None) != (self.high_clear is None):
            raise ValueError("high_trigger and high_clear must be configured together")
        if self.high_trigger is not None and self.high_trigger <= self.high_clear:
            raise ValueError("high_trigger must be greater than high_clear")
        if (self.low_trigger is None) != (self.low_clear is None):
            raise ValueError("low_trigger and low_clear must be configured together")
        if self.low_trigger is not None and self.low_trigger >= self.low_clear:
            raise ValueError("low_trigger must be less than low_clear")
        if self.cooldown_seconds is not None and self.cooldown_seconds < 0:
            raise ValueError("cooldown_seconds cannot be negative")
        if (
            self.expected_interval_seconds is not None
            and self.expected_interval_seconds <= 0
        ):
            raise ValueError("expected_interval_seconds must be positive")
        if self.ewma_alpha is not None and not 0 < self.ewma_alpha <= 1:
            raise ValueError("ewma_alpha must be greater than 0 and at most 1")
        if self.drift_threshold is not None and self.drift_threshold <= 0:
            raise ValueError("drift_threshold must be positive")

    @classmethod
    def from_mapping(cls, values: dict[str, Any]) -> "ChannelPolicy":
        if not isinstance(values, dict):
            raise ValueError("An alert policy must be a JSON object")
        allowed = {field.name for field in fields(cls)}
        unknown = values.keys() - allowed
        if unknown:
            raise ValueError(f"Unknown alert policy fields: {', '.join(sorted(unknown))}")
        parsed: dict[str, float] = {}
        for name, value in values.items():
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError(f"{name} must be a number")
            parsed[name] = float(value)
        policy = cls(**parsed)
        policy.validate()
        return policy


class AlertPolicies:
    def __init__(
        self,
        defaults: ChannelPolicy | None = None,
        metrics: dict[str, ChannelPolicy] | None = None,
        channels: dict[tuple[str, str], ChannelPolicy] | None = None,
    ) -> None:
        self.defaults = defaults or ChannelPolicy(
            cooldown_seconds=60.0,
            expected_interval_seconds=60.0,
            ewma_alpha=0.2,
            drift_threshold=3.0,
        )
        self.metrics = {
            "temperature": ChannelPolicy(high_trigger=70.0, high_clear=65.0)
        }
        for metric, policy in (metrics or {}).items():
            self.metrics[metric] = (
                self._merge(self.metrics[metric], policy)
                if metric in self.metrics
                else policy
            )
        self.channels = channels or {}

    @classmethod
    def from_json(cls, raw: str | None) -> "AlertPolicies":
        if not raw:
            return cls()
        config = json.loads(raw)
        if not isinstance(config, dict):
            raise ValueError("Alert configuration must be a JSON object")
        unknown = config.keys() - {"defaults", "metrics", "channels"}
        if unknown:
            raise ValueError(f"Unknown alert configuration sections: {', '.join(sorted(unknown))}")
        default_values = ChannelPolicy.from_mapping(config.get("defaults", {}))
        default_base = ChannelPolicy(
            cooldown_seconds=60.0,
            expected_interval_seconds=60.0,
            ewma_alpha=0.2,
            drift_threshold=3.0,
        )
        defaults = cls._merge(default_base, default_values)
        metric_config = config.get("metrics", {})
        channel_config = config.get("channels", {})
        if not isinstance(metric_config, dict) or not isinstance(channel_config, dict):
            raise ValueError("Alert metrics and channels must be JSON objects")
        metrics = {
            metric: ChannelPolicy.from_mapping(values)
            for metric, values in metric_config.items()
        }
        channels: dict[tuple[str, str], ChannelPolicy] = {}
        for sensor_id, sensor_policies in channel_config.items():
            if not isinstance(sensor_policies, dict):
                raise ValueError(f"Policies for channel {sensor_id} must be a JSON object")
            for metric, values in sensor_policies.items():
                channels[(sensor_id, metric)] = ChannelPolicy.from_mapping(values)
        return cls(defaults=defaults, metrics=metrics, channels=channels)

    @staticmethod
    def _merge(base: ChannelPolicy, override: ChannelPolicy) -> ChannelPolicy:
        values = {
            field.name: getattr(base, field.name) for field in fields(ChannelPolicy)
        }
        values.update({
            field.name: getattr(override, field.name)
            for field in fields(ChannelPolicy)
            if getattr(override, field.name) is not None
        })
        policy = ChannelPolicy(**values)
        policy.validate()
        return policy

    def for_channel(self, sensor_id: str, metric: str) -> ChannelPolicy:
        values: dict[str, float | None] = {
            field.name: getattr(self.defaults, field.name) for field in fields(ChannelPolicy)
        }
        metric_policy = self.metrics.get(metric)
        channel_policy = self.channels.get((sensor_id, metric))
        for policy in (metric_policy, channel_policy):
            if policy is not None:
                values.update({
                    field.name: getattr(policy, field.name)
                    for field in fields(ChannelPolicy)
                    if getattr(policy, field.name) is not None
                })
        return ChannelPolicy(**values)


@dataclass(frozen=True)
class AlertTransition:
    code: str
    status: str
    reason: str


class HysteresisAlerts:
    def __init__(self, policies: AlertPolicies) -> None:
        self.policies = policies
        self._active: dict[tuple[str, str], str] = {}
        self._cooldown_until: dict[tuple[str, str], float] = {}

    def allow_alert(self, sensor_id: str, metric: str, now: float) -> bool:
        key = (sensor_id, metric)
        if now < self._cooldown_until.get(key, 0.0):
            return False
        cooldown = self.policies.for_channel(sensor_id, metric).cooldown_seconds or 0.0
        self._cooldown_until[key] = now + cooldown
        return True

    def observe(self, point: TelemetryPoint, now: float) -> AlertTransition | None:
        key = (point.sensor_id, point.metric)
        policy = self.policies.for_channel(*key)
        active = self._active.get(key)

        if active == "high" and point.value <= policy.high_clear:
            self._active.pop(key)
            return AlertTransition(
                "THRESHOLD_HIGH", "resolved",
                f"{point.metric} returned to the clear range at {point.value:g}",
            )
        if active == "low" and point.value >= policy.low_clear:
            self._active.pop(key)
            return AlertTransition(
                "THRESHOLD_LOW", "resolved",
                f"{point.metric} returned to the clear range at {point.value:g}",
            )

        if active is not None:
            return None
        if policy.high_trigger is not None and point.value >= policy.high_trigger:
            if not self.allow_alert(*key, now):
                return None
            self._active[key] = "high"
            return AlertTransition(
                "THRESHOLD_HIGH", "triggered",
                f"{point.metric} reached {point.value:g} (trigger {policy.high_trigger:g})",
            )
        if policy.low_trigger is not None and point.value <= policy.low_trigger:
            if not self.allow_alert(*key, now):
                return None
            self._active[key] = "low"
            return AlertTransition(
                "THRESHOLD_LOW", "triggered",
                f"{point.metric} reached {point.value:g} (trigger {policy.low_trigger:g})",
            )
        return None
