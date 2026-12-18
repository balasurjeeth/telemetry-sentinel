from datetime import datetime, timezone
import time

from pydantic import BaseModel, Field


class TelemetryPoint(BaseModel):
    sensor_id: str = Field(min_length=1, max_length=128)
    metric: str = Field(min_length=1, max_length=128)
    value: float = Field(allow_inf_nan=False)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    device_uptime_ms: int | None = Field(default=None, ge=0)
    host_monotonic_ns: int = Field(default_factory=time.monotonic_ns, ge=0)


class TelemetryBatch(BaseModel):
    points: list[TelemetryPoint] = Field(min_length=1, max_length=1000)
