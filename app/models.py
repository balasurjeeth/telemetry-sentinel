from datetime import datetime, timezone

from pydantic import BaseModel, Field


class TelemetryPoint(BaseModel):
    sensor_id: str = Field(min_length=1, max_length=128)
    metric: str = Field(min_length=1, max_length=128)
    value: float = Field(allow_inf_nan=False)
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class TelemetryBatch(BaseModel):
    points: list[TelemetryPoint] = Field(min_length=1, max_length=1000)
