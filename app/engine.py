import asyncio
import logging
import math
from collections import defaultdict, deque
from datetime import timezone
from statistics import fmean, pstdev
from typing import Any

from app.models import TelemetryPoint
from app.storage import SQLiteStore

logger = logging.getLogger(__name__)


class RollingZScore:
    def __init__(
        self, window_size: int = 100, min_samples: int = 20, threshold: float = 3.0
    ) -> None:
        self.window_size = window_size
        self.min_samples = min_samples
        self.threshold = threshold
        self._windows: dict[tuple[str, str], deque[float]] = defaultdict(
            lambda: deque(maxlen=self.window_size)
        )

    def check(self, point: TelemetryPoint) -> tuple[float | None, str | None]:
        window = self._windows[(point.sensor_id, point.metric)]
        score: float | None = None
        reason: str | None = None
        if len(window) >= self.min_samples:
            mean = fmean(window)
            deviation = pstdev(window)
            score = abs(point.value - mean) / deviation if deviation else (
                self.threshold + 1 if point.value != mean else 0.0
            )
            if score >= self.threshold:
                reason = f"Rolling Z-score {score:.2f} exceeds threshold {self.threshold:.2f}"
        if reason is None:
            window.append(point.value)
        return score, reason


class TelemetryEngine:
    def __init__(
        self,
        store: SQLiteStore,
        queue_size: int = 10_000,
        batch_size: int = 500,
        flush_interval_seconds: float = 0.25,
    ) -> None:
        if queue_size < 1:
            raise ValueError("queue_size must be positive")
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        if flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        self.store = store
        self.queue: asyncio.Queue[TelemetryPoint] = asyncio.Queue(maxsize=queue_size)
        self.batch_size = batch_size
        self.flush_interval_seconds = flush_interval_seconds
        self.dropped_samples = 0
        self.detector = RollingZScore()
        self.write_errors = 0
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._worker: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self._worker = asyncio.create_task(self._run(), name="telemetry-writer")

    async def stop(self) -> None:
        if self._worker is not None:
            await self.queue.join()
            self._worker.cancel()
            try:
                await self._worker
            except asyncio.CancelledError:
                pass
            self._worker = None

    def submit(self, points: list[TelemetryPoint]) -> tuple[int, int]:
        needed = max(0, self.queue.qsize() + len(points) - self.queue.maxsize)
        queued_to_drop = min(needed, self.queue.qsize())
        for _ in range(queued_to_drop):
            self.queue.get_nowait()
            self.queue.task_done()

        admitted_points = points[-self.queue.maxsize:]
        dropped_from_request = len(points) - len(admitted_points)
        dropped = queued_to_drop + dropped_from_request
        self.dropped_samples += dropped
        for point in admitted_points:
            self.queue.put_nowait(point)
        return len(admitted_points), dropped

    def subscribe(self) -> asyncio.Queue[dict[str, Any]]:
        queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=1000)
        self._subscribers.add(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        self._subscribers.discard(queue)

    def _publish(self, event: dict[str, Any]) -> None:
        for queue in tuple(self._subscribers):
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(event)
            except asyncio.QueueFull:
                logger.warning("Dropping a live event for a full WebSocket subscriber")

    async def _run(self) -> None:
        while True:
            first = await self.queue.get()
            batch = [first]
            flush_deadline = asyncio.get_running_loop().time() + self.flush_interval_seconds
            while len(batch) < self.batch_size:
                remaining = flush_deadline - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    batch.append(await asyncio.wait_for(self.queue.get(), timeout=remaining))
                except asyncio.TimeoutError:
                    break
            rows: list[tuple[Any, ...]] = []
            alert_rows: list[tuple[Any, ...]] = []
            events: list[dict[str, Any]] = []
            alert_events: list[dict[str, Any]] = []
            for point in batch:
                timestamp = point.timestamp
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=timezone.utc)
                timestamp_text = timestamp.astimezone(timezone.utc).isoformat()
                score, reason = self.detector.check(point)
                anomaly = reason is not None
                rows.append(
                    (
                        timestamp_text,
                        point.sensor_id,
                        point.metric,
                        point.value,
                        int(anomaly),
                        score,
                        point.device_uptime_ms,
                        point.host_monotonic_ns,
                    )
                )
                events.append({
                    "type": "telemetry",
                    "timestamp": timestamp_text,
                    "sensor_id": point.sensor_id,
                    "metric": point.metric,
                    "value": point.value,
                    "device_uptime_ms": point.device_uptime_ms,
                    "host_monotonic_ns": point.host_monotonic_ns,
                    "anomaly": anomaly,
                    "score": score,
                })
                if anomaly:
                    alert_row = (
                        timestamp_text,
                        point.sensor_id,
                        point.metric,
                        point.value,
                        score,
                        reason,
                        point.device_uptime_ms,
                        point.host_monotonic_ns,
                    )
                    alert_rows.append(alert_row)
                    alert_events.append({
                        "type": "alert",
                        "alert": dict(zip(
                            (
                                "timestamp",
                                "sensor_id",
                                "metric",
                                "value",
                                "score",
                                "reason",
                                "device_uptime_ms",
                                "host_monotonic_ns",
                            ),
                            alert_row,
                        )),
                    })
            try:
                await self.store.write_batch(rows, alert_rows)
            except Exception:
                self.write_errors += 1
                logger.exception("Failed to persist a telemetry batch; batch was discarded")
            else:
                for event in events:
                    self._publish(event)
                for event in alert_events:
                    self._publish(event)
            finally:
                for _ in batch:
                    self.queue.task_done()
