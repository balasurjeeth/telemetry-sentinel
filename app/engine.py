import asyncio
import logging
import math
from collections import defaultdict, deque
from datetime import datetime, timezone
from statistics import fmean, pstdev
import time
from typing import Any

from app.alerts import AlertPolicies, AlertTransition, HysteresisAlerts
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


class EWMADriftDetector:
    def __init__(self, min_samples: int = 20) -> None:
        if min_samples < 2:
            raise ValueError("min_samples must be at least 2")
        self.min_samples = min_samples
        self._baseline: dict[tuple[str, str], list[float]] = defaultdict(list)
        self._mean: dict[tuple[str, str], float] = {}
        self._scale: dict[tuple[str, str], float] = {}
        self._ewma: dict[tuple[str, str], float] = {}

    def score(self, point: TelemetryPoint, alpha: float = 0.2) -> float | None:
        if not 0 < alpha <= 1:
            raise ValueError("alpha must be greater than 0 and at most 1")
        key = (point.sensor_id, point.metric)
        if key not in self._mean:
            baseline = self._baseline[key]
            baseline.append(point.value)
            if len(baseline) < self.min_samples:
                return None
            mean = fmean(baseline)
            deviation = pstdev(baseline)
            self._mean[key] = mean
            self._scale[key] = max(deviation, abs(mean) * 0.001, 1e-6)
            self._ewma[key] = mean
            return None

        self._ewma[key] = alpha * point.value + (1 - alpha) * self._ewma[key]
        return abs(self._ewma[key] - self._mean[key]) / self._scale[key]


class TelemetryEngine:
    def __init__(
        self,
        store: SQLiteStore,
        queue_size: int = 10_000,
        batch_size: int = 500,
        flush_interval_seconds: float = 0.25,
        policies: AlertPolicies | None = None,
        heartbeat_check_interval: float = 1.0,
    ) -> None:
        if queue_size < 1:
            raise ValueError("queue_size must be positive")
        if batch_size < 1:
            raise ValueError("batch_size must be positive")
        if flush_interval_seconds <= 0:
            raise ValueError("flush_interval_seconds must be positive")
        if heartbeat_check_interval <= 0:
            raise ValueError("heartbeat_check_interval must be positive")
        self.store = store
        self.queue: asyncio.Queue[TelemetryPoint] = asyncio.Queue(maxsize=queue_size)
        self.batch_size = batch_size
        self.flush_interval_seconds = flush_interval_seconds
        self.heartbeat_check_interval = heartbeat_check_interval
        self.dropped_samples = 0
        self.detector = RollingZScore()
        self.drift_detector = EWMADriftDetector()
        self._drift_active: set[tuple[str, str]] = set()
        self.policies = policies or AlertPolicies()
        self.alerts = HysteresisAlerts(self.policies)
        self._last_seen: dict[tuple[str, str], float] = {}
        self._last_points: dict[tuple[str, str], TelemetryPoint] = {}
        self._offline: set[tuple[str, str]] = set()
        self.write_errors = 0
        self._subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._worker: asyncio.Task[None] | None = None
        self._heartbeat_worker: asyncio.Task[None] | None = None

    async def start(self) -> None:
        self._worker = asyncio.create_task(self._run(), name="telemetry-writer")
        self._heartbeat_worker = asyncio.create_task(
            self._monitor_heartbeats(), name="telemetry-heartbeat-monitor"
        )

    async def stop(self) -> None:
        if self._heartbeat_worker is not None:
            self._heartbeat_worker.cancel()
            try:
                await self._heartbeat_worker
            except asyncio.CancelledError:
                pass
            self._heartbeat_worker = None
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
        received_at = time.monotonic()
        for point in admitted_points:
            self.queue.put_nowait(point)
            key = (point.sensor_id, point.metric)
            self._last_seen[key] = received_at
            self._last_points[key] = point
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
            recovered_channels: set[tuple[str, str]] = set()
            for point in batch:
                timestamp = point.timestamp
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=timezone.utc)
                timestamp_text = timestamp.astimezone(timezone.utc).isoformat()
                score, reason = self.detector.check(point)
                now = time.monotonic()
                key = (point.sensor_id, point.metric)
                policy = self.policies.for_channel(*key)
                drift_score = self.drift_detector.score(
                    point, alpha=policy.ewma_alpha or 0.2
                )
                transition = self.alerts.observe(point, now)
                if transition is None and drift_score is not None:
                    drift_threshold = policy.drift_threshold or 3.0
                    if key in self._drift_active:
                        if drift_score <= drift_threshold * 0.5:
                            self._drift_active.remove(key)
                            transition = AlertTransition(
                                "EWMA_DRIFT",
                                "resolved",
                                f"EWMA drift returned below {drift_threshold * 0.5:g} standard deviations",
                            )
                    elif (
                        drift_score >= drift_threshold
                        and self.alerts.allow_alert(*key, now)
                    ):
                        self._drift_active.add(key)
                        transition = AlertTransition(
                            "EWMA_DRIFT",
                            "triggered",
                            f"EWMA drift score {drift_score:.2f} exceeds "
                            f"threshold {drift_threshold:.2f}",
                        )
                if (
                    transition is None
                    and reason is not None
                    and self.alerts.allow_alert(
                        point.sensor_id, point.metric, now
                    )
                ):
                    transition = AlertTransition("ANOMALY", "triggered", reason)
                anomaly = reason is not None or (
                    transition is not None and transition.status == "triggered"
                )
                alert_score = (
                    drift_score
                    if transition is not None and transition.code == "EWMA_DRIFT"
                    else score
                )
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
                if transition is not None:
                    alert_rows.append(
                        self._alert_row(point, timestamp_text, alert_score, transition)
                    )
                    alert_events.append(
                        self._alert_event(point, timestamp_text, alert_score, transition)
                    )
                key = (point.sensor_id, point.metric)
                if key in self._offline:
                    recovered_channels.add(key)
                    online = AlertTransition(
                        "NODE_OFFLINE", "resolved", "Telemetry resumed"
                    )
                    alert_rows.append(
                        self._alert_row(point, timestamp_text, score, online)
                    )
                    alert_events.append(
                        self._alert_event(point, timestamp_text, score, online)
                    )
            try:
                await self.store.write_batch(rows, alert_rows)
            except Exception:
                self.write_errors += 1
                logger.exception("Failed to persist a telemetry batch; batch was discarded")
            else:
                self._offline.difference_update(recovered_channels)
                for event in events:
                    self._publish(event)
                for event in alert_events:
                    self._publish(event)
            finally:
                for _ in batch:
                    self.queue.task_done()

    async def _monitor_heartbeats(self) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_check_interval)
            now = time.monotonic()
            timestamp = datetime.now(timezone.utc).isoformat()
            expired: list[tuple[tuple[str, str], TelemetryPoint]] = []
            for key, last_seen in self._last_seen.items():
                policy = self.policies.for_channel(*key)
                interval = policy.expected_interval_seconds or 60.0
                if key not in self._offline and now - last_seen >= interval * 3:
                    expired.append((key, self._last_points[key]))
            if not expired:
                continue

            alert_rows = []
            alert_events = []
            for _, point in expired:
                transition = AlertTransition(
                    "NODE_OFFLINE",
                    "triggered",
                    f"No telemetry for at least "
                    f"{self.policies.for_channel(point.sensor_id, point.metric).expected_interval_seconds * 3:g} seconds",
                )
                alert_rows.append(
                    self._alert_row(point, timestamp, 0.0, transition)
                )
                alert_events.append(
                    self._alert_event(point, timestamp, 0.0, transition)
                )
            try:
                await self.store.write_batch([], alert_rows)
            except Exception:
                self.write_errors += 1
                logger.exception("Failed to persist node-offline alerts")
            else:
                self._offline.update(key for key, _ in expired)
                for event in alert_events:
                    self._publish(event)

    @staticmethod
    def _alert_row(
        point: TelemetryPoint,
        timestamp: str,
        score: float | None,
        transition: AlertTransition,
    ) -> tuple[Any, ...]:
        return (
            timestamp,
            point.sensor_id,
            point.metric,
            point.value,
            score if score is not None else 0.0,
            transition.reason,
            point.device_uptime_ms,
            point.host_monotonic_ns,
            transition.code,
            transition.status,
        )

    @classmethod
    def _alert_event(
        cls,
        point: TelemetryPoint,
        timestamp: str,
        score: float | None,
        transition: AlertTransition,
    ) -> dict[str, Any]:
        row = cls._alert_row(point, timestamp, score, transition)
        return {
            "type": "alert" if transition.status == "triggered" else "alert_cleared",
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
                    "alert_code",
                    "status",
                ),
                row,
            )),
        }
