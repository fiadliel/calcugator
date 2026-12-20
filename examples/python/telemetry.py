"""Bounded best-effort telemetry. Only consumers call external instrumentation."""

from collections.abc import Iterator
from dataclasses import dataclass
from queue import Empty, Full, Queue
from typing import Any


@dataclass(frozen=True, slots=True)
class Event:
    name: str
    operation: str
    count: int = 1
    reason: str | None = None
    policy: str | None = None
    elapsed_ns: int | None = None


class Telemetry:
    """Drain from a separate worker. A full buffer drops the incoming event."""

    def __init__(self, capacity: int):
        if type(capacity) is not int or capacity <= 0:
            raise ValueError("Expected positive telemetry capacity")
        self._events: Queue[Event] = Queue(maxsize=capacity)
        self.dropped = 0

    def _emit(self, event: Event) -> None:
        try:
            self._events.put_nowait(event)
        except Full:
            self.dropped += 1

    def drain(self) -> Iterator[Event]:
        """Read pending events without waiting for producers."""
        while True:
            try:
                event = self._events.get_nowait()
            except Empty:
                return
            self._events.task_done()
            yield event


class OpenTelemetryMetrics:
    """Pass an OpenTelemetry Meter and call record only from a consumer."""

    def __init__(self, meter: Any):
        self.events = meter.create_counter("calcugator.events")
        self.duration = meter.create_histogram("calcugator.attempt.duration", unit="s")

    def record(self, event: Event) -> None:
        attributes = {"operation": event.operation, "event": event.name}
        if event.reason is not None:
            attributes["reason"] = event.reason
        if event.policy is not None:
            attributes["policy"] = event.policy
        self.events.add(event.count, attributes)
        if event.elapsed_ns is not None:
            self.duration.record(event.elapsed_ns / 1_000_000_000, attributes)
