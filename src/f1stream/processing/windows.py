"""Tumbling event-time windows, the watermark, and the window store.

The watermark is tracked per partition and combined by MINIMUM, then shifted
back by the allowed lateness. A window closes when its end is at or before the
watermark. An event whose timestamp is strictly before the watermark is late:
it goes to the late side output and is counted, never folded into a window
that was already emitted, because that would rewrite a number someone may
already have read.

Why the minimum and not the maximum event time seen anywhere: the broker only
orders events inside a partition. Taking the maximum across partitions lets
one fast partition drag the watermark to the end of the session while another
partition is still minutes behind, which marks the slow partition's normal
events as late. The first version of this did exactly that and lost 23,378 of
27,945 events in the Kafka run; ADR 0009 records the fix.

A partition that stops producing (a retired car, a dead producer) would hold
the minimum back forever, so a partition with no event for
`idle_timeout_s` of wall time is treated as idle and excluded. Idleness is
measured in processing time, not event time: an event-time gap would call a
partition idle simply because it is being read more slowly, which is what
happened when this used an event-time gap and marked 23,378 normal events as
late. Idle partitions rejoin the minimum as soon as they emit again.

Boundary rule, stated once and tested:
  event_time <  watermark  -> late
  event_time == watermark  -> on time (the watermark is inclusive)
  window.end <= watermark  -> closed
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Iterable

from ..schema import ValidatedEvent

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True, order=True)
class Window:
    start: datetime
    end: datetime

    def contains(self, moment: datetime) -> bool:
        return self.start <= moment < self.end


def window_for(event_time: datetime, size_s: int) -> Window:
    """Tumbling window aligned to the UTC epoch, so alignment never depends on run order."""
    offset_s = (event_time - EPOCH).total_seconds()
    start_s = (offset_s // size_s) * size_s
    start = EPOCH + timedelta(seconds=start_s)
    return Window(start=start, end=start + timedelta(seconds=size_s))


class WatermarkTracker:
    def __init__(
        self,
        allowed_lateness_s: int,
        idle_timeout_s: float | None = None,
        now_source: Callable[[], float] = time.monotonic,
        partition_ids: Iterable[int] | None = None,
    ) -> None:
        if allowed_lateness_s < 0:
            raise ValueError("allowed_lateness_s must be >= 0")
        if idle_timeout_s is not None and idle_timeout_s < 0:
            raise ValueError("idle_timeout_s must be >= 0")
        self._lateness = timedelta(seconds=allowed_lateness_s)
        self._idle_timeout_s = idle_timeout_s
        self._now = now_source
        self._per_partition: dict[int, datetime] = {}
        self._last_seen_wall: dict[int, float] = {}
        self._last: datetime | None = None
        self._expected: set[int] = set(partition_ids) if partition_ids is not None else set()

    def observe(self, event_time: datetime, partition: int = 0) -> None:
        current = self._per_partition.get(partition)
        if current is None or event_time > current:
            self._per_partition[partition] = event_time
        self._last_seen_wall[partition] = self._now()

    @property
    def max_seen(self) -> datetime | None:
        return max(self._per_partition.values(), default=None)

    @property
    def partitions_seen(self) -> int:
        return len(self._per_partition)

    @property
    def value(self) -> datetime | None:
        """The watermark, held monotonic.

        Excluding an idle partition can raise the minimum; that partition
        coming back can lower it again. A watermark that moves backwards would
        reopen windows that were already emitted, so it is clamped to the
        highest value it has ever had. Events from the returning partition that
        fall behind it are late, which is the correct outcome.
        """
        if not self._per_partition:
            return None
        unseen = self._expected - set(self._per_partition)
        if unseen and self._last is None:
            # Every partition the consumer was assigned must report before the
            # watermark means anything. Without this, the first partition to be
            # read drags the watermark to the end of the session and every
            # other partition's normal events are marked late.
            return None
        if self._idle_timeout_s is None:
            candidate = min(self._per_partition.values()) - self._lateness
        else:
            now = self._now()
            active = [
                stamp
                for partition, stamp in self._per_partition.items()
                if now - self._last_seen_wall[partition] <= self._idle_timeout_s
            ]
            candidate = (min(active) if active else self.max_seen) - self._lateness
        if self._last is None or candidate > self._last:
            self._last = candidate
        return self._last

    def is_late(self, event_time: datetime) -> bool:
        current = self.value
        return current is not None and event_time < current


@dataclass
class AggregateRow:
    table: str
    columns: tuple[str, ...]
    values: tuple[Any, ...]
    window: Window
    driver_number: int


class WindowStore:
    """Holds one aggregate state per (aggregate, window, driver)."""

    def __init__(
        self,
        aggregate_factories: dict[str, Callable[[int, int, Window], Any]],
        window_size_s: int,
    ) -> None:
        self._factories = aggregate_factories
        self._window_size_s = window_size_s
        self._windows: dict[datetime, dict[str, dict[int, Any]]] = {}
        self._closed: set[datetime] = set()

    def open_window_count(self) -> int:
        return len(self._windows)

    def add(self, event: ValidatedEvent) -> list[Window]:
        window = window_for(event.event_time, self._window_size_s)
        if window.start in self._closed:
            raise RuntimeError(
                f"window {window.start.isoformat()} is closed; the processor must route late events "
                "before calling add()"
            )
        bucket = self._windows.setdefault(window.start, {})
        touched: list[Window] = []
        for name, factory in self._factories.items():
            per_driver = bucket.setdefault(name, {})
            state = per_driver.get(event.driver_number)
            if state is None:
                state = factory(event.driver_number, event.session_key, window)
                per_driver[event.driver_number] = state
            if state.add(event):
                touched.append(window)
        return touched

    def close_upto(self, watermark: datetime | None) -> list[AggregateRow]:
        if watermark is None:
            return []
        rows: list[AggregateRow] = []
        for start in sorted(self._windows):
            window_end = start + timedelta(seconds=self._window_size_s)
            if window_end > watermark:
                continue
            rows.extend(self._emit_window(start))
        return rows

    def flush_all(self) -> list[AggregateRow]:
        rows: list[AggregateRow] = []
        for start in sorted(self._windows):
            rows.extend(self._emit_window(start))
        return rows

    def _emit_window(self, start: datetime) -> list[AggregateRow]:
        bucket = self._windows.pop(start, {})
        self._closed.add(start)
        rows: list[AggregateRow] = []
        for name in sorted(bucket):
            for driver_number in sorted(bucket[name]):
                state = bucket[name][driver_number]
                emitted = state.emit()
                if emitted is not None:
                    rows.append(emitted)
        return rows
