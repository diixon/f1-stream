"""The stream processor: validate, watermark, window, flush.

Order of checks for every message, and why it is that order:
  1. schema validation   a malformed event must never reach a window
  2. watermark update    the watermark only moves forward on events that
                         passed validation, so one broken producer cannot
                         drag it and flush windows early
  3. lateness test       against the watermark *after* this event, which
                         makes an event exactly at the watermark on time
  4. window fold         only for events that survive 1 to 3
"""

from __future__ import annotations

import time
from dataclasses import asdict, dataclass
from typing import Any, Callable, Mapping, Sequence

from ..broker.base import Consumer, Message, Producer
from ..config import Config
from ..metrics import MetricsRegistry
from ..schema import SchemaError, ValidatedEvent, schema_for
from ..sink.base import EventSink
from .aggregates import SessionMemory, build_aggregate
from .windows import AggregateRow, WatermarkTracker, WindowStore, window_for


@dataclass
class RunSummary:
    events_in: int = 0
    events_valid: int = 0
    events_processed: int = 0
    events_late: int = 0
    events_dead_lettered: int = 0
    windows_closed: int = 0
    aggregate_rows: int = 0
    duplicates_absorbed: int = 0
    sink_batches: int = 0
    duration_s: float = 0.0
    session_key: int | None = None

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)

    @property
    def reconciles(self) -> bool:
        return (
            self.events_in == self.events_valid + self.events_dead_lettered
            and self.events_valid == self.events_processed + self.events_late
        )

    def reconciliation_detail(self) -> str:
        return (
            f"in {self.events_in} = valid {self.events_valid} + dead_lettered "
            f"{self.events_dead_lettered}; valid {self.events_valid} = processed "
            f"{self.events_processed} + late {self.events_late}"
        )


class StreamProcessor:
    def __init__(
        self,
        config: Config,
        consumer: Consumer,
        producer: Producer,
        sink: EventSink,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self._config = config
        self._consumer = consumer
        self._producer = producer
        self._sink = sink
        self._metrics = metrics or MetricsRegistry()
        self._watermark = WatermarkTracker(
            config.stream.allowed_lateness_s,
            config.stream.partition_idle_timeout_s,
            partition_ids=range(config.broker.partitions),
        )
        memory = SessionMemory()
        factories = {
            name: (lambda driver, session, window, _name=name: build_aggregate(
                _name, driver, session, window, memory
            ))
            for name in config.aggregates
        }
        self._store = WindowStore(factories, config.stream.window_size_s)
        self.summary = RunSummary()
        self._pending_events: list[ValidatedEvent] = []
        self._pending_rows: list[AggregateRow] = []
        self._pending_dead: list[Mapping[str, Any]] = []
        self._closed_window_starts: set = set()

    def run(
        self,
        stop_when: Callable[[], bool] | None = None,
        poll_timeout_s: float = 0.5,
        drain_empty_polls: int = 3,
        stop_deadline_s: float = 30.0,
    ) -> RunSummary:
        """Consume until the input ends.

        A producer that finishes does not mean the consumer has seen the last
        message: a broker needs a moment to hand over the tail, and a consumer
        group needs to be assigned before its first poll returns anything.
        After the stop signal, the loop keeps polling until it has seen
        `drain_empty_polls` empty polls in a row, so a real broker is drained
        instead of cut off. The deadline stops a stuck broker from hanging the
        run forever.
        """
        started = time.perf_counter()
        empty_polls = 0
        stop_seen_at: float | None = None
        while True:
            message = self._consumer.poll(poll_timeout_s)
            if message is None:
                if stop_when is None:
                    break
                if stop_when():
                    if not self._consumer.ready:
                        # A group that has not been assigned yet returns empty
                        # polls. Counting those would end the run before the
                        # broker handed over anything.
                        continue
                    if stop_seen_at is None:
                        stop_seen_at = time.monotonic()
                    empty_polls += 1
                    if empty_polls >= drain_empty_polls:
                        break
                    if time.monotonic() - stop_seen_at > stop_deadline_s:
                        break
                continue
            empty_polls = 0
            stop_seen_at = None
            self._handle(message)
            self._consumer.commit()
        self._flush()
        self._flush_windows(self._store.flush_all())
        self._flush()
        self.summary.duration_s = round(time.perf_counter() - started, 3)
        return self.summary

    def _handle(self, message: Message) -> None:
        self.summary.events_in += 1
        self._metrics.increment("stream.events_in")
        value = message.value if isinstance(message.value, Mapping) else {}
        event_type = str(value.get("event_type", ""))
        payload = value.get("payload", {})
        try:
            schema = schema_for(event_type)
        except KeyError:
            self._dead_letter(event_type, "unknown_event_type", None, payload, None)
            return
        try:
            event = schema.validate(payload)
        except SchemaError as exc:
            self._dead_letter(event_type, exc.reason, exc.field_name, payload, exc.schema_version if hasattr(exc, "schema_version") else schema.version)
            return

        self.summary.events_valid += 1
        self._metrics.increment("stream.events_valid")
        self._watermark.observe(event.event_time, message.partition)

        if self._watermark.is_late(event.event_time):
            self._late(event)
            return

        self.summary.events_processed += 1
        self._metrics.increment("stream.events_processed")
        self._store.add(event)
        self._pending_events.append(event)
        self._flush_windows(self._store.close_upto(self._watermark.value))

        if len(self._pending_events) >= self._config.sink.batch_size:
            self._flush()

    def _late(self, event: ValidatedEvent) -> None:
        window = window_for(event.event_time, self._config.stream.window_size_s)
        record = {
            "event_type": event.event_type,
            "event_id": event.event_id,
            "driver_number": event.driver_number,
            "event_time": event.event_time.isoformat(),
            "window_start": window.start.isoformat(),
            "window_end": window.end.isoformat(),
            "watermark": self._watermark.value.isoformat() if self._watermark.value else None,
            "partition": self._watermark.partitions_seen,
            "reason": "event_time_before_watermark",
        }
        self._producer.send(self._config.topic("late"), event.partition_key, record)
        self.summary.events_late += 1
        self._metrics.increment("stream.events_late")

    def _dead_letter(
        self,
        event_type: str,
        reason: str,
        field_name: str | None,
        payload: Any,
        schema_version: str | None,
    ) -> None:
        record = {
            "event_type": event_type or "unknown",
            "schema_version": schema_version,
            "reason": reason,
            "field": field_name,
            "payload": payload if isinstance(payload, Mapping) else {"raw": str(payload)},
            "received_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        self._producer.send(self._config.topic("dead_letter"), event_type or "unknown", record)
        self._pending_dead.append(record)
        self.summary.events_dead_lettered += 1
        self._metrics.increment("stream.events_dead_lettered")
        if field_name:
            self._metrics.increment(f"stream.dead_letter.{event_type}.{field_name}")

    def _flush_windows(self, rows: Sequence[AggregateRow]) -> None:
        if not rows:
            return
        for row in rows:
            if row.window.start not in self._closed_window_starts:
                self._closed_window_starts.add(row.window.start)
                self.summary.windows_closed += 1
        self.summary.aggregate_rows += len(rows)
        self._pending_rows.extend(rows)

    def _flush(self) -> None:
        if not (self._pending_events or self._pending_rows or self._pending_dead):
            return
        result = self._sink.write(self._pending_events, self._pending_rows, self._pending_dead)
        self.summary.duplicates_absorbed += result.duplicate_events
        self.summary.sink_batches += 1
        self._metrics.increment("stream.sink_batches")
        self._pending_events.clear()
        self._pending_rows.clear()
        self._pending_dead.clear()
