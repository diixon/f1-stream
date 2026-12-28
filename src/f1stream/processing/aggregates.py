"""Windowed aggregates that mean something for a race.

Four aggregates, one input event type each, one table each:

  lap_pace         clean-lap average and best per driver per window, plus the
                   mean of the last three clean laps. Pit-out laps are excluded
                   because an out-lap carries a cold tyre and a pit lane
                   speed limit, and averaging it in overstates race pace.
  position_change  where the driver started and ended the window, the net
                   change and how many times the position changed.
  pit_stop         stop count, average and best stationary time, and the gap
                   since that driver's previous stop.
  gap_trend        mean and worst gap to the car ahead, mean gap to the leader,
                   and how many samples were a lapped marker.

No counts-of-events rows: every number here is one a race engineer would
recognise.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from ..schema import ValidatedEvent
from .windows import AggregateRow, Window


def _round(value: float | None, digits: int = 3) -> float | None:
    return None if value is None else round(float(value), digits)


@dataclass
class SessionMemory:
    """State that outlives a window: the last pit time per driver."""

    last_pit_time: dict[int, datetime] = field(default_factory=dict)


class BaseAggregate:
    name: str = ""
    table: str = ""
    columns: tuple[str, ...] = ()
    event_type: str = ""

    def __init__(self, driver_number: int, session_key: int, window: Window, memory: SessionMemory) -> None:
        self.driver_number = driver_number
        self.session_key = session_key
        self.window = window
        self.memory = memory

    def add(self, event: ValidatedEvent) -> bool:
        if event.event_type != self.event_type:
            return False
        self._consume(event)
        return True

    def _consume(self, event: ValidatedEvent) -> None:  # pragma: no cover - abstract
        raise NotImplementedError

    def emit(self) -> AggregateRow | None:
        values = self._values()
        if values is None:
            return None
        return AggregateRow(
            table=self.table,
            columns=self.columns,
            values=tuple(values[name] for name in self.columns),
            window=self.window,
            driver_number=self.driver_number,
        )

    def _base_values(self) -> dict[str, Any]:
        return {
            "session_key": self.session_key,
            "window_start": self.window.start,
            "window_end": self.window.end,
            "driver_number": self.driver_number,
        }

    def _values(self) -> dict[str, Any] | None:  # pragma: no cover - abstract
        raise NotImplementedError


class LapPaceAggregate(BaseAggregate):
    name = "lap_pace"
    table = "agg_lap_pace"
    event_type = "lap"
    columns = (
        "session_key",
        "window_start",
        "window_end",
        "driver_number",
        "lap_count",
        "clean_lap_count",
        "pit_out_laps",
        "avg_lap_duration_s",
        "best_lap_duration_s",
        "rolling3_lap_duration_s",
    )

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._laps: list[tuple[int, float]] = []
        self._pit_out_laps = 0

    def _consume(self, event: ValidatedEvent) -> None:
        duration = float(event.payload["lap_duration"])
        if event.payload["is_pit_out_lap"]:
            self._pit_out_laps += 1
            return
        self._laps.append((int(event.payload["lap_number"]), duration))

    def _values(self) -> dict[str, Any] | None:
        if not self._laps:
            return None
        ordered = [duration for _, duration in sorted(self._laps)]
        last_three = [duration for _, duration in sorted(self._laps)[-3:]]
        values = self._base_values()
        values.update(
            {
                "lap_count": len(self._laps) + self._pit_out_laps,
                "clean_lap_count": len(self._laps),
                "pit_out_laps": self._pit_out_laps,
                "avg_lap_duration_s": _round(sum(ordered) / len(ordered)),
                "best_lap_duration_s": _round(min(ordered)),
                "rolling3_lap_duration_s": _round(sum(last_three) / len(last_three)),
            }
        )
        return values


class PositionChangeAggregate(BaseAggregate):
    name = "position_change"
    table = "agg_position_change"
    event_type = "position"
    columns = (
        "session_key",
        "window_start",
        "window_end",
        "driver_number",
        "samples",
        "start_position",
        "end_position",
        "net_change",
        "position_changes",
    )

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._positions: list[int] = []

    def _consume(self, event: ValidatedEvent) -> None:
        self._positions.append(int(event.payload["position"]))

    def _values(self) -> dict[str, Any] | None:
        if not self._positions:
            return None
        changes = sum(
            1 for previous, current in zip(self._positions, self._positions[1:]) if previous != current
        )
        values = self._base_values()
        values.update(
            {
                "samples": len(self._positions),
                "start_position": self._positions[0],
                "end_position": self._positions[-1],
                "net_change": self._positions[0] - self._positions[-1],
                "position_changes": changes,
            }
        )
        return values


class PitStopAggregate(BaseAggregate):
    name = "pit_stop"
    table = "agg_pit_stop"
    event_type = "pit"
    columns = (
        "session_key",
        "window_start",
        "window_end",
        "driver_number",
        "stops",
        "avg_pit_duration_s",
        "best_pit_duration_s",
        "gap_since_prev_stop_s",
    )

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._durations: list[float] = []
        self._first_gap: float | None = None

    def _consume(self, event: ValidatedEvent) -> None:
        stamp = event.event_time
        previous = self.memory.last_pit_time.get(self.driver_number)
        if previous is not None and self._first_gap is None:
            self._first_gap = (stamp - previous).total_seconds()
        self.memory.last_pit_time[self.driver_number] = stamp
        self._durations.append(float(event.payload["pit_duration"]))

    def _values(self) -> dict[str, Any] | None:
        if not self._durations:
            return None
        values = self._base_values()
        values.update(
            {
                "stops": len(self._durations),
                "avg_pit_duration_s": _round(sum(self._durations) / len(self._durations)),
                "best_pit_duration_s": _round(min(self._durations)),
                "gap_since_prev_stop_s": _round(self._first_gap, 1),
            }
        )
        return values


class GapTrendAggregate(BaseAggregate):
    name = "gap_trend"
    table = "agg_gap_trend"
    event_type = "interval"
    columns = (
        "session_key",
        "window_start",
        "window_end",
        "driver_number",
        "samples",
        "avg_interval_s",
        "max_interval_s",
        "avg_gap_to_leader_s",
        "lapped_samples",
    )

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._intervals: list[float] = []
        self._leader_gaps: list[float] = []
        self._lapped = 0

    def _consume(self, event: ValidatedEvent) -> None:
        interval = event.payload.get("interval")
        if interval is not None:
            self._intervals.append(float(interval))
        if event.payload.get("gap_to_leader_laps_down"):
            self._lapped += 1
        leader_gap = event.payload.get("gap_to_leader_s")
        if leader_gap is not None:
            self._leader_gaps.append(float(leader_gap))

    def _values(self) -> dict[str, Any] | None:
        if not self._intervals and not self._leader_gaps and not self._lapped:
            return None
        values = self._base_values()
        values.update(
            {
                "samples": len(self._intervals) + len(self._leader_gaps) + self._lapped,
                "avg_interval_s": _round(sum(self._intervals) / len(self._intervals))
                if self._intervals
                else None,
                "max_interval_s": _round(max(self._intervals)) if self._intervals else None,
                "avg_gap_to_leader_s": _round(sum(self._leader_gaps) / len(self._leader_gaps))
                if self._leader_gaps
                else None,
                "lapped_samples": self._lapped,
            }
        )
        return values


AGGREGATES: dict[str, type[BaseAggregate]] = {
    cls.name: cls
    for cls in (LapPaceAggregate, PositionChangeAggregate, PitStopAggregate, GapTrendAggregate)
}


def build_aggregate(
    name: str, driver_number: int, session_key: int, window: Window, memory: SessionMemory
) -> BaseAggregate:
    try:
        factory = AGGREGATES[name]
    except KeyError as exc:
        raise KeyError(
            f"aggregate {name!r} is not implemented; implemented: {sorted(AGGREGATES)}"
        ) from exc
    return factory(driver_number, session_key, window, memory)
