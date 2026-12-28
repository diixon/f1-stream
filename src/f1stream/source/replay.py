"""Replay a recorded session at a configurable speed.

Live sessions run on race weekends only; a portfolio pipeline has to be
demonstrable on a Tuesday in December. Recording the raw JSON once and
replaying it preserves the real event times and the real payload quirks
(the '+1 LAP' gap marker, null sector times), which is what the tests and
the measured numbers need.
"""

from __future__ import annotations

import gzip
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

from ..clock import Clock
from ..schema import FIXTURE_SOURCES


@dataclass(frozen=True)
class FixtureEvent:
    endpoint: str
    event_type: str
    payload: dict
    event_time: datetime


@dataclass(frozen=True)
class Manifest:
    session_key: int
    session_name: str
    circuit: str
    date_start: str
    recorded_at: str
    sources: dict[str, dict[str, object]]
    total_rows: int

    @classmethod
    def read(cls, path: Path) -> "Manifest":
        raw = json.loads(path.read_text(encoding="utf-8"))
        return cls(
            session_key=raw["session_key"],
            session_name=raw["session_name"],
            circuit=raw["circuit"],
            date_start=raw["date_start"],
            recorded_at=raw["recorded_at"],
            sources=raw["sources"],
            total_rows=raw["total_rows"],
        )


class ReplaySource:
    def __init__(self, manifest_path: Path, speed_factor: float, clock: Clock) -> None:
        self._manifest_path = Path(manifest_path)
        self._speed_factor = speed_factor
        self._clock = clock
        self.manifest = Manifest.read(self._manifest_path)

    def load(self) -> list[FixtureEvent]:
        events: list[FixtureEvent] = []
        base = self._manifest_path.parent
        for endpoint, meta in self.manifest.sources.items():
            event_type = FIXTURE_SOURCES.get(endpoint)
            if event_type is None:
                # drivers is reference data, not a stream: it is recorded for
                # joins and for reading the fixture, not replayed as events.
                continue
            file_path = base / str(meta["file"])
            opener = gzip.open if file_path.suffix == ".gz" else open
            with opener(file_path, "rt", encoding="utf-8") as handle:
                for line in handle:
                    if not line.strip():
                        continue
                    payload = json.loads(line)
                    stamp = payload.get("date") or payload.get("date_start")
                    events.append(
                        FixtureEvent(
                            endpoint=endpoint,
                            event_type=event_type,
                            payload=payload,
                            event_time=datetime.fromisoformat(stamp).astimezone(timezone.utc),
                        )
                    )
        events.sort(key=lambda event: (event.event_time, event.endpoint))
        return events

    def stream(self) -> Iterator[FixtureEvent]:
        """Yield events in event-time order, sleeping as if the session were live.

        Wall time between two events is compressed by speed_factor: at 400x a
        two-and-a-half hour session replays in about 22 seconds.
        """
        events = self.load()
        if not events:
            return
        origin_event_time = events[0].event_time
        origin_wall = self._clock.monotonic()
        for event in events:
            target = (event.event_time - origin_event_time).total_seconds() / self._speed_factor
            elapsed = self._clock.monotonic() - origin_wall
            if target > elapsed:
                self._clock.sleep(target - elapsed)
            yield event
