"""The sink port. One write call per batch, one transaction per write."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Protocol, Sequence

from ..processing.windows import AggregateRow
from ..schema import ValidatedEvent


@dataclass(frozen=True)
class WriteResult:
    inserted_events: int
    duplicate_events: int
    aggregate_rows: int
    dead_letters: int


class EventSink(Protocol):
    def ensure_schema(self) -> None:
        ...

    def write(
        self,
        events: Sequence[ValidatedEvent],
        aggregates: Sequence[AggregateRow],
        dead_letters: Sequence[Mapping[str, Any]],
    ) -> WriteResult:
        ...

    def record_run(self, run: Mapping[str, Any]) -> None:
        ...

    def close(self) -> None:
        ...
