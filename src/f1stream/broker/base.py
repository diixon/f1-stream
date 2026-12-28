"""Ports for the broker. One adapter per implementation, chosen by config."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Protocol


@dataclass(frozen=True)
class Message:
    topic: str
    partition: int
    offset: int
    key: str
    value: Mapping[str, Any]
    produced_at_ms: int


class Producer(Protocol):
    def send(self, topic: str, key: str, value: Mapping[str, Any]) -> None:
        ...

    def flush(self, timeout_s: float) -> int:
        ...

    def close(self) -> None:
        ...


class Consumer(Protocol):
    @property
    def ready(self) -> bool:
        """True once the consumer holds an assignment and can be trusted to see messages."""
        ...

    def poll(self, timeout_s: float) -> Message | None:
        ...

    def commit(self) -> None:
        ...

    def close(self) -> None:
        ...
