"""In-process broker: the same contract as Kafka, used by the test suite.

It keeps per-key ordering through the same partition function the Kafka
adapter uses (crc32 of the key modulo partition count), so a test that passes
here exercises the routing the real broker performs. Messages are delivered
in produce order across partitions, which makes window and watermark tests
deterministic without pretending the real broker does the same.
"""

from __future__ import annotations

import json
import time
import zlib
from collections import defaultdict
from typing import Any, Iterator, Mapping

from .base import Message


def partition_for(key: str, partitions: int) -> int:
    return zlib.crc32(key.encode("utf-8")) % partitions


class InProcessProducer:
    def __init__(self, broker: "InProcessBroker") -> None:
        self._broker = broker
        self.sent = 0

    def send(self, topic: str, key: str, value: Mapping[str, Any]) -> None:
        self._broker._append(topic, key, value)
        self.sent += 1

    def flush(self, timeout_s: float = 0.0) -> int:
        return 0

    def close(self) -> None:
        return None


class InProcessConsumer:
    def __init__(self, broker: "InProcessBroker", topic: str) -> None:
        self._broker = broker
        self._topic = topic
        self._cursor = 0
        self._committed = 0

    @property
    def ready(self) -> bool:
        return True

    def poll(self, timeout_s: float = 0.0) -> Message | None:
        log = self._broker._log[self._topic]
        if self._cursor >= len(log):
            return None
        message = log[self._cursor]
        self._cursor += 1
        return message

    def drain(self) -> Iterator[Message]:
        while True:
            message = self.poll()
            if message is None:
                return
            yield message

    def commit(self) -> None:
        self._committed = self._cursor

    def rewind(self) -> None:
        """Simulate redelivery after a crash before the offset commit."""
        self._cursor = self._committed

    def close(self) -> None:
        return None


class InProcessBroker:
    def __init__(self, partitions: int = 6) -> None:
        self._partitions = partitions
        self._log: dict[str, list[Message]] = defaultdict(list)
        self._sequence: list[tuple[int, Message]] = []
        self._next_sequence = 0
        self._offsets: dict[tuple[str, int], int] = defaultdict(int)

    def _append(self, topic: str, key: str, value: Mapping[str, Any]) -> None:
        partition = partition_for(key, self._partitions)
        offset = self._offsets[(topic, partition)]
        self._offsets[(topic, partition)] = offset + 1
        message = Message(
            topic=topic,
            partition=partition,
            offset=offset,
            key=key,
            value=json.loads(json.dumps(value)),
            produced_at_ms=int(time.time() * 1000),
        )
        self._log[topic].append(message)
        self._sequence.append((self._next_sequence, message))
        self._next_sequence += 1

    def producer(self) -> InProcessProducer:
        return InProcessProducer(self)

    def consumer(self, topic: str, group: str | None = None) -> InProcessConsumer:
        return InProcessConsumer(self, topic)

    def messages(self, topic: str) -> list[Message]:
        return list(self._log.get(topic, []))

    def count(self, topic: str) -> int:
        return len(self._log.get(topic, []))

    def keys_in_order(self, topic: str, key: str) -> list[int]:
        return [m.offset for m in self._log.get(topic, []) if m.key == key]

    def replay(self, topic: str, producer: InProcessProducer | None = None) -> int:
        """Re-send every message on a topic, byte for byte. Used to prove idempotency."""
        target = producer or self.producer()
        original = list(self._log.get(topic, []))
        for message in original:
            target.send(topic, message.key, message.value)
        return len(original)
