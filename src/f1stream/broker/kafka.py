"""Kafka adapter. Thin: translate the port to confluent-kafka, nothing else.

Producer settings that matter:
  enable.idempotence=true  the broker deduplicates producer retries, so a
                           network retry does not duplicate an event at the
                           source of the pipeline.
  acks=all                 a send is only acknowledged once every in-sync
                           replica has it.
The sink is still idempotent on its own; this only removes one source of
duplicates before the sink has to absorb them.
"""

from __future__ import annotations

import json
from typing import Any, Mapping

from confluent_kafka import Consumer as KafkaConsumer
from confluent_kafka import KafkaError, KafkaException, Producer as KafkaProducer

from .base import Message


class KafkaProducerAdapter:
    def __init__(self, bootstrap_servers: str, produce_timeout_s: float) -> None:
        self._producer = KafkaProducer(
            {
                "bootstrap.servers": bootstrap_servers,
                "enable.idempotence": True,
                "acks": "all",
                "message.timeout.ms": int(produce_timeout_s * 1000),
                "linger.ms": 5,
            }
        )
        self._errors: list[str] = []

    def send(self, topic: str, key: str, value: Mapping[str, Any]) -> None:
        payload = json.dumps(value, default=str).encode("utf-8")

        def _delivered(error: Any, _message: Any) -> None:
            if error is not None:
                self._errors.append(str(error))

        self._producer.produce(topic, key=key.encode("utf-8"), value=payload, on_delivery=_delivered)
        self._producer.poll(0)
        if self._errors:
            raise KafkaException(KafkaError(KafkaError._FAIL, self._errors.pop(0)))

    def flush(self, timeout_s: float = 10.0) -> int:
        return self._producer.flush(timeout_s)

    def close(self) -> None:
        self._producer.flush(5.0)


class KafkaConsumerAdapter:
    def __init__(
        self,
        bootstrap_servers: str,
        group: str,
        topics: list[str],
        auto_offset_reset: str = "earliest",
    ) -> None:
        self._consumer = KafkaConsumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group,
                "auto.offset.reset": auto_offset_reset,
                "enable.auto.commit": False,
            }
        )
        self._consumer.subscribe(topics)

    @property
    def ready(self) -> bool:
        return len(self._consumer.assignment()) > 0

    def poll(self, timeout_s: float = 1.0) -> Message | None:
        record = self._consumer.poll(timeout_s)
        if record is None:
            return None
        if record.error():
            if record.error().code() == KafkaError._PARTITION_EOF:
                return None
            raise KafkaException(record.error())
        value = json.loads(record.value().decode("utf-8"))
        key = record.key().decode("utf-8") if record.key() else ""
        return Message(
            topic=record.topic(),
            partition=record.partition(),
            offset=record.offset(),
            key=key,
            value=value,
            produced_at_ms=record.timestamp()[1] if record.timestamp() else 0,
        )

    def commit(self) -> None:
        # Asynchronous commit: the processor commits after every message, and a
        # synchronous round trip per message would dominate the run. Delivery is
        # at-least-once; the sink's event_id guard absorbs the redelivery a
        # crash between write and commit would cause.
        self._consumer.commit(asynchronous=True)

    def close(self) -> None:
        self._consumer.close()


def ensure_topics(
    bootstrap_servers: str, topics: list[str], partitions: int, timeout_s: float = 20.0
) -> None:
    """Create topics if absent. Raises with the broker's own message on failure."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=timeout_s).topics)
    missing = [NewTopic(topic, num_partitions=partitions, replication_factor=1) for topic in topics if topic not in existing]
    if not missing:
        return
    futures = admin.create_topics(missing)
    for topic, future in futures.items():
        try:
            future.result(timeout=timeout_s)
        except Exception as exc:  # already-exists races are fine, anything else is not
            if "already exists" not in str(exc).lower():
                raise RuntimeError(f"could not create topic {topic}: {exc}") from exc
