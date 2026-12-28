"""Integration tests against a real Kafka broker.

Skipped unless KAFKA_BOOTSTRAP and F1STREAM_PG_DSN are set and a broker is
running. They are here because the unit tests cannot catch a broker-level
mistake: the per-partition watermark bug in ADR 0009 only appeared against a
real broker, and it cost 84 percent of the stream.
"""

from __future__ import annotations

import os
import time
import uuid
from dataclasses import replace

import pytest

from f1stream.broker.kafka import (
    KafkaConsumerAdapter,
    KafkaProducerAdapter,
    ensure_topics,
)
from f1stream.clock import FakeClock
from f1stream.processing.processor import StreamProcessor
from f1stream.sink.postgres import PostgresSink
from f1stream.source.replay import ReplaySource

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def bootstrap() -> str:
    value = os.environ.get("KAFKA_BOOTSTRAP")
    if not value:
        pytest.skip("set KAFKA_BOOTSTRAP=localhost:9092 and start a broker to run this file")
    return value


def _consume(consumer: KafkaConsumerAdapter, expected: int, deadline_s: float = 30.0):
    messages = []
    deadline = time.time() + deadline_s
    while len(messages) < expected and time.time() < deadline:
        message = consumer.poll(1.0)
        if message is not None:
            messages.append(message)
    return messages


def test_per_key_order_survives_a_real_broker(bootstrap):
    topic = f"it.order.{uuid.uuid4().hex[:8]}"
    ensure_topics(bootstrap, [topic], partitions=3)
    producer = KafkaProducerAdapter(bootstrap, produce_timeout_s=10.0)
    for lap in range(1, 51):
        producer.send(topic, "16", {"lap": lap})
    assert producer.flush(15.0) == 0

    consumer = KafkaConsumerAdapter(bootstrap, f"it-{uuid.uuid4().hex[:8]}", [topic])
    messages = _consume(consumer, 50)
    consumer.close()
    producer.close()

    assert [message.value["lap"] for message in messages] == list(range(1, 51))


def test_end_to_end_over_kafka_is_idempotent(bootstrap, postgres_dsn, tuned_config, repo_root):
    suffix = uuid.uuid4().hex[:8]
    topics = {
        "raw": f"it.raw.{suffix}",
        "late": f"it.late.{suffix}",
        "dead_letter": f"it.dlq.{suffix}",
    }
    ensure_topics(bootstrap, list(topics.values()), partitions=3)
    config = replace(
        tuned_config,
        broker=replace(
            tuned_config.broker,
            backend="kafka",
            bootstrap_servers=bootstrap,
            partitions=3,
            topics=topics,
        ),
    )
    source = ReplaySource(
        repo_root / "data" / "fixtures" / "session_11436" / "manifest.json", 1e9, FakeClock()
    )
    events = source.load()[:200]

    sink = PostgresSink(postgres_dsn, config.sink.statement_timeout_ms)
    sink.ensure_schema()
    with sink.connection.cursor() as cursor:
        cursor.execute("TRUNCATE processed_events, agg_lap_pace, agg_position_change, "
                       "agg_pit_stop, agg_gap_trend, dead_letter, pipeline_runs")

    def run_once():
        producer = KafkaProducerAdapter(bootstrap, produce_timeout_s=10.0)
        for event in events:
            producer.send(
                config.topic("raw"),
                str(event.payload["driver_number"]),
                {"event_type": event.event_type, "payload": event.payload},
            )
        assert producer.flush(20.0) == 0
        consumer = KafkaConsumerAdapter(bootstrap, f"it-{uuid.uuid4().hex[:8]}", [config.topic("raw")])
        summary = StreamProcessor(config, consumer, producer, sink).run(
            stop_when=lambda: True, poll_timeout_s=0.5, drain_empty_polls=6, stop_deadline_s=20.0
        )
        consumer.close()
        producer.close()
        return summary

    first = run_once()
    assert first.events_in == 200
    assert first.reconciles, first.reconciliation_detail()
    with sink.connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM processed_events")
        rows_after_first = cursor.fetchone()[0]

    second = run_once()
    with sink.connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM processed_events")
        rows_after_second = cursor.fetchone()[0]

    assert rows_after_second == rows_after_first
    assert second.duplicates_absorbed == second.events_processed
    sink.close()
