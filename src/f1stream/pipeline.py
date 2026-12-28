"""Wiring: source to broker to processor to sink, for replay and for live.

The producer runs on its own thread while the processor consumes, so the
replay exercises the same arrival pattern a live session produces. Publishing
everything first and then processing would be a batch job wearing a streaming
costume.
"""

from __future__ import annotations

import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .broker.base import Consumer, Producer
from .broker.inprocess import InProcessBroker
from .clock import RealClock
from .config import Config, dsn_from_env
from .metrics import MetricsRegistry
from .processing.processor import RunSummary, StreamProcessor
from .sink.postgres import PostgresSink
from .source.openf1 import OpenF1Client
from .source.replay import ReplaySource

LIVE_ENDPOINTS = ("laps", "position", "intervals", "pit")


class Pipeline:
    def __init__(self, config: Config, metrics: MetricsRegistry | None = None) -> None:
        self.config = config
        self.metrics = metrics or MetricsRegistry()

    def _broker(self) -> InProcessBroker | Any:
        if self.config.broker.backend == "inprocess":
            return InProcessBroker(partitions=self.config.broker.partitions)
        from .broker.kafka import KafkaConsumerAdapter, KafkaProducerAdapter, ensure_topics

        topics = [self.config.topic(name) for name in ("raw", "late", "dead_letter")]
        ensure_topics(
            self.config.broker.bootstrap_servers, topics, self.config.broker.partitions
        )
        return {
            "producer": lambda: KafkaProducerAdapter(
                self.config.broker.bootstrap_servers, self.config.broker.produce_timeout_s
            ),
            "consumer": lambda: KafkaConsumerAdapter(
                self.config.broker.bootstrap_servers,
                f"{self.config.broker.consumer_group}-{uuid.uuid4().hex[:8]}",
                [self.config.topic("raw")],
            ),
        }

    def run_replay(
        self, speed_factor: float | None = None, lateness_s: int | None = None
    ) -> RunSummary:
        config = self.config
        if lateness_s is not None:
            from dataclasses import replace

            config = replace(
                config, stream=replace(config.stream, allowed_lateness_s=lateness_s)
            )
            self.config = config
        speed = speed_factor or config.replay.speed_factor
        clock = RealClock()
        source = ReplaySource(config.replay.manifest, speed, clock)
        sink = PostgresSink(dsn_from_env(config.sink), config.sink.statement_timeout_ms, self.metrics)
        sink.ensure_schema()
        broker = self._broker()
        if isinstance(broker, InProcessBroker):
            producer = broker.producer()
            consumer = broker.consumer(config.topic("raw"))
        else:
            producer = broker["producer"]()
            consumer = broker["consumer"]()

        done = threading.Event()
        published = {"count": 0, "error": None}

        def publish() -> None:
            try:
                for event in source.stream():
                    payload = event.payload
                    key = str(payload.get("driver_number", "unknown"))
                    producer.send(
                        config.topic("raw"),
                        key,
                        {"event_type": event.event_type, "payload": payload},
                    )
                    published["count"] += 1
                remaining = producer.flush(config.broker.produce_timeout_s)
                if remaining:
                    raise RuntimeError(
                        f"{remaining} messages were still queued after a "
                        f"{config.broker.produce_timeout_s}s flush; the broker did not accept them"
                    )
            except Exception as exc:  # surfaced after the join
                published["error"] = exc
            finally:
                done.set()

        thread = threading.Thread(target=publish, name="producer", daemon=True)
        thread.start()
        processor = StreamProcessor(config, consumer, producer, sink, self.metrics)
        summary = processor.run(stop_when=done.is_set)
        thread.join()
        if published["error"] is not None:
            raise RuntimeError(f"producer failed: {published['error']}") from published["error"]

        summary.session_key = source.manifest.session_key
        self._record_run(summary, sink, mode="replay", session_key=source.manifest.session_key)
        producer.close()
        consumer.close()
        sink.close()
        return summary

    def run_live(self, minutes: float) -> RunSummary:
        config = self.config
        clock = RealClock()
        client = OpenF1Client(config.source, clock, self.metrics)
        session = client.latest_session()
        session_key = int(session["session_key"])
        deadline = time.monotonic() + minutes * 60
        cursors: dict[str, datetime | None] = {endpoint: None for endpoint in LIVE_ENDPOINTS}

        sink = PostgresSink(dsn_from_env(config.sink), config.sink.statement_timeout_ms, self.metrics)
        sink.ensure_schema()
        broker = self._broker()
        if isinstance(broker, InProcessBroker):
            producer = broker.producer()
            consumer = broker.consumer(config.topic("raw"))
        else:
            producer = broker["producer"]()
            consumer = broker["consumer"]()

        done = threading.Event()

        def publish() -> None:
            try:
                while time.monotonic() < deadline:
                    produced = 0
                    for endpoint in LIVE_ENDPOINTS:
                        params: dict[str, Any] = {"session_key": session_key}
                        if cursors[endpoint] is not None:
                            params["date>"] = cursors[endpoint].isoformat()
                        rows = client.fetch(endpoint, params)
                        for row in rows:
                            stamp = row.get("date") or row.get("date_start")
                            producer.send(
                                config.topic("raw"),
                                str(row.get("driver_number", "unknown")),
                                {"event_type": _event_type(endpoint), "payload": row},
                            )
                            produced += 1
                            if stamp:
                                parsed = datetime.fromisoformat(stamp).astimezone(timezone.utc)
                                if cursors[endpoint] is None or parsed > cursors[endpoint]:
                                    cursors[endpoint] = parsed
                    remaining = producer.flush(config.broker.produce_timeout_s)
                    if remaining:
                        raise RuntimeError(
                            f"{remaining} messages were still queued after a flush; "
                            "the broker did not accept them"
                        )
                    if produced == 0:
                        clock.sleep(config.source.poll_interval_s)
            finally:
                done.set()

        thread = threading.Thread(target=publish, name="producer", daemon=True)
        thread.start()
        processor = StreamProcessor(config, consumer, producer, sink, self.metrics)
        summary = processor.run(stop_when=done.is_set, poll_timeout_s=1.0)
        thread.join()
        summary.session_key = session_key
        self._record_run(summary, sink, mode="live", session_key=session_key)
        producer.close()
        consumer.close()
        sink.close()
        return summary

    def _record_run(
        self, summary: RunSummary, sink: PostgresSink, mode: str, session_key: int | None
    ) -> None:
        stats = self.metrics.timer("sink.write_batch").snapshot()
        sink.record_run(
            {
                "run_id": f"{mode}-{uuid.uuid4().hex[:12]}",
                "mode": mode,
                "session_key": session_key,
                "started_at": datetime.now(timezone.utc),
                "finished_at": datetime.now(timezone.utc),
                "events_in": summary.events_in,
                "events_valid": summary.events_valid,
                "events_processed": summary.events_processed,
                "events_late": summary.events_late,
                "events_dead_lettered": summary.events_dead_lettered,
                "windows_closed": summary.windows_closed,
                "aggregate_rows": summary.aggregate_rows,
                "duplicates_absorbed": summary.duplicates_absorbed,
                "sink_p50_ms": stats.p50_ms,
                "sink_p95_ms": stats.p95_ms,
                "sink_p99_ms": stats.p99_ms,
            }
        )
        self.metrics.write(Path(self.config.metrics.output_path))


def _event_type(endpoint: str) -> str:
    return {"laps": "lap", "position": "position", "intervals": "interval", "pit": "pit"}[endpoint]
