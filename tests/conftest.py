from __future__ import annotations

import os
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import pytest

from f1stream.config import Config, load_config
from f1stream.processing.windows import AggregateRow
from f1stream.schema import ValidatedEvent
from f1stream.sink.base import WriteResult

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture(scope="session")
def config() -> Config:
    return load_config(REPO_ROOT / "config" / "config.yaml")


@pytest.fixture(scope="session")
def postgres_dsn(tmp_path_factory: pytest.TempPathFactory) -> str:
    pgserver = pytest.importorskip("pgserver")
    data_dir = tmp_path_factory.mktemp("pgdata")
    server = pgserver.get_server(str(data_dir), cleanup_mode=None)
    dsn = server.get_uri()
    os.environ["F1STREAM_PG_DSN"] = dsn
    yield dsn
    server.cleanup()


@pytest.fixture()
def clean_sink(postgres_dsn: str, config: Config):
    from f1stream.sink.postgres import PostgresSink

    sink = PostgresSink(postgres_dsn, config.sink.statement_timeout_ms)
    sink.ensure_schema()
    with sink.connection.cursor() as cursor:
        cursor.execute(
            "TRUNCATE processed_events, agg_lap_pace, agg_position_change, agg_pit_stop, "
            "agg_gap_trend, dead_letter, pipeline_runs"
        )
    sink.connection.commit()
    yield sink
    sink.close()


class FakeSink:
    """Records what the processor hands over, without a database."""

    def __init__(self) -> None:
        self.events: list[ValidatedEvent] = []
        self.aggregates: list[AggregateRow] = []
        self.dead_letters: list[Mapping[str, Any]] = []
        self.runs: list[Mapping[str, Any]] = []

    def ensure_schema(self) -> None:
        return None

    def write(
        self,
        events: Sequence[ValidatedEvent],
        aggregates: Sequence[AggregateRow],
        dead_letters: Sequence[Mapping[str, Any]] = (),
    ) -> WriteResult:
        self.events.extend(events)
        self.aggregates.extend(aggregates)
        self.dead_letters.extend(dead_letters)
        return WriteResult(
            inserted_events=len(events),
            duplicate_events=0,
            aggregate_rows=len(aggregates),
            dead_letters=len(dead_letters),
        )

    def record_run(self, run: Mapping[str, Any]) -> None:
        self.runs.append(run)

    def close(self) -> None:
        return None


@pytest.fixture()
def fake_sink() -> FakeSink:
    return FakeSink()


def lap_payload(
    driver: int = 1,
    lap: int = 1,
    when: str = "2026-12-06T13:05:00+00:00",
    duration: float = 95.0,
    pit_out: bool = False,
    session: int = 11436,
) -> dict[str, Any]:
    return {
        "session_key": session,
        "driver_number": driver,
        "meeting_key": 1,
        "lap_number": lap,
        "date_start": when,
        "lap_duration": duration,
        "duration_sector_1": 30.0,
        "duration_sector_2": 40.0,
        "duration_sector_3": 25.0,
        "st_speed": 300,
        "is_pit_out_lap": pit_out,
    }


def position_payload(driver: int = 1, when: str = "2026-12-06T13:05:00+00:00", position: int = 5) -> dict[str, Any]:
    return {
        "session_key": 11436,
        "driver_number": driver,
        "meeting_key": 1,
        "date": when,
        "position": position,
    }


def envelope(event_type: str, payload: dict[str, Any]) -> dict[str, Any]:
    return {"event_type": event_type, "payload": payload}


@pytest.fixture()
def tuned_config(config: Config) -> Config:
    """Small windows and a short lateness so the tests can move the watermark fast."""
    return replace(
        config,
        stream=replace(config.stream, window_size_s=300, allowed_lateness_s=60),
        broker=replace(config.broker, backend="inprocess", partitions=1),
        sink=replace(config.sink, batch_size=1000),
    )
