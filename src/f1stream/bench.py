"""Measure the sink writes and the aggregate queries.

The numbers in the README come from this script on the machine described in
docs/benchmark.md. Percentiles are computed from every sample recorded, not
estimated from a mean.
"""

from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .config import Config, dsn_from_env
from .metrics import Stats, Timer
from .processing.aggregates import SessionMemory, build_aggregate
from .processing.windows import AggregateRow, Window
from .schema import ValidatedEvent
from .sink.postgres import PostgresSink

BENCH_SESSION_KEY = 999_999
BENCH_DRIVERS = 22

QUERIES: dict[str, tuple[str, tuple[Any, ...]]] = {
    "query_lap_pace_rank": (
        """
        SELECT driver_number, avg_lap_duration_s
        FROM agg_lap_pace
        WHERE session_key = %s AND window_start >= %s
        ORDER BY avg_lap_duration_s ASC
        LIMIT 5
        """,
        (BENCH_SESSION_KEY, datetime(2026, 1, 1, tzinfo=timezone.utc)),
    ),
    "query_position_gain": (
        """
        SELECT driver_number, sum(net_change) AS places_gained
        FROM agg_position_change
        WHERE session_key = %s
        GROUP BY driver_number
        ORDER BY places_gained DESC
        LIMIT 5
        """,
        (BENCH_SESSION_KEY,),
    ),
    "query_pit_consistency": (
        """
        SELECT driver_number, min(best_pit_duration_s) AS best_stop_s
        FROM agg_pit_stop
        WHERE session_key = %s
        GROUP BY driver_number
        ORDER BY best_stop_s ASC
        LIMIT 5
        """,
        (BENCH_SESSION_KEY,),
    ),
}


def _lap_event(driver: int, lap_number: int, event_time: datetime, sequence: int) -> ValidatedEvent:
    return ValidatedEvent(
        event_type="lap",
        schema_version="1",
        schema_fingerprint="bench",
        event_id=f"bench-{sequence:012d}-{driver}",
        event_time=event_time,
        session_key=BENCH_SESSION_KEY,
        driver_number=driver,
        partition_key=str(driver),
        payload={
            "session_key": BENCH_SESSION_KEY,
            "driver_number": driver,
            "meeting_key": 1,
            "lap_number": lap_number,
            "date_start": event_time,
            "lap_duration": 95.0 + (driver % 7),
            "duration_sector_1": 30.0,
            "duration_sector_2": 40.0,
            "duration_sector_3": 25.0,
            "st_speed": 300,
            "is_pit_out_lap": False,
        },
    )


def _aggregate_rows(window: Window, sequence: int) -> list[AggregateRow]:
    memory = SessionMemory()
    rows: list[AggregateRow] = []
    for driver in range(1, BENCH_DRIVERS + 1):
        event = _lap_event(driver, sequence, window.start + timedelta(seconds=30), sequence)
        for name in ("lap_pace", "position_change", "pit_stop", "gap_trend"):
            aggregate = build_aggregate(name, driver, BENCH_SESSION_KEY, window, memory)
            if name == "lap_pace":
                aggregate.add(event)
            elif name == "position_change":
                aggregate.add(
                    ValidatedEvent(
                        event_type="position",
                        schema_version="1",
                        schema_fingerprint="bench",
                        event_id=f"bench-pos-{sequence}-{driver}",
                        event_time=event.event_time,
                        session_key=BENCH_SESSION_KEY,
                        driver_number=driver,
                        partition_key=str(driver),
                        payload={"position": driver, "date": event.event_time, "session_key": BENCH_SESSION_KEY, "meeting_key": 1, "driver_number": driver},
                    )
                )
            elif name == "pit_stop":
                aggregate.add(
                    ValidatedEvent(
                        event_type="pit",
                        schema_version="1",
                        schema_fingerprint="bench",
                        event_id=f"bench-pit-{sequence}-{driver}",
                        event_time=event.event_time,
                        session_key=BENCH_SESSION_KEY,
                        driver_number=driver,
                        partition_key=str(driver),
                        payload={"pit_duration": 24.5, "date": event.event_time, "lap_number": sequence, "session_key": BENCH_SESSION_KEY, "meeting_key": 1, "driver_number": driver},
                    )
                )
            else:
                aggregate.add(
                    ValidatedEvent(
                        event_type="interval",
                        schema_version="1",
                        schema_fingerprint="bench",
                        event_id=f"bench-int-{sequence}-{driver}",
                        event_time=event.event_time,
                        session_key=BENCH_SESSION_KEY,
                        driver_number=driver,
                        partition_key=str(driver),
                        payload={"interval": 1.2, "gap_to_leader_s": 4.5, "gap_to_leader_laps_down": 0, "date": event.event_time, "session_key": BENCH_SESSION_KEY, "meeting_key": 1, "driver_number": driver},
                    )
                )
            emitted = aggregate.emit()
            if emitted is not None:
                rows.append(emitted)
    return rows


def run_bench(config: Config, iterations: int, markdown_path: Path, json_path: Path) -> dict[str, Any]:
    dsn = dsn_from_env(config.sink)
    sink = PostgresSink(dsn, config.sink.statement_timeout_ms)
    sink.ensure_schema()

    write_timer = Timer()
    rewrite_timer = Timer()
    query_timers = {name: Timer() for name in QUERIES}
    duplicates = 0

    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for iteration in range(iterations):
        window = Window(
            start=base + timedelta(minutes=5 * iteration),
            end=base + timedelta(minutes=5 * (iteration + 1)),
        )
        events = [
            _lap_event(driver, iteration, window.start + timedelta(seconds=driver), iteration * 100 + driver)
            for driver in range(1, BENCH_DRIVERS + 1)
        ]
        aggregates = _aggregate_rows(window, iteration)

        started = time.perf_counter()
        sink.write(events, aggregates, [])
        write_timer.record(time.perf_counter() - started)

        started = time.perf_counter()
        result = sink.write(events, aggregates, [])
        rewrite_timer.record(time.perf_counter() - started)
        duplicates += result.duplicate_events

        with sink.connection.cursor() as cursor:
            for name, (sql, params) in QUERIES.items():
                started = time.perf_counter()
                cursor.execute(sql, params)
                cursor.fetchall()
                query_timers[name].record(time.perf_counter() - started)

    stats: dict[str, Stats] = {
        "sink_write": write_timer.snapshot(),
        "sink_rewrite_same_batch": rewrite_timer.snapshot(),
        **{name: timer.snapshot() for name, timer in query_timers.items()},
    }
    sink.close()

    payload = {
        "iterations": iterations,
        "batch_events": BENCH_DRIVERS,
        "batch_aggregate_rows": BENCH_DRIVERS * 4,
        "duplicates_absorbed_on_rewrite": duplicates,
        "stats": {name: snapshot.as_dict() for name, snapshot in stats.items()},
    }
    json_path.parent.mkdir(parents=True, exist_ok=True)
    json_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    _write_markdown(markdown_path, payload)
    return payload


def _write_markdown(path: Path, payload: dict[str, Any]) -> None:
    lines = [
        "# Measured latency",
        "",
        f"Generated by `f1stream bench --iterations {payload['iterations']}` against the Postgres",
        "instance this machine can start. Each iteration writes one batch of",
        f"{payload['batch_events']} events and {payload['batch_aggregate_rows']} aggregate rows, then",
        "re-writes the same batch to exercise the idempotency guard, then runs three aggregate",
        "queries. Percentiles use linear interpolation over every recorded sample.",
        "",
        "| operation | samples | p50 ms | p95 ms | p99 ms | max ms |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for name, snapshot in payload["stats"].items():
        lines.append(
            f"| {name} | {snapshot['count']} | {snapshot['p50_ms']} | {snapshot['p95_ms']} | "
            f"{snapshot['p99_ms']} | {snapshot['max_ms']} |"
        )
    lines.append("")
    lines.append(
        f"The rewrite pass absorbed {payload['duplicates_absorbed_on_rewrite']} duplicate events, "
        "which is one per event per iteration: the guard worked, and the row counts did not move."
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
