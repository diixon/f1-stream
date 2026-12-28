from __future__ import annotations

from datetime import datetime, timezone

import pytest

from f1stream.processing.aggregates import SessionMemory, build_aggregate
from f1stream.processing.windows import Window
from f1stream.schema import LAP
from tests.conftest import lap_payload


def _events(count: int):
    return [
        LAP.validate(lap_payload(driver=index + 1, lap=1, duration=90.0 + index))
        for index in range(count)
    ]


def _pace_rows(window: Window, driver: int, laps: int):
    memory = SessionMemory()
    aggregate = build_aggregate("lap_pace", driver, 11436, window, memory)
    for lap in range(1, laps + 1):
        aggregate.add(
            LAP.validate(lap_payload(driver=driver, lap=lap, duration=95.0 + lap))
        )
    return [aggregate.emit()]


def test_redelivering_the_same_events_does_not_double_count(clean_sink):
    events = _events(5)
    first = clean_sink.write(events, [], [])
    second = clean_sink.write(events, [], [])

    assert first.inserted_events == 5
    assert second.inserted_events == 0
    assert second.duplicate_events == 5

    with clean_sink.connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM processed_events")
        assert cursor.fetchone()[0] == 5


def test_the_guard_is_a_primary_key_not_an_application_check(clean_sink):
    with clean_sink.connection.cursor() as cursor:
        cursor.execute(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conrelid = 'processed_events'::regclass AND contype = 'p'"
        )
        definition = cursor.fetchone()[0]
    assert "event_id" in definition


def test_aggregate_upsert_rewrites_absolute_values(clean_sink):
    window = Window(
        start=datetime(2026, 12, 6, 13, 5, tzinfo=timezone.utc),
        end=datetime(2026, 12, 6, 13, 10, tzinfo=timezone.utc),
    )
    clean_sink.write([], _pace_rows(window, driver=1, laps=2), [])
    clean_sink.write([], _pace_rows(window, driver=1, laps=2), [])

    with clean_sink.connection.cursor() as cursor:
        cursor.execute(
            "SELECT lap_count, clean_lap_count, avg_lap_duration_s FROM agg_lap_pace "
            "WHERE session_key = %s AND driver_number = %s",
            (11436, 1),
        )
        rows = cursor.fetchall()
    assert len(rows) == 1
    assert rows[0][0] == 2
    assert float(rows[0][2]) == pytest.approx(96.5, abs=0.001)


def test_dead_letters_are_idempotent_too(clean_sink):
    record = {
        "event_type": "lap",
        "schema_version": "1",
        "reason": "missing_required_field",
        "field": "lap_duration",
        "payload": {"driver_number": 9},
    }
    clean_sink.write([], [], [record])
    clean_sink.write([], [], [record])
    with clean_sink.connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM dead_letter")
        assert cursor.fetchone()[0] == 1


def test_no_select_star_in_any_statement():
    """Every SQL constant in the sink and the bench is checked, comments excluded."""
    from f1stream import bench
    from f1stream.sink import repositories

    statements = [
        value
        for module in (repositories, bench)
        for name, value in vars(module).items()
        if not name.startswith("__") and isinstance(value, str) and "SELECT" in value.upper()
    ]
    for statement in statements:
        assert "SELECT *" not in statement.upper()
    statements += [sql for sql, _ in bench.QUERIES.values()]
    for statement in statements:
        assert "SELECT *" not in statement.upper()
