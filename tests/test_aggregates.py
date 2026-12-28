from __future__ import annotations

from datetime import datetime, timezone

from f1stream.processing.aggregates import SessionMemory, build_aggregate
from f1stream.processing.windows import Window
from f1stream.schema import INTERVAL, LAP, PIT, POSITION
from tests.conftest import lap_payload

WINDOW = Window(
    start=datetime(2026, 12, 6, 13, 5, tzinfo=timezone.utc),
    end=datetime(2026, 12, 6, 13, 10, tzinfo=timezone.utc),
)


def _row(aggregate):
    row = aggregate.emit()
    return dict(zip(row.columns, row.values))


def test_lap_pace_excludes_pit_out_laps_and_reports_rolling_three():
    aggregate = build_aggregate("lap_pace", 1, 11436, WINDOW, SessionMemory())
    aggregate.add(LAP.validate(lap_payload(driver=1, lap=1, duration=100.0, pit_out=True)))
    for lap, duration in ((2, 96.0), (3, 94.0), (4, 92.0)):
        aggregate.add(LAP.validate(lap_payload(driver=1, lap=lap, duration=duration)))
    row = _row(aggregate)
    assert row["lap_count"] == 4
    assert row["clean_lap_count"] == 3
    assert row["pit_out_laps"] == 1
    assert row["avg_lap_duration_s"] == 94.0
    assert row["best_lap_duration_s"] == 92.0
    assert row["rolling3_lap_duration_s"] == 94.0


def test_position_change_counts_transitions_and_net_gain():
    aggregate = build_aggregate("position_change", 7, 11436, WINDOW, SessionMemory())
    for position in (8, 7, 7, 6):
        aggregate.add(
            POSITION.validate(
                {
                    "session_key": 11436,
                    "driver_number": 7,
                    "meeting_key": 1,
                    "date": "2026-12-06T13:06:00+00:00",
                    "position": position,
                }
            )
        )
    row = _row(aggregate)
    assert row["start_position"] == 8
    assert row["end_position"] == 6
    assert row["net_change"] == 2
    assert row["position_changes"] == 2


def test_pit_stop_gap_uses_the_previous_stop_for_that_driver():
    memory = SessionMemory()
    first = build_aggregate("pit_stop", 3, 11436, WINDOW, memory)
    first.add(
        PIT.validate(
            {
                "session_key": 11436,
                "driver_number": 3,
                "meeting_key": 1,
                "date": "2026-12-06T13:02:00+00:00",
                "lap_number": 12,
                "pit_duration": 24.0,
                "lane_duration": 20.0,
                "stop_duration": 4.0,
            }
        )
    )
    row = _row(first)
    assert row["gap_since_prev_stop_s"] is None

    second = build_aggregate("pit_stop", 3, 11436, WINDOW, memory)
    second.add(
        PIT.validate(
            {
                "session_key": 11436,
                "driver_number": 3,
                "meeting_key": 1,
                "date": "2026-12-06T13:06:00+00:00",
                "lap_number": 28,
                "pit_duration": 23.5,
                "lane_duration": 19.5,
                "stop_duration": 4.0,
            }
        )
    )
    assert _row(second)["gap_since_prev_stop_s"] == 240.0


def test_gap_trend_separates_lapped_samples_from_seconds():
    aggregate = build_aggregate("gap_trend", 5, 11436, WINDOW, SessionMemory())
    aggregate.add(
        INTERVAL.validate(
            {
                "session_key": 11436,
                "driver_number": 5,
                "meeting_key": 1,
                "date": "2026-12-06T13:06:00+00:00",
                "interval": 1.5,
                "gap_to_leader": 4.0,
            }
        )
    )
    aggregate.add(
        INTERVAL.validate(
            {
                "session_key": 11436,
                "driver_number": 5,
                "meeting_key": 1,
                "date": "2026-12-06T13:07:00+00:00",
                "interval": 2.5,
                "gap_to_leader": "+1 LAP",
            }
        )
    )
    row = _row(aggregate)
    assert row["avg_interval_s"] == 2.0
    assert row["max_interval_s"] == 2.5
    assert row["avg_gap_to_leader_s"] == 4.0
    assert row["lapped_samples"] == 1
