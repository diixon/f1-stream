from __future__ import annotations

from dataclasses import replace

import pytest

from f1stream.schema import INTERVAL, LAP, SchemaError, schema_for
from tests.conftest import lap_payload


def test_valid_lap_normalises_and_hashes_deterministically():
    event = LAP.validate(lap_payload(driver=11, lap=7))
    assert event.driver_number == 11
    assert event.partition_key == "11"
    assert event.event_time.isoformat() == "2026-12-06T13:05:00+00:00"
    assert LAP.validate(lap_payload(driver=11, lap=7)).event_id == event.event_id
    assert LAP.validate(lap_payload(driver=11, lap=8)).event_id != event.event_id


def test_missing_field_fails_loudly_instead_of_going_null():
    payload = lap_payload()
    payload.pop("lap_duration")
    with pytest.raises(SchemaError) as caught:
        LAP.validate(payload)
    assert caught.value.field_name == "lap_duration"
    assert caught.value.reason == "missing_required_field"


def test_wrong_type_fails_loudly():
    payload = lap_payload()
    payload["lap_duration"] = "1:35.123"
    with pytest.raises(SchemaError) as caught:
        LAP.validate(payload)
    assert caught.value.reason == "expected number"


def test_out_of_range_fails_loudly():
    with pytest.raises(SchemaError, match="above maximum"):
        LAP.validate(lap_payload(duration=9000.0))


def test_lapped_gap_marker_is_declared_not_guessed():
    event = INTERVAL.validate(
        {
            "session_key": 11436,
            "driver_number": 4,
            "meeting_key": 1,
            "date": "2026-12-06T13:30:00+00:00",
            "interval": 1.4,
            "gap_to_leader": "+1 LAP",
        }
    )
    assert event.payload["gap_to_leader_laps_down"] == 1
    assert event.payload["gap_to_leader_s"] is None


def test_unknown_gap_marker_is_rejected():
    with pytest.raises(SchemaError) as caught:
        INTERVAL.validate(
            {
                "session_key": 11436,
                "driver_number": 4,
                "meeting_key": 1,
                "date": "2026-12-06T13:30:00+00:00",
                "interval": 1.4,
                "gap_to_leader": "DNF",
            }
        )
    assert caught.value.field_name == "gap_to_leader"


def test_timestamp_without_timezone_is_rejected():
    payload = lap_payload(when="2026-12-06T13:05:00")
    with pytest.raises(SchemaError, match="timezone"):
        LAP.validate(payload)


def test_fingerprint_changes_when_the_schema_changes():
    widened = replace(LAP, fields=LAP.fields + (replace(LAP.fields[0], name="extra"),))
    assert widened.fingerprint != LAP.fingerprint


def test_unknown_event_type_raises_key_error():
    with pytest.raises(KeyError, match="no declared schema"):
        schema_for("telemetry")
