from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from f1stream.processing.aggregates import SessionMemory, build_aggregate
from f1stream.processing.windows import WatermarkTracker, WindowStore, window_for
from f1stream.schema import LAP
from tests.conftest import lap_payload

T0 = datetime(2026, 12, 6, 13, 0, tzinfo=timezone.utc)


def test_windows_align_to_the_epoch():
    window = window_for(T0 + timedelta(seconds=17), 300)
    assert window.start == T0
    assert window.end == T0 + timedelta(seconds=300)
    assert window_for(T0 + timedelta(seconds=300), 300).start == window.end


def test_watermark_is_max_seen_minus_lateness():
    tracker = WatermarkTracker(allowed_lateness_s=60)
    assert tracker.value is None
    tracker.observe(T0)
    assert tracker.value == T0 - timedelta(seconds=60)
    tracker.observe(T0 + timedelta(seconds=30))
    assert tracker.value == T0 - timedelta(seconds=30)
    tracker.observe(T0 + timedelta(seconds=10))
    assert tracker.value == T0 - timedelta(seconds=30), "watermark never moves backwards"


def test_minimum_across_partitions_and_idle_partitions_drop_out():
    wall = {"now": 0.0}
    tracker = WatermarkTracker(
        allowed_lateness_s=0, idle_timeout_s=12, now_source=lambda: wall["now"], partition_ids=[0, 1]
    )
    tracker.observe(T0 + timedelta(seconds=100), partition=0)
    tracker.observe(T0 + timedelta(seconds=40), partition=1)
    assert tracker.value == T0 + timedelta(seconds=40), "the slowest partition holds the watermark"

    wall["now"] = 11.0
    tracker.observe(T0 + timedelta(seconds=110), partition=0)
    assert tracker.value == T0 + timedelta(seconds=40), "a partition idle for one tick still counts"

    wall["now"] = 25.0
    tracker.observe(T0 + timedelta(seconds=120), partition=0)
    assert tracker.value == T0 + timedelta(seconds=120), "the idle partition is excluded"

    tracker.observe(T0 + timedelta(seconds=130), partition=1)
    assert tracker.value == T0 + timedelta(seconds=120), "the watermark never moves backwards"


def test_lateness_boundary_is_inclusive_at_the_watermark():
    tracker = WatermarkTracker(allowed_lateness_s=60)
    tracker.observe(T0)
    watermark = tracker.value
    assert not tracker.is_late(watermark)
    assert tracker.is_late(watermark - timedelta(microseconds=1))


def test_store_closes_only_windows_at_or_before_the_watermark(tuned_config):
    memory = SessionMemory()
    store = WindowStore(
        {"lap_pace": lambda d, s, w: build_aggregate("lap_pace", d, s, w, memory)}, 300
    )
    event = LAP.validate(lap_payload(driver=1, when="2026-12-06T13:07:00+00:00"))
    store.add(event)
    assert store.open_window_count() == 1
    assert store.close_upto(T0 + timedelta(seconds=599)) == []
    rows = store.close_upto(T0 + timedelta(seconds=600))
    assert len(rows) == 1
    assert rows[0].values[rows[0].columns.index("lap_count")] == 1


def test_adding_to_a_closed_window_is_a_programming_error(tuned_config):
    memory = SessionMemory()
    store = WindowStore(
        {"lap_pace": lambda d, s, w: build_aggregate("lap_pace", d, s, w, memory)}, 300
    )
    event = LAP.validate(lap_payload(driver=1, when="2026-12-06T13:07:00+00:00"))
    store.add(event)
    store.close_upto(T0 + timedelta(seconds=600))
    with pytest.raises(RuntimeError, match="closed"):
        store.add(event)
