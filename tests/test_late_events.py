from __future__ import annotations

from f1stream.broker.inprocess import InProcessBroker
from f1stream.processing.processor import StreamProcessor
from tests.conftest import envelope, lap_payload


def _run(config, fake_sink, messages):
    broker = InProcessBroker(partitions=config.broker.partitions)
    producer = broker.producer()
    for key, value in messages:
        producer.send(config.topic("raw"), key, value)
    consumer = broker.consumer(config.topic("raw"))
    processor = StreamProcessor(config, consumer, producer, fake_sink)
    summary = processor.run()
    return summary, broker


def test_late_event_goes_to_the_side_output_and_is_counted(tuned_config, fake_sink):
    messages = [
        ("1", envelope("lap", lap_payload(driver=1, lap=1, when="2026-12-06T13:10:00+00:00"))),
        ("1", envelope("lap", lap_payload(driver=1, lap=2, when="2026-12-06T13:11:00+00:00"))),
        # same key, so same partition: the watermark for that partition moves to 13:19
        ("1", envelope("lap", lap_payload(driver=1, lap=3, when="2026-12-06T13:20:00+00:00"))),
        # 13:11:30 arrives after its window was closed
        ("1", envelope("lap", lap_payload(driver=1, lap=4, when="2026-12-06T13:11:30+00:00"))),
    ]
    summary, broker = _run(tuned_config, fake_sink, messages)

    assert summary.events_late == 1
    assert summary.events_processed == 3
    assert summary.reconciles

    late = broker.messages(tuned_config.topic("late"))
    assert len(late) == 1
    assert late[0].value["driver_number"] == 1
    assert late[0].value["reason"] == "event_time_before_watermark"
    assert late[0].value["watermark"] == "2026-12-06T13:19:00+00:00"

    driver_one = [
        row for row in fake_sink.aggregates if row.driver_number == 1 and row.table == "agg_lap_pace"
    ]
    assert [row.values[row.columns.index("lap_count")] for row in driver_one] == [2, 1], (
        "the closed window keeps two laps; the later window holds the one lap that advanced it"
    )


def test_late_event_does_not_change_a_closed_window_total(tuned_config, fake_sink):
    messages = [
        ("1", envelope("lap", lap_payload(driver=1, lap=1, when="2026-12-06T13:10:00+00:00"))),
        ("1", envelope("lap", lap_payload(driver=1, lap=2, when="2026-12-06T13:11:00+00:00"))),
        ("1", envelope("lap", lap_payload(driver=1, lap=3, when="2026-12-06T13:20:00+00:00"))),
        ("1", envelope("lap", lap_payload(driver=1, lap=4, when="2026-12-06T13:11:30+00:00"))),
    ]
    summary, _ = _run(tuned_config, fake_sink, messages)

    assert summary.events_late == 1
    driver_one_rows = [
        row for row in fake_sink.aggregates if row.driver_number == 1 and row.table == "agg_lap_pace"
    ]
    lap_counts = [
        row.values[row.columns.index("lap_count")] for row in driver_one_rows
    ]
    assert lap_counts == [2, 1], "the closed window keeps the two laps it was emitted with"


def test_invalid_event_is_dead_lettered_and_reconciles(tuned_config, fake_sink):
    broken = lap_payload(driver=4)
    broken.pop("lap_duration")
    messages = [
        ("4", envelope("lap", broken)),
        ("4", envelope("lap", lap_payload(driver=4, when="2026-12-06T13:10:00+00:00"))),
    ]
    summary, broker = _run(tuned_config, fake_sink, messages)

    assert summary.events_dead_lettered == 1
    assert summary.events_processed == 1
    assert summary.reconciles
    dead = broker.messages(tuned_config.topic("dead_letter"))
    assert dead[0].value["reason"] == "missing_required_field"
    assert dead[0].value["field"] == "lap_duration"
    assert len(fake_sink.dead_letters) == 1
