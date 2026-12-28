from __future__ import annotations

from f1stream.broker.inprocess import InProcessBroker, partition_for


def test_same_key_keeps_order_and_partition():
    broker = InProcessBroker(partitions=6)
    producer = broker.producer()
    for lap in range(1, 51):
        producer.send("raw", "16", {"lap": lap})
    messages = broker.messages("raw")
    assert [message.value["lap"] for message in messages] == list(range(1, 51))
    assert {message.partition for message in messages} == {partition_for("16", 6)}
    assert [message.offset for message in messages] == list(range(50))


def test_keys_spread_over_partitions():
    broker = InProcessBroker(partitions=6)
    producer = broker.producer()
    for driver in range(1, 23):
        producer.send("raw", str(driver), {"driver": driver})
    partitions = {message.partition for message in broker.messages("raw")}
    assert len(partitions) > 1


def test_replay_republishes_every_message():
    broker = InProcessBroker(partitions=3)
    producer = broker.producer()
    for lap in range(1, 4):
        producer.send("raw", "1", {"lap": lap})
    assert broker.replay("raw") == 3
    assert broker.count("raw") == 6


def test_consumer_rewind_simulates_a_crash_before_commit():
    broker = InProcessBroker(partitions=3)
    producer = broker.producer()
    for lap in range(1, 4):
        producer.send("raw", "1", {"lap": lap})
    consumer = broker.consumer("raw")
    consumer.poll()
    consumer.commit()
    consumer.poll()
    consumer.rewind()
    assert consumer.poll().value["lap"] == 2
