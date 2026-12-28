# What actually ran

Machine: Ubuntu 22.04, Python 3.10.12, OpenJDK 11, no Docker.

| Component | What happened |
| --- | --- |
| Postgres | Real PostgreSQL 16.2, started locally by `scripts/start_postgres.py` (the `pgserver` package bundles the server binaries). Every number below was written to it. |
| Kafka | Real Apache Kafka 3.9.0 in KRaft mode, started from the official tarball by `scripts/run_local_kafka.sh`. The pipeline produced 27,949 messages to a 6-partition topic and consumed them back. |
| Docker Compose | Provided for Redpanda and Postgres, not exercised: this machine has no Docker daemon. |
| Live session | Not exercised: the most recent session at build time (2026-12-06, Yas Marina) had finished three weeks earlier. Everything below is a replay of that recorded session. |

## Replay of session 11436 (2026 Abu Dhabi race), Kafka, 5000x

```
in 27949 = valid 27945 + dead_lettered 4; valid 27945 = processed 27945 + late 0
events_in 27949, events_processed 27945, events_late 0, events_dead_lettered 4
windows_closed 20, aggregate_rows 1007, duplicates_absorbed 0, sink_batches 141
duration 8.283 s
```

Dead-letter rows, with the reason recorded:

```
 event_type |         reason         |    field     | count
------------+------------------------+--------------+-------
 interval   | expected number        | interval     |     1
 lap        | missing_required_field | lap_duration |     3
```

Zero late events is the correct result for this run: the replay publishes in
event-time order and each partition is read in order, so no event arrives
behind the watermark. The late path is proven by `tests/test_late_events.py`,
which delivers an event from a driver's partition after that partition's
watermark passed, and asserts it lands on the side-output topic, is counted,
and does not change the emitted window.

## Why the watermark is the minimum across partitions

The first version used the maximum event time seen anywhere. On the same Kafka
run it marked 23,378 of 27,945 events as late, because the first partition to
be read dragged the watermark to the end of the session. ADR 0009 records the
measurement and the fix.

## Integration tests against the broker

`tests/test_kafka_integration.py` runs against the broker above: 50 messages on
one key arrive in order, and 200 recorded events go through producer, processor
and Postgres, then a second run adds no rows. Both passed:

```
2 passed in 17.4s
```
