# f1stream

An event-time streaming pipeline over Formula 1 timing data. OpenF1 publishes
live and historical timing over a free HTTP API with no key; this project turns
that stream into windowed race metrics in Postgres, with the parts that usually
get skipped: a declared schema per event type, a watermark, a counted
side output for late events, an idempotent sink, and a dead-letter topic that
says why an event was rejected.

It is not a dashboard and not a notebook. The point is the pipeline.

## What actually ran

Everything below was produced on this machine. `docs/run-evidence.md` has the
raw output.

| Piece | Status |
| --- | --- |
| Broker | Apache Kafka 3.9.0, KRaft mode, started from the official tarball. 27,949 messages produced to a 6-partition topic and consumed back. |
| Postgres | Real PostgreSQL 16.2. Every number below was written to it and read back with SQL. |
| Data | Replay of session 11436, the 2026 Abu Dhabi race, recorded from OpenF1 at build time. No live session was running (the season had ended three weeks earlier), so **every number in this README comes from replay mode**, not from a live stream. |
| Docker Compose | `docker-compose.yml` brings up Redpanda, Postgres and the pipeline. It was **not** exercised: this machine has no Docker daemon. The Kafka path above is the one that ran. |
| Live mode | Implemented (`--mode live`, tails the newest session with `date>` cursors) and **not** exercised, for the same reason. |

## One command

```bash
./scripts/demo.sh
```

That starts a local Postgres, resets the tables, replays the recorded session
through the pipeline at 400x and prints the run summary. With a Kafka binary:

```bash
KAFKA_HOME=/opt/kafka_3.9.0 ./scripts/demo.sh        # real broker
SPEED=5000 KAFKA_HOME=/opt/kafka_3.9.0 ./scripts/demo.sh   # faster
KEEP=1 ./scripts/demo.sh                              # keep existing rows and topics
```

Without `KAFKA_HOME` it uses the in-process broker adapter, which implements the
same port. With Docker: `docker compose up` (Redpanda, Postgres, pipeline).

Requirements: Python 3.10+, `pip install -e .`, and either Docker, or a Postgres
DSN in `F1STREAM_PG_DSN`, or nothing at all (the demo starts `pgserver`).

## The run, in numbers

Replay of session 11436 at 5000x against Kafka, 6 partitions:

```
events in            27,949
valid                27,945
processed            27,945
late                      0
dead-lettered             4
windows closed           20
aggregate rows        1,007
sink batches            141
duplicates absorbed       0
wall clock            8.3 s
```

Reconciliation, asserted by the pipeline and by the tests:
`in = valid + dead_lettered` and `valid = processed + late`. Both hold.

The four dead letters are real data problems, not pipeline faults:

```
event_type | reason                 | field        | rows
interval   | expected number        | interval     |    1
lap        | missing_required_field | lap_duration |    3
```

Zero late events is the right answer here: the replay publishes in event-time
order and each partition is read in order, so nothing arrives behind the
watermark. The late path is not a claim in a README, it is a test
(`tests/test_late_events.py`) that delivers an event from a driver's partition
after that partition's watermark passed and asserts the event lands on
`f1.late-events`, is counted, and does not change the emitted window.

## Sink and query latency

`f1stream bench --iterations 40`, batches of 22 events plus 88 aggregate rows,
each batch written twice (the second write is the idempotency guard) and three
aggregate queries per iteration:

| operation | samples | p50 ms | p95 ms | p99 ms | max ms |
| --- | --- | --- | --- | --- | --- |
| sink write | 40 | 2.666 | 2.907 | 3.387 | 3.677 |
| sink rewrite, same batch | 40 | 2.501 | 2.682 | 2.813 | 2.878 |
| query: lap pace ranking | 40 | 0.236 | 0.324 | 0.398 | 0.402 |
| query: places gained | 40 | 0.183 | 0.246 | 0.260 | 0.261 |
| query: pit consistency | 40 | 0.183 | 0.283 | 0.322 | 0.341 |

Percentiles are computed from every recorded sample with linear interpolation,
not estimated from a mean. The rewrite pass absorbed 880 duplicates and moved
no row counts.

The per-batch sink latency recorded inside the real replay run, from
`pipeline_runs`:

| run | events in | late | dead | p50 ms | p95 ms | p99 ms |
| --- | --- | --- | --- | --- | --- | --- |
| replay, Kafka | 27,949 | 0 | 4 | 6.389 | 9.175 | 26.717 |

The replay figure is higher than the bench figure because each batch carries
200 events rather than 22, and the run competes with the producer thread for the
same core.

## How it fits together

```
OpenF1 HTTP  ->  producer  ->  f1.raw (6 partitions, key = driver)
                                  |
                                  v
                        schema validation  --invalid-->  f1.dead-letter
                                  |
                            watermark, windows
                                  |
                    late?  --yes-->  f1.late-events
                                  |
                        window aggregates
                                  |
                                  v
                        Postgres sink, one transaction per batch
```

- `source/openf1.py`: HTTP with a per-request timeout, retry with full jitter,
  and a circuit breaker that fails fast instead of paying a timeout per event.
- `source/replay.py`: recorded session, replayed at a speed multiplier on a
  producer thread while the processor consumes.
- `schema.py`: declared fields, types and ranges per event type, with a
  fingerprint per schema version.
- `processing/windows.py`: tumbling windows, per-partition watermark combined
  by minimum, window store with a guard against writing to a closed window.
- `processing/aggregates.py`: four aggregates, one input event type each.
- `sink/postgres.py`: batched writes, `ON CONFLICT` guards, `READ COMMITTED`.
- `broker/`: the port plus a Kafka adapter and an in-process adapter.

## Data model

| Table | Grain | Key |
| --- | --- | --- |
| `processed_events` | one row per source event | `event_id` = SHA-256 of event type, schema version and business key |
| `agg_lap_pace` | one row per session, window, driver | `(session_key, window_start, driver_number)` |
| `agg_position_change` | same | same |
| `agg_pit_stop` | same | same |
| `agg_gap_trend` | same | same |
| `dead_letter` | one row per rejected event | `payload_fingerprint` |
| `pipeline_runs` | one row per run | `run_id` |

Two views (`v_session_pace`, `v_pit_summary`) aggregate the windows into
session-level answers. Every statement is parameterised, no `SELECT *`, no
string-built SQL outside the allowlisted aggregate table names.

The aggregates:

- **lap pace**: clean laps only, average, best, rolling three-lap mean. Pit-out
  laps are counted and excluded, because a cold-tyre out-lap is not race pace.
- **position change**: start, end, net places gained, number of changes.
- **pit stop**: stops, average and best stationary time, and the gap since that
  driver's previous stop.
- **gap trend**: mean and worst gap to the car ahead, mean gap to the leader,
  and how many samples were a lapped marker (`+1 LAP`).

## Decisions

Nine ADRs in `docs/adr/`, each with the alternatives that lost:

1. Kafka in KRaft behind a port (Redpanda rejected: no Docker here).
2. Event-time tumbling windows with a watermark (processing time rejected:
   numbers would describe the pipeline, not the race).
3. Late events to a side output and counted (dropping, or re-emitting closed
   windows, rejected).
4. Idempotency from the schema: deterministic event ids, `ON CONFLICT DO
   NOTHING`, absolute-value upserts.
5. Declared schemas validated at ingest, with the `+N LAP` union made explicit.
6. The four aggregates, and why counts of events are not among them.
7. `READ COMMITTED` with the anomaly it prevents, and what it does not prevent.
8. Replay as a first-class mode, with raw rows stored unmodified.
9. The watermark as the minimum across partitions, including the run where the
   maximum version lost 23,378 of 27,945 events.

## Tests

```bash
python3 -m pytest -q      # 39 unit tests in under two seconds, 2 integration tests skipped
KAFKA_BOOTSTRAP=localhost:9092 F1STREAM_PG_DSN=... python3 -m pytest -m integration -q
```

| File | What it proves |
| --- | --- |
| `test_schema.py` | missing field, wrong type, out-of-range and bad lapped marker are rejected with the field named; ids are deterministic; fingerprints change with the schema |
| `test_watermark.py` | epoch alignment, minimum across partitions, idle partition excluded, monotonic watermark, closed-window guard |
| `test_late_events.py` | a late event goes to the side output, is counted, and leaves the emitted window untouched; invalid events reach the dead-letter path and the counts reconcile |
| `test_idempotent_sink.py` | re-delivery does not double count; the guard is a primary key; upserts write absolute values; dead letters dedupe; no `SELECT *` |
| `test_aggregates.py` | pit-out exclusion, rolling three, net position change, pit gap across windows, lapped samples separated from seconds |
| `test_resilience.py` | jittered retry bounded by the cap, breaker opens, half-opens, reopens on a failed probe |
| `test_broker.py` | per-key order and partition stability, replay duplicates, rewind after an uncommitted read |
| `test_pipeline.py` | 700 real recorded events through broker, processor and Postgres: counts reconcile, a second run changes nothing |
| `test_config.py`, `test_openf1.py` | unknown keys rejected, missing DSN named, 503 retried, 404 fatal, open breaker does not touch the network |
| `test_kafka_integration.py` | against a real broker: per-key order over 50 messages, and 200 recorded events end to end where a second run adds no rows. Skipped unless `KAFKA_BOOTSTRAP` and `F1STREAM_PG_DSN` are set |

Not covered: live mode has no test, and there is no chaos test for a broker
dying mid-batch.

## Limitations

- **Replay, not live.** The numbers come from a recorded session. Live mode
  compiles and is wired the same way but has never run against a live session.
- **One consumer.** Window state is in memory per process. Two consumers on the
  same topic would each hold half the drivers and write the same tables, which
  is fine for the upsert but means no shared window state.
- **Watermark stalls on a quiet partition.** Until the idle timeout, a
  partition with no events holds every window open. For a bounded replay the
  remaining windows flush at end of stream.
- **No stint or tyre aggregation.** The compound is in the fixture but not used;
  stint-level pace would need session-scoped state over `stints`.
- **No exactly-once across Kafka and Postgres.** At-least-once plus an
  idempotent sink is the honest description.
- **Dead letters are recorded, not repaired.** Nothing re-processes them.
- **The Kafka producer's idempotence depends on the broker's coordinator.** A
  fresh single-node cluster logs one "coordinator load in progress" retry
  before the first send; it is noise, not a failure.

## Layout

```
config/config.yaml         every knob; no secrets
src/f1stream/              pipeline code
  broker/                  port, Kafka adapter, in-process adapter
  source/                  OpenF1 client, replay, recorder
  processing/              windows, watermark, aggregates, processor
  sink/                    DDL, repositories, Postgres sink
scripts/                   demo, record, bench, reset, local Kafka
tests/                     39 tests
docs/adr/                  9 decisions
data/fixtures/session_11436/   recorded session, 27,971 raw rows
```

## Recording another session

```bash
python3 -m f1stream.cli record --session-key 11436 --out data/fixtures/session_11436
python3 -m f1stream.cli schemas      # the declared schemas and fingerprints
```
