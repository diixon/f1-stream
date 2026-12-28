# ADR 0001: Kafka in KRaft mode as the broker, behind a port

## Context

The pipeline needs a log that preserves per-key order and can be replayed. The
project must be runnable by someone who clones the repository, and testable in
CI where no broker runs.

## Decision

The processor depends on two small ports (`Producer`, `Consumer`) in
`src/f1stream/broker/base.py`. Two adapters implement them:

- `KafkaProducerAdapter` / `KafkaConsumerAdapter` on `confluent-kafka`, used
  when `broker.backend: kafka`.
- `InProcessBroker`, a list-per-partition log that applies the same partition
  function (crc32 of the key modulo partition count), used by the test suite.

Kafka 3.9.0 runs in KRaft mode from the official tarball: no ZooKeeper, one
node, `scripts/run_local_kafka.sh` formats and starts it. Producer settings are
`enable.idempotence=true` and `acks=all`, so a producer retry cannot duplicate
an event at the source.

## Alternatives rejected

- **Redpanda.** It needs Docker or a systemd unit; this machine has neither, so
  it could not be exercised. `docker-compose.yml` still offers it for anyone
  who has Docker.
- **Kafka with ZooKeeper.** Extra process, extra failure mode, no benefit for
  one node.
- **Only the in-process broker.** Simplest, but then the claim "streaming
  pipeline" rests on a Python list. The Kafka adapter was run against a real
  broker (docs/run-evidence.md).
- **Direct calls from processor to confluent-kafka.** Fewer files, but the
  tests would need a broker and the domain would import a client library.

## Consequences

Two adapters to keep in sync; the port is 20 lines. The in-process broker
delivers in produce order across partitions while Kafka does not, so tests that
depend on cross-partition interleaving would be wrong; the watermark tests
therefore pin one partition.
