# ADR 0004: Idempotency from the schema, not from the caller

## Context

Kafka delivery is at-least-once: a consumer crash between the database write
and the offset commit redelivers a batch. A re-run of the replay writes every
event again. Neither may double count.

## Decision

Two guards, both in the schema:

1. `processed_events` is keyed by a deterministic `event_id`: a SHA-256 of
   event type, schema version and the business key (session, driver, lap
   number, or timestamp). Every insert is `ON CONFLICT (event_id) DO NOTHING`
   and returns the inserted rows, so duplicates are counted, not guessed.
2. Window tables are keyed by `(session_key, window_start, driver_number)` and
   written with absolute values through `ON CONFLICT DO UPDATE`. Re-writing the
   same window rewrites the same numbers; there is no `+=` anywhere.

The dead-letter table gets the same treatment through a payload fingerprint.

## Alternatives rejected

- **Kafka transactions with `sendOffsetsToTransaction`.** Exactly-once between
  Kafka and Postgres is not possible without a transactional sink; a
  transactional producer only covers the Kafka side and would still double
  write on a Postgres retry.
- **A `SELECT` before every `INSERT`.** Race-prone under concurrency and twice
  the round trips; the unique index is the only place the check can be atomic.
- **Random UUID event ids.** A redelivered event would look new. The id has to
  come from the business key.

## Consequences

The event id is stable across replays, so a second run of the same fixture
writes nothing and reports every event as a duplicate. That is the test.
