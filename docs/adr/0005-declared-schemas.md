# ADR 0005: Declared schemas validated at ingest

## Context

OpenF1 returns JSON with no schema. Two real cases from one session:
`gap_to_leader` is usually a float, sometimes null, and 3,954 times the string
`"+1 LAP"`; three laps in the 2026 Abu Dhabi race have no `lap_duration` at all.
A null that reaches an average is invisible; a string that reaches a float
column is an exception three layers later.

## Decision

Every event type has a declared schema in `src/f1stream/schema.py`: field
names, types, required or optional, and numeric ranges. Validation runs before
the watermark and before any window. A violation raises `SchemaError` carrying
the field, the reason and what arrived; the event goes to
`f1.dead-letter` and to the `dead_letter` table with that reason.

The `+N LAP` union is declared, not guessed: it becomes `gap_to_leader_s = NULL`
plus `gap_to_leader_laps_down = N`, so a lapped car is a fact, not a null.
Unknown extra fields are ignored, because a new field in an upstream API is not
a reason to stop the pipeline.

Each schema has a fingerprint, and the event carries it, so a schema change is
visible in the data.

## Alternatives rejected

- **Schemaless pass-through.** The null lands in an average and nobody knows.
- **A schema registry (Avro/Protobuf).** The right answer for many producers;
  here it adds a service and a serialisation format for one producer and one
  consumer. The declared schema plus the fingerprint gives most of the benefit.
- **Reject unknown fields too.** Brittle against a source that adds a column.

## Consequences

Four dead letters in the real replay, with the reason recorded. Those are real
data gaps, not pipeline errors, and they are visible instead of silent.
