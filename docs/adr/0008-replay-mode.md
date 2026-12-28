# ADR 0008: Replay is a first-class mode, not a fallback

## Context

Live sessions happen on race weekends. A reviewer cloning the repository on a
Tuesday must still be able to run it and see real numbers.

## Decision

`scripts/record_session.py`-style recording (exposed as `f1stream record`)
stores the raw payloads of one session as gzipped JSONL plus a manifest with
row counts and the exact source URLs. `f1stream run --mode replay` publishes
them through the same producer, at a configurable speed multiplier, on a
background thread while the processor consumes.

Raw rows are stored unmodified, including the ones that fail validation, so the
dead-letter path is exercised by real data rather than a synthetic bad row.

## Alternatives rejected

- **Synthetic event generator.** Fast, and it would hide exactly the data
  problems the schema exists for.
- **Mocking the HTTP client in tests only.** Leaves nothing a reviewer can run.
- **Fetching live during the demo.** Works four days a month.

## Consequences

The README states which mode produced each number, and the fixture is dated and
attributed to its session. Live mode exists (`--mode live`, tailing the newest
session with `date>` cursors) but was not exercised: no session was running
during the build.
