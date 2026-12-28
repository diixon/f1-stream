# ADR 0003: Late events go to a side output and are counted, never dropped

## Context

Once a window is emitted, its numbers may already be in a report or a
dashboard. Folding a late event into it would silently change a number someone
has read. Dropping it silently is worse: the pipeline would look complete while
missing data.

## Decision

An event whose timestamp is strictly before the watermark goes to the
`f1.late-events` topic with the window it would have belonged to, the watermark
that excluded it and the reason. It is counted in `RunSummary.events_late` and
in the `stream.events_late` counter. It never touches window state. The window
store raises if code tries to add to a closed window, so the mistake fails
loudly in tests instead of silently in production.

## Alternatives rejected

- **Drop and count.** Cheapest, but the event is gone: no way to re-process a
  corrected window later.
- **Allow lateness with window re-emission.** Every late event would rewrite an
  emitted row. For a portfolio pipeline read by an analyst, a number that
  changes after publication is worse than a number that is late.
- **Block until the watermark passes.** Unbounded buffering with no way to know
  when it is safe.

## Consequences

The late topic is a work queue for a future correction job. This project stops
at counting and storing them; the reconciliation invariant
(`in = valid + dead_lettered`, `valid = processed + late`) makes any gap
visible.
