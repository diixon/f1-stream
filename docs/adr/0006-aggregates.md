# ADR 0006: Four aggregates a race engineer would recognise

## Context

"Events per minute" is a metric about the pipeline, not about Formula 1. The
project is for a data analyst portfolio, so the numbers have to answer questions
someone actually asks after a race.

## Decision

- `agg_lap_pace`: clean-lap count, average, best and rolling three-lap mean per
  driver per window. Pit-out laps are excluded and counted separately: an
  out-lap carries cold tyres and a pit-lane speed limit, and including it
  overstates race pace.
- `agg_position_change`: start and end position, net change, number of
  position changes.
- `agg_pit_stop`: stops, average and best stationary time, and the gap since
  that driver's previous stop (state that outlives the window).
- `agg_gap_trend`: mean and worst gap to the car ahead, mean gap to the leader,
  and how many samples were a lapped marker.

## Alternatives rejected

- **Counts of events by type.** Vanity metrics; they say nothing about the
  race.
- **A single wide table per window.** Cheaper to write, but mixes grains and
  makes every query carry columns it does not need.
- **Stint-level aggregation.** Needs a session-scoped state machine over tyre
  compounds; worth doing, out of scope here, listed in the limitations.

## Consequences

Four tables, one input event type each, one aggregate class each. Adding a
fifth means one class and one table, not a change to the processor.
