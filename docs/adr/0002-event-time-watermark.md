# ADR 0002: Event-time tumbling windows with a watermark

## Context

OpenF1 timestamps every row (`date` or `date_start`). Events arrive out of order
across partitions, and a race has natural reporting periods: laps, position
changes and pit stops are the units a race engineer talks in.

## Decision

Windows are tumbling, 300 seconds by default, aligned to the UTC epoch so
alignment never depends on when the job started. Window size and allowed
lateness come from `config.yaml`.

The watermark is `min(per-partition max event time) - allowed lateness`, held
monotonic, with an idle timeout in processing time (ADR 0009 has the
measurement that forced the minimum). A window closes when `window_end <=
watermark`; the boundary is inclusive and tested.

## Alternatives rejected

- **Processing-time windows.** A replay would produce different numbers every
  run, and the aggregates would describe the pipeline's speed, not the race.
- **Session windows keyed on gaps.** Interesting for stints, but the gaps
  between laps are already regular; the extra state and merge logic buys
  nothing for the three questions this project answers.
- **Sliding windows.** More state per event, and the rolling three-lap mean
  already gives the short-horizon view inside a tumbling window.

## Consequences

A slow or dead partition holds the watermark back until it reports or goes
idle. For a bounded replay that means some windows only close at end of
stream; the run flushes them explicitly and counts them.
