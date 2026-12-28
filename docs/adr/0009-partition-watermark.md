# ADR 0009: The watermark is the minimum across partitions

## Context

The first implementation took the maximum event time seen anywhere and
subtracted the allowed lateness. On a real Kafka run of the 2026 Abu Dhabi
replay (27,945 valid events, 6 partitions keyed by driver) it marked **23,378
events as late, 84 percent of the stream**.

The cause: the broker only orders events inside a partition. The first
partition the consumer read raced to the end of the session, the watermark
followed it, and every other partition's normal events arrived behind it.

## Decision

Track the maximum event time per partition and take the **minimum** across the
partitions the consumer was assigned. Unseen partitions hold the watermark at
"undefined" until they report, because a partition that has not been read yet
says nothing about how far the stream has progressed. The value is clamped
monotonic: it never moves backwards.

A partition that stops producing would hold the minimum forever, so one with no
event for `stream.partition_idle_timeout_s` of wall time is excluded until it
emits again. Idleness is measured in processing time, not event time: an
event-time gap would declare a partition idle merely because it is read more
slowly, which is the same mistake in a different coat.

## Alternatives rejected

- **Maximum across all events (the original).** Measured, wrong, and recorded
  here with the number.
- **Event-time idle gap.** Tried: it declared slow partitions idle and
  reproduced the mass-late failure.
- **No idle handling.** Correct, but one retired car stalls every window until
  the stream ends.

## Consequences

After the fix the same Kafka run reports 0 late events, which is correct for an
ordered replay: no event arrives behind the watermark. The late path is proven
by `tests/test_late_events.py`. In production the same mechanism catches
genuine stragglers, for example a producer retrying a batch after a restart.
