# ADR 0007: READ COMMITTED for the sink writes

## Context

Each batch writes up to 200 events, the window rows they close, and any dead
letters, in one transaction. Concurrent writers could target the same window
row if the topic were re-partitioned.

## Decision

`READ COMMITTED`, set explicitly on the connection, with `SET LOCAL
statement_timeout` from config. The aggregate upsert is
`INSERT ... ON CONFLICT DO UPDATE`, which takes a row lock on the conflicting
key: a second writer waits and then overwrites with its own absolute values
instead of reading a stale value and writing back a lost update. Events are
keyed by driver, and a driver's events go to one partition, so one consumer
owns each window row at a time.

## Alternatives rejected

- **SERIALIZABLE.** Would make the read-then-write pattern safe without
  reasoning about locks, at the cost of serialization failures that must be
  retried, and it buys nothing here: no transaction reads a row it later
  writes conditionally.
- **REPEATABLE READ.** Prevents non-repeatable reads the sink never performs,
  and increases the chance of serialization failures for no benefit.
- **Autocommit per row.** Partial batches on failure, and 200 round trips
  instead of one.

## Consequences

Correctness rests on two facts that are stated in the code: values written are
absolute, and one writer owns a key. If the topic were re-partitioned while
running, two consumers could interleave on the same window; the row lock keeps
the last write consistent but the last writer's state would win. That is a
documented limitation, not a silent one.
