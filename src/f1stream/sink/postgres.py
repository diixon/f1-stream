"""Postgres sink.

Idempotency is a property of the schema, not of the caller: `processed_events`
is keyed by the deterministic event_id and every insert is
`ON CONFLICT (event_id) DO NOTHING`. Re-delivering an event costs one index
lookup and changes nothing. The window tables are keyed by
(session_key, window_start, driver_number) and written with absolute values,
so a repeated upsert rewrites the same numbers instead of adding them twice.

Isolation: READ COMMITTED, chosen deliberately (see ADR 0007).
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping, Sequence

import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_READ_COMMITTED, connection as Connection

from ..metrics import MetricsRegistry
from ..processing.windows import AggregateRow
from ..schema import ValidatedEvent
from .base import WriteResult
from .repositories import (
    AggregateRepository,
    DeadLetterRepository,
    ProcessedEventRepository,
    RunRepository,
)

DDL_PATH = Path(__file__).with_name("ddl.sql")


class SinkError(Exception):
    """The sink could not reach or write to Postgres."""


class PostgresSink:
    def __init__(
        self,
        dsn: str,
        statement_timeout_ms: int,
        metrics: MetricsRegistry | None = None,
    ) -> None:
        self._dsn = dsn
        self._statement_timeout_ms = int(statement_timeout_ms)
        self._metrics = metrics or MetricsRegistry()
        self._connection: Connection | None = None

    def _connect(self) -> Connection:
        if self._connection is not None and not self._connection.closed:
            return self._connection
        try:
            connection = psycopg2.connect(self._dsn, connect_timeout=10)
        except psycopg2.Error as exc:
            raise SinkError(
                f"cannot connect to Postgres: {exc}; check F1STREAM_PG_DSN and that the server "
                "is running (docker compose up postgres, or ./scripts/demo.sh)"
            ) from exc
        connection.set_session(isolation_level=ISOLATION_LEVEL_READ_COMMITTED, autocommit=False)
        self._connection = connection
        return connection

    @property
    def connection(self) -> Connection:
        return self._connect()

    def ensure_schema(self) -> None:
        ddl = DDL_PATH.read_text(encoding="utf-8")
        with self._metrics.time("sink.ensure_schema"):
            with self.connection as connection:
                with connection.cursor() as cursor:
                    cursor.execute(f"SET LOCAL statement_timeout = {self._statement_timeout_ms}")
                    cursor.execute(ddl)

    def write(
        self,
        events: Sequence[ValidatedEvent],
        aggregates: Sequence[AggregateRow],
        dead_letters: Sequence[Mapping[str, Any]] = (),
    ) -> WriteResult:
        with self._metrics.time("sink.write_batch"):
            try:
                with self.connection as connection:
                    with connection.cursor() as cursor:
                        cursor.execute(f"SET LOCAL statement_timeout = {self._statement_timeout_ms}")
                        inserted, duplicates = ProcessedEventRepository(cursor).insert_many(events)
                        written = AggregateRepository(cursor).upsert_many(aggregates)
                        rejected = DeadLetterRepository(cursor).insert_many(dead_letters)
            except psycopg2.Error as exc:
                raise SinkError(
                    f"batch write failed and was rolled back: {exc}; the batch had {len(events)} "
                    f"events and {len(aggregates)} aggregate rows"
                ) from exc
        self._metrics.increment("sink.events_inserted", inserted)
        self._metrics.increment("sink.events_duplicate", duplicates)
        self._metrics.increment("sink.aggregate_rows", written)
        return WriteResult(
            inserted_events=inserted,
            duplicate_events=duplicates,
            aggregate_rows=written,
            dead_letters=rejected,
        )

    def record_run(self, run: Mapping[str, Any]) -> None:
        payload = dict(run)
        payload.setdefault("finished_at", datetime.now(timezone.utc))
        with self.connection as connection:
            with connection.cursor() as cursor:
                RunRepository(cursor).upsert(payload)

    def close(self) -> None:
        if self._connection is not None and not self._connection.closed:
            self._connection.close()
        self._connection = None
