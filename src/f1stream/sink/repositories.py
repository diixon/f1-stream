"""SQL for the sink. Every statement is parameterised; no SELECT *.

Table and column names for the aggregate upsert come from the aggregate
registry, not from event data, and are checked against that allowlist before
they reach an f-string.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping, Sequence

from psycopg2.extensions import cursor as Cursor
from psycopg2.extras import execute_values

from ..processing.aggregates import AGGREGATES
from ..processing.windows import AggregateRow
from ..schema import ValidatedEvent

AGGREGATE_TABLES: dict[str, tuple[str, ...]] = {
    spec.table: spec.columns for spec in AGGREGATES.values()
}

INSERT_EVENT = """
INSERT INTO processed_events
    (event_id, event_type, schema_version, session_key, driver_number, event_time, payload)
VALUES %s
ON CONFLICT (event_id) DO NOTHING
RETURNING event_id
"""

INSERT_DEAD_LETTER = """
INSERT INTO dead_letter (event_type, schema_version, reason, field, payload, payload_fingerprint)
VALUES %s
ON CONFLICT (payload_fingerprint) DO NOTHING
RETURNING id
"""

UPSERT_RUN = """
INSERT INTO pipeline_runs (
    run_id, mode, session_key, started_at, finished_at, events_in, events_valid,
    events_processed, events_late, events_dead_lettered, windows_closed,
    aggregate_rows, duplicates_absorbed, sink_p50_ms, sink_p95_ms, sink_p99_ms
) VALUES (
    %(run_id)s, %(mode)s, %(session_key)s, %(started_at)s, %(finished_at)s, %(events_in)s,
    %(events_valid)s, %(events_processed)s, %(events_late)s, %(events_dead_lettered)s,
    %(windows_closed)s, %(aggregate_rows)s, %(duplicates_absorbed)s, %(sink_p50_ms)s,
    %(sink_p95_ms)s, %(sink_p99_ms)s
)
ON CONFLICT (run_id) DO UPDATE SET
    finished_at = EXCLUDED.finished_at,
    events_in = EXCLUDED.events_in,
    events_valid = EXCLUDED.events_valid,
    events_processed = EXCLUDED.events_processed,
    events_late = EXCLUDED.events_late,
    events_dead_lettered = EXCLUDED.events_dead_lettered,
    windows_closed = EXCLUDED.windows_closed,
    aggregate_rows = EXCLUDED.aggregate_rows,
    duplicates_absorbed = EXCLUDED.duplicates_absorbed,
    sink_p50_ms = EXCLUDED.sink_p50_ms,
    sink_p95_ms = EXCLUDED.sink_p95_ms,
    sink_p99_ms = EXCLUDED.sink_p99_ms
"""


class ProcessedEventRepository:
    def __init__(self, cursor: Cursor) -> None:
        self._cursor = cursor

    def insert_many(self, events: Sequence[ValidatedEvent]) -> tuple[int, int]:
        if not events:
            return 0, 0
        rows = [
            (
                event.event_id,
                event.event_type,
                event.schema_version,
                event.session_key,
                event.driver_number,
                event.event_time,
                _json(event.to_dict()),
            )
            for event in events
        ]
        # RETURNING, not rowcount: execute_values splits large batches into
        # pages and rowcount only reflects the last page, which would overstate
        # duplicates by roughly half on a 200-row batch.
        inserted = execute_values(self._cursor, INSERT_EVENT, rows, page_size=len(rows), fetch=True)
        return len(inserted), len(events) - len(inserted)


class AggregateRepository:
    def __init__(self, cursor: Cursor) -> None:
        self._cursor = cursor

    def upsert_many(self, rows: Sequence[AggregateRow]) -> int:
        written = 0
        grouped: dict[str, list[AggregateRow]] = {}
        for row in rows:
            grouped.setdefault(row.table, []).append(row)
        for table, table_rows in grouped.items():
            columns = AGGREGATE_TABLES.get(table)
            if columns is None:
                raise ValueError(
                    f"refusing to write table {table!r}: not in the aggregate allowlist "
                    f"{sorted(AGGREGATE_TABLES)}"
                )
            statement = self._upsert_statement(table, columns)
            execute_values(
                self._cursor,
                statement,
                [tuple(row.values) for row in table_rows],
            )
            written += len(table_rows)
        return written

    @staticmethod
    def _upsert_statement(table: str, columns: tuple[str, ...]) -> str:
        column_list = ", ".join(columns)
        updates = ", ".join(
            f"{column} = EXCLUDED.{column}"
            for column in columns
            if column not in {"session_key", "window_start", "driver_number"}
        )
        return (
            f"INSERT INTO {table} ({column_list}) VALUES %s "
            f"ON CONFLICT (session_key, window_start, driver_number) DO UPDATE SET {updates}"
        )


class DeadLetterRepository:
    def __init__(self, cursor: Cursor) -> None:
        self._cursor = cursor

    def insert_many(self, records: Iterable[Mapping[str, Any]]) -> int:
        rows = [
            (
                record["event_type"],
                record.get("schema_version"),
                record["reason"],
                record.get("field"),
                _json(record.get("payload")),
                _fingerprint(record["event_type"], record.get("payload")),
            )
            for record in records
        ]
        if not rows:
            return 0
        inserted = execute_values(
            self._cursor, INSERT_DEAD_LETTER, rows, page_size=len(rows), fetch=True
        )
        return len(inserted)


class RunRepository:
    def __init__(self, cursor: Cursor) -> None:
        self._cursor = cursor

    def upsert(self, run: dict[str, Any]) -> None:
        self._cursor.execute(UPSERT_RUN, run)


def _json(value: Any) -> str:
    import json

    return json.dumps(value, default=str)


def _fingerprint(event_type: str, payload: Any) -> str:
    import hashlib
    import json

    canonical = json.dumps(payload, sort_keys=True, default=str)
    return hashlib.sha256(f"{event_type}|{canonical}".encode("utf-8")).hexdigest()[:32]
