"""Drop every row the pipeline writes, so a demo run starts from zero.

Kept separate from the DDL: the schema is owned by ddl.sql, the reset is a
demo convenience that a production deployment would never run.
"""

from __future__ import annotations

import os

import psycopg2

TABLES = (
    "processed_events",
    "agg_lap_pace",
    "agg_position_change",
    "agg_pit_stop",
    "agg_gap_trend",
    "dead_letter",
    "pipeline_runs",
)


def main() -> None:
    dsn = os.environ.get("F1STREAM_PG_DSN")
    if not dsn:
        raise SystemExit("F1STREAM_PG_DSN is not set")
    with psycopg2.connect(dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute(f"TRUNCATE {', '.join(TABLES)}")
    print("database reset")


if __name__ == "__main__":
    main()
