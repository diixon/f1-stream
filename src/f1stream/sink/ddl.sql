-- Grain, stated per table:
--   processed_events      one row per source event, keyed by the deterministic event_id
--   agg_*                 one row per (session, window, driver)
--   dead_letter           one row per rejected event, with the reason it was rejected
--   pipeline_runs         one row per pipeline run, carrying the run's own latencies

CREATE TABLE IF NOT EXISTS processed_events (
    event_id        text PRIMARY KEY,
    event_type      text NOT NULL,
    schema_version  text NOT NULL,
    session_key     integer NOT NULL,
    driver_number   smallint NOT NULL,
    event_time      timestamptz NOT NULL,
    payload         jsonb NOT NULL,
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT processed_events_event_type_known
        CHECK (event_type IN ('lap', 'position', 'interval', 'pit'))
);

CREATE INDEX IF NOT EXISTS processed_events_type_time_idx
    ON processed_events (event_type, event_time);

CREATE TABLE IF NOT EXISTS agg_lap_pace (
    session_key             integer NOT NULL,
    window_start            timestamptz NOT NULL,
    window_end              timestamptz NOT NULL,
    driver_number           smallint NOT NULL,
    lap_count               integer NOT NULL,
    clean_lap_count         integer NOT NULL,
    pit_out_laps            integer NOT NULL,
    avg_lap_duration_s      numeric(7, 3),
    best_lap_duration_s     numeric(7, 3),
    rolling3_lap_duration_s numeric(7, 3),
    PRIMARY KEY (session_key, window_start, driver_number),
    CONSTRAINT agg_lap_pace_window_order CHECK (window_end > window_start),
    CONSTRAINT agg_lap_pace_counts CHECK (lap_count >= clean_lap_count AND clean_lap_count >= 0)
);

CREATE TABLE IF NOT EXISTS agg_position_change (
    session_key      integer NOT NULL,
    window_start     timestamptz NOT NULL,
    window_end       timestamptz NOT NULL,
    driver_number    smallint NOT NULL,
    samples          integer NOT NULL,
    start_position   smallint NOT NULL,
    end_position     smallint NOT NULL,
    net_change       smallint NOT NULL,
    position_changes integer NOT NULL,
    PRIMARY KEY (session_key, window_start, driver_number),
    CONSTRAINT agg_position_change_window_order CHECK (window_end > window_start)
);

CREATE TABLE IF NOT EXISTS agg_pit_stop (
    session_key           integer NOT NULL,
    window_start          timestamptz NOT NULL,
    window_end            timestamptz NOT NULL,
    driver_number         smallint NOT NULL,
    stops                 integer NOT NULL,
    avg_pit_duration_s    numeric(7, 3),
    best_pit_duration_s   numeric(7, 3),
    gap_since_prev_stop_s numeric(9, 1),
    PRIMARY KEY (session_key, window_start, driver_number),
    CONSTRAINT agg_pit_stop_window_order CHECK (window_end > window_start)
);

CREATE TABLE IF NOT EXISTS agg_gap_trend (
    session_key          integer NOT NULL,
    window_start         timestamptz NOT NULL,
    window_end           timestamptz NOT NULL,
    driver_number        smallint NOT NULL,
    samples              integer NOT NULL,
    avg_interval_s       numeric(7, 3),
    max_interval_s       numeric(7, 3),
    avg_gap_to_leader_s  numeric(9, 3),
    lapped_samples       integer NOT NULL,
    PRIMARY KEY (session_key, window_start, driver_number),
    CONSTRAINT agg_gap_trend_window_order CHECK (window_end > window_start)
);

CREATE TABLE IF NOT EXISTS dead_letter (
    id             bigserial PRIMARY KEY,
    event_type     text NOT NULL,
    schema_version text,
    reason         text NOT NULL,
    field          text,
    payload        jsonb NOT NULL,
    payload_fingerprint text NOT NULL UNIQUE,
    received_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS dead_letter_reason_idx ON dead_letter (reason);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id              text PRIMARY KEY,
    mode                text NOT NULL,
    session_key         integer,
    started_at          timestamptz NOT NULL,
    finished_at         timestamptz NOT NULL,
    events_in           bigint NOT NULL,
    events_valid        bigint NOT NULL,
    events_processed    bigint NOT NULL,
    events_late         bigint NOT NULL,
    events_dead_lettered bigint NOT NULL,
    windows_closed      bigint NOT NULL,
    aggregate_rows      bigint NOT NULL,
    duplicates_absorbed bigint NOT NULL,
    sink_p50_ms         numeric(9, 3),
    sink_p95_ms         numeric(9, 3),
    sink_p99_ms         numeric(9, 3)
);

CREATE OR REPLACE VIEW v_session_pace AS
SELECT
    p.session_key,
    p.driver_number,
    sum(p.clean_lap_count) AS clean_laps,
    round(
        sum(p.avg_lap_duration_s * p.clean_lap_count) / nullif(sum(p.clean_lap_count), 0), 3
    ) AS weighted_avg_lap_s,
    min(p.best_lap_duration_s) AS best_lap_s
FROM agg_lap_pace p
GROUP BY p.session_key, p.driver_number;

CREATE OR REPLACE VIEW v_pit_summary AS
SELECT
    s.session_key,
    s.driver_number,
    sum(s.stops) AS stops,
    round(sum(s.avg_pit_duration_s * s.stops) / nullif(sum(s.stops), 0), 3) AS weighted_avg_pit_s,
    min(s.best_pit_duration_s) AS best_pit_s
FROM agg_pit_stop s
GROUP BY s.session_key, s.driver_number;
