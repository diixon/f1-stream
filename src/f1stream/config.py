"""Configuration loading and validation.

Design rule: nothing operational is hardcoded. Endpoints, window sizes,
lateness, thresholds, timeouts and topic names all come from config.yaml.
Secrets never do: the DSN is read from the environment variable that
`sink.dsn_env` names, so a config file can be committed without leaking one.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

import yaml

DEFAULT_CONFIG_PATH = "config/config.yaml"


class ConfigError(Exception):
    """Config is missing, mistyped, or carries a key nobody reads."""


@dataclass(frozen=True)
class BreakerConfig:
    failure_threshold: int
    reset_timeout_s: float
    half_open_max_calls: int


@dataclass(frozen=True)
class SourceConfig:
    base_url: str
    endpoints: Mapping[str, str]
    request_timeout_s: float
    poll_interval_s: float
    max_attempts: int
    backoff_base_s: float
    backoff_cap_s: float
    breaker: BreakerConfig


@dataclass(frozen=True)
class ReplayConfig:
    speed_factor: float
    manifest: Path


@dataclass(frozen=True)
class StreamConfig:
    window_size_s: int
    allowed_lateness_s: int
    partition_idle_timeout_s: float


@dataclass(frozen=True)
class BrokerConfig:
    backend: str
    bootstrap_servers: str
    partitions: int
    consumer_group: str
    produce_timeout_s: float
    topics: Mapping[str, str]


@dataclass(frozen=True)
class SinkConfig:
    dsn_env: str
    batch_size: int
    statement_timeout_ms: int


@dataclass(frozen=True)
class MetricsConfig:
    output_path: Path


@dataclass(frozen=True)
class Config:
    source: SourceConfig
    replay: ReplayConfig
    stream: StreamConfig
    broker: BrokerConfig
    sink: SinkConfig
    aggregates: tuple[str, ...]
    metrics: MetricsConfig
    path: Path = field(default=Path(DEFAULT_CONFIG_PATH))

    def topic(self, name: str) -> str:
        try:
            return self.broker.topics[name]
        except KeyError as exc:
            raise ConfigError(
                f"broker.topics has no entry {name!r}; known topics: "
                f"{sorted(self.broker.topics)}"
            ) from exc


def _get(mapping: Mapping[str, Any], key: str, kind: type, where: str) -> Any:
    if key not in mapping:
        raise ConfigError(f"{where}.{key} is required and missing")
    value = mapping[key]
    if kind is float and isinstance(value, int) and not isinstance(value, bool):
        return float(value)
    if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
        raise ConfigError(
            f"{where}.{key} must be {kind.__name__}, got {type(value).__name__}"
        )
    return value


def _reject_unknown(mapping: Mapping[str, Any], allowed: set[str], where: str) -> None:
    unknown = set(mapping) - allowed
    if unknown:
        raise ConfigError(
            f"{where} has keys nobody reads: {sorted(unknown)}; allowed: {sorted(allowed)}"
        )


def _section(raw: Mapping[str, Any], name: str, allowed: set[str]) -> Mapping[str, Any]:
    if name not in raw:
        raise ConfigError(f"config section {name!r} is required and missing")
    section = raw[name]
    if not isinstance(section, Mapping):
        raise ConfigError(f"config section {name!r} must be a mapping")
    _reject_unknown(section, allowed, name)
    return section


def load_config(path: str | Path | None = None) -> Config:
    """Read and validate the YAML config. Fails loudly on the first problem."""
    resolved = Path(path or os.environ.get("F1STREAM_CONFIG", DEFAULT_CONFIG_PATH))
    if not resolved.exists():
        raise ConfigError(
            f"config file not found at {resolved}; copy config/config.yaml or set F1STREAM_CONFIG"
        )
    with resolved.open("r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle)
    if not isinstance(raw, Mapping):
        raise ConfigError(f"config file {resolved} must contain a mapping at the top level")

    _reject_unknown(
        raw,
        {"source", "replay", "stream", "broker", "sink", "aggregates", "metrics"},
        "config",
    )

    src = _section(
        raw,
        "source",
        {
            "base_url",
            "endpoints",
            "request_timeout_s",
            "poll_interval_s",
            "max_attempts",
            "backoff_base_s",
            "backoff_cap_s",
            "breaker",
        },
    )
    endpoints = _get(src, "endpoints", dict, "source")
    for required_endpoint in ("sessions", "laps", "position", "intervals", "pit"):
        if required_endpoint not in endpoints:
            raise ConfigError(f"source.endpoints is missing {required_endpoint!r}")
    breaker_raw = _get(src, "breaker", dict, "source")
    _reject_unknown(
        breaker_raw,
        {"failure_threshold", "reset_timeout_s", "half_open_max_calls"},
        "source.breaker",
    )
    breaker = BreakerConfig(
        failure_threshold=_get(breaker_raw, "failure_threshold", int, "source.breaker"),
        reset_timeout_s=_get(breaker_raw, "reset_timeout_s", float, "source.breaker"),
        half_open_max_calls=_get(breaker_raw, "half_open_max_calls", int, "source.breaker"),
    )
    source = SourceConfig(
        base_url=_get(src, "base_url", str, "source").rstrip("/"),
        endpoints=dict(endpoints),
        request_timeout_s=_get(src, "request_timeout_s", float, "source"),
        poll_interval_s=_get(src, "poll_interval_s", float, "source"),
        max_attempts=_get(src, "max_attempts", int, "source"),
        backoff_base_s=_get(src, "backoff_base_s", float, "source"),
        backoff_cap_s=_get(src, "backoff_cap_s", float, "source"),
        breaker=breaker,
    )
    if source.max_attempts < 1:
        raise ConfigError("source.max_attempts must be >= 1")

    rep = _section(raw, "replay", {"speed_factor", "manifest"})
    replay = ReplayConfig(
        speed_factor=_get(rep, "speed_factor", float, "replay"),
        manifest=Path(_get(rep, "manifest", str, "replay")),
    )
    if replay.speed_factor <= 0:
        raise ConfigError("replay.speed_factor must be > 0")

    st = _section(raw, "stream", {"window_size_s", "allowed_lateness_s", "partition_idle_timeout_s"})
    stream = StreamConfig(
        window_size_s=_get(st, "window_size_s", int, "stream"),
        allowed_lateness_s=_get(st, "allowed_lateness_s", int, "stream"),
        partition_idle_timeout_s=_get(st, "partition_idle_timeout_s", float, "stream"),
    )
    if stream.window_size_s <= 0:
        raise ConfigError("stream.window_size_s must be > 0")
    if stream.allowed_lateness_s < 0:
        raise ConfigError("stream.allowed_lateness_s must be >= 0")

    br = _section(
        raw,
        "broker",
        {"backend", "bootstrap_servers", "partitions", "consumer_group", "produce_timeout_s", "topics"},
    )
    topics = _get(br, "topics", dict, "broker")
    for required_topic in ("raw", "late", "dead_letter"):
        if required_topic not in topics:
            raise ConfigError(f"broker.topics is missing {required_topic!r}")
    backend = _get(br, "backend", str, "broker")
    if backend not in {"kafka", "inprocess"}:
        raise ConfigError(f"broker.backend must be kafka or inprocess, got {backend!r}")
    broker = BrokerConfig(
        backend=backend,
        bootstrap_servers=_get(br, "bootstrap_servers", str, "broker"),
        partitions=_get(br, "partitions", int, "broker"),
        consumer_group=_get(br, "consumer_group", str, "broker"),
        produce_timeout_s=_get(br, "produce_timeout_s", float, "broker"),
        topics=dict(topics),
    )
    if broker.partitions < 1:
        raise ConfigError("broker.partitions must be >= 1")

    sn = _section(raw, "sink", {"dsn_env", "batch_size", "statement_timeout_ms"})
    sink = SinkConfig(
        dsn_env=_get(sn, "dsn_env", str, "sink"),
        batch_size=_get(sn, "batch_size", int, "sink"),
        statement_timeout_ms=_get(sn, "statement_timeout_ms", int, "sink"),
    )
    if sink.batch_size < 1:
        raise ConfigError("sink.batch_size must be >= 1")

    ag = raw.get("aggregates")
    if not isinstance(ag, Mapping) or not isinstance(ag.get("enabled"), list):
        raise ConfigError("aggregates.enabled must be a list")
    _reject_unknown(ag, {"enabled"}, "aggregates")
    enabled = tuple(str(name) for name in ag["enabled"])
    if not enabled:
        raise ConfigError("aggregates.enabled must name at least one aggregate")

    me = _section(raw, "metrics", {"output_path"})
    metrics = MetricsConfig(output_path=Path(_get(me, "output_path", str, "metrics")))

    backend_override = os.environ.get("F1STREAM_BROKER_BACKEND")
    if backend_override:
        if backend_override not in {"kafka", "inprocess"}:
            raise ConfigError(
                f"F1STREAM_BROKER_BACKEND must be kafka or inprocess, got {backend_override!r}"
            )
        broker = BrokerConfig(
            backend=backend_override,
            bootstrap_servers=broker.bootstrap_servers,
            partitions=broker.partitions,
            consumer_group=broker.consumer_group,
            produce_timeout_s=broker.produce_timeout_s,
            topics=broker.topics,
        )

    return Config(
        source=source,
        replay=replay,
        stream=stream,
        broker=broker,
        sink=sink,
        aggregates=enabled,
        metrics=metrics,
        path=resolved,
    )


def dsn_from_env(sink: SinkConfig) -> str:
    """Read the DSN from the environment. Never from config, never logged."""
    dsn = os.environ.get(sink.dsn_env)
    if not dsn:
        raise ConfigError(
            f"environment variable {sink.dsn_env} is empty; export it with a Postgres DSN, "
            "for example postgresql://postgres:postgres@localhost:5432/f1stream"
        )
    return dsn
