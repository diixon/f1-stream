"""Declared schemas for every event type, validated on ingest.

Why this exists: OpenF1 payloads are schemaless JSON. A field that silently
disappears turns into a NULL three joins downstream, and a field that changes
type turns into a string comparison against a float. Each event type below
declares its fields, types, ranges and the business key that makes it unique.
Ingest validates against that declaration; a violation is a `SchemaError`
carrying the field, the reason and what arrived, and the event goes to the
dead-letter topic instead of into a window.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping

LAPPED_PATTERN = re.compile(r"^\+(\d+) LAPS?$")

TIMESTAMP_KINDS = {"timestamp"}


class SchemaError(Exception):
    """An event does not match its declared schema."""

    def __init__(self, event_type: str, field_name: str, reason: str, got: Any) -> None:
        self.event_type = event_type
        self.field_name = field_name
        self.reason = reason
        self.got = got
        super().__init__(f"{event_type}.{field_name}: {reason} (got {got!r})")

    def as_dict(self) -> dict[str, str]:
        return {
            "event_type": self.event_type,
            "field": self.field_name,
            "reason": self.reason,
            "got": repr(self.got)[:200],
        }


@dataclass(frozen=True)
class Field:
    name: str
    kind: str
    required: bool = True
    minimum: float | None = None
    maximum: float | None = None


@dataclass(frozen=True)
class ValidatedEvent:
    event_type: str
    schema_version: str
    schema_fingerprint: str
    event_id: str
    event_time: datetime
    session_key: int
    driver_number: int
    partition_key: str
    payload: Mapping[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_type": self.event_type,
            "schema_version": self.schema_version,
            "schema_fingerprint": self.schema_fingerprint,
            "event_id": self.event_id,
            "event_time": self.event_time.isoformat(),
            "session_key": self.session_key,
            "driver_number": self.driver_number,
            "payload": dict(self.payload),
        }


def _check_number(event_type: str, spec: Field, value: Any, integer: bool) -> int | float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SchemaError(event_type, spec.name, f"expected {'int' if integer else 'number'}", value)
    if integer and float(value) != int(value):
        raise SchemaError(event_type, spec.name, "expected whole number", value)
    number = int(value) if integer else float(value)
    if spec.minimum is not None and number < spec.minimum:
        raise SchemaError(event_type, spec.name, f"below minimum {spec.minimum}", value)
    if spec.maximum is not None and number > spec.maximum:
        raise SchemaError(event_type, spec.name, f"above maximum {spec.maximum}", value)
    return number


def _parse_timestamp(event_type: str, spec: Field, value: Any) -> datetime:
    if not isinstance(value, str):
        raise SchemaError(event_type, spec.name, "expected ISO-8601 timestamp string", value)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise SchemaError(event_type, spec.name, f"not ISO-8601: {exc}", value) from exc
    if parsed.tzinfo is None:
        raise SchemaError(
            event_type, spec.name, "timestamp has no timezone; event time would be ambiguous", value
        )
    return parsed.astimezone(timezone.utc)


def _parse_gap_or_lapped(event_type: str, spec: Field, value: Any) -> tuple[float | None, int]:
    """OpenF1 reports gaps as seconds, as null, or as the literal '+1 LAP'.

    The union is declared, not guessed: seconds stay a number, the lapped
    marker becomes an explicit laps_down count, and anything else is a schema
    error rather than a NULL that reads as zero.
    """
    if value is None:
        return None, 0
    if isinstance(value, bool):
        raise SchemaError(event_type, spec.name, "expected seconds, null or '+N LAP'", value)
    if isinstance(value, (int, float)):
        if spec.minimum is not None and float(value) < spec.minimum:
            raise SchemaError(event_type, spec.name, f"below minimum {spec.minimum}", value)
        if spec.maximum is not None and float(value) > spec.maximum:
            raise SchemaError(event_type, spec.name, f"above maximum {spec.maximum}", value)
        return float(value), 0
    if isinstance(value, str):
        match = LAPPED_PATTERN.match(value.strip())
        if match:
            return None, int(match.group(1))
    raise SchemaError(event_type, spec.name, "expected seconds, null or '+N LAP'", value)


@dataclass(frozen=True)
class EventSchema:
    event_type: str
    version: str
    time_field: str
    natural_key_fields: tuple[str, ...]
    fields: tuple[Field, ...] = field(default_factory=tuple)

    def _field(self, name: str) -> Field:
        for spec in self.fields:
            if spec.name == name:
                return spec
        raise KeyError(f"{self.event_type} has no field {name}")

    @property
    def fingerprint(self) -> str:
        canonical = json.dumps(
            [
                {"name": f.name, "kind": f.kind, "required": f.required, "min": f.minimum, "max": f.maximum}
                for f in self.fields
            ],
            sort_keys=True,
        )
        return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]

    def event_id(self, payload: Mapping[str, Any]) -> str:
        parts = [self.event_type, self.version]
        parts.extend(str(payload[name]) for name in self.natural_key_fields)
        return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()[:32]

    def validate(self, payload: Mapping[str, Any]) -> ValidatedEvent:
        if not isinstance(payload, Mapping):
            raise SchemaError(self.event_type, "<payload>", "expected an object", type(payload).__name__)

        normalised: dict[str, Any] = {}
        for spec in self.fields:
            if spec.name not in payload or payload[spec.name] is None:
                if spec.required:
                    raise SchemaError(self.event_type, spec.name, "missing_required_field", None)
                normalised[spec.name] = None
                continue
            value = payload[spec.name]
            if spec.kind == "int":
                normalised[spec.name] = _check_number(self.event_type, spec, value, integer=True)
            elif spec.kind == "float":
                normalised[spec.name] = _check_number(self.event_type, spec, value, integer=False)
            elif spec.kind == "bool":
                if not isinstance(value, bool):
                    raise SchemaError(self.event_type, spec.name, "expected bool", value)
                normalised[spec.name] = value
            elif spec.kind == "str":
                if not isinstance(value, str):
                    raise SchemaError(self.event_type, spec.name, "expected string", value)
                normalised[spec.name] = value
            elif spec.kind == "timestamp":
                normalised[spec.name] = _parse_timestamp(self.event_type, spec, value)
            elif spec.kind == "gap_or_lapped":
                seconds, laps_down = _parse_gap_or_lapped(self.event_type, spec, value)
                normalised[f"{spec.name}_s"] = seconds
                normalised[f"{spec.name}_laps_down"] = laps_down
            else:  # pragma: no cover - guarded at construction
                raise SchemaError(self.event_type, spec.name, f"unknown kind {spec.kind}", value)

        event_time = normalised[self.time_field]
        if not isinstance(event_time, datetime):
            raise SchemaError(self.event_type, self.time_field, "time field did not parse", event_time)

        session_key = int(normalised["session_key"])
        driver_number = int(normalised["driver_number"])
        natural_payload = {name: payload[name] for name in self.natural_key_fields}
        return ValidatedEvent(
            event_type=self.event_type,
            schema_version=self.version,
            schema_fingerprint=self.fingerprint,
            event_id=self.event_id(natural_payload),
            event_time=event_time,
            session_key=session_key,
            driver_number=driver_number,
            partition_key=str(driver_number),
            payload=normalised,
        )


LAP = EventSchema(
    event_type="lap",
    version="1",
    time_field="date_start",
    natural_key_fields=("session_key", "driver_number", "lap_number"),
    fields=(
        Field("session_key", "int", minimum=1),
        Field("driver_number", "int", minimum=1, maximum=99),
        Field("meeting_key", "int", minimum=1),
        Field("lap_number", "int", minimum=1, maximum=200),
        Field("date_start", "timestamp"),
        Field("lap_duration", "float", minimum=20.0, maximum=900.0),
        Field("duration_sector_1", "float", required=False, minimum=0.0, maximum=300.0),
        Field("duration_sector_2", "float", required=False, minimum=0.0, maximum=300.0),
        Field("duration_sector_3", "float", required=False, minimum=0.0, maximum=300.0),
        Field("st_speed", "int", required=False, minimum=0, maximum=400),
        Field("is_pit_out_lap", "bool"),
    ),
)

POSITION = EventSchema(
    event_type="position",
    version="1",
    time_field="date",
    natural_key_fields=("session_key", "driver_number", "date"),
    fields=(
        Field("session_key", "int", minimum=1),
        Field("driver_number", "int", minimum=1, maximum=99),
        Field("meeting_key", "int", minimum=1),
        Field("date", "timestamp"),
        Field("position", "int", minimum=1, maximum=99),
    ),
)

INTERVAL = EventSchema(
    event_type="interval",
    version="1",
    time_field="date",
    natural_key_fields=("session_key", "driver_number", "date"),
    fields=(
        Field("session_key", "int", minimum=1),
        Field("driver_number", "int", minimum=1, maximum=99),
        Field("meeting_key", "int", minimum=1),
        Field("date", "timestamp"),
        Field("interval", "float", required=False, minimum=0.0, maximum=600.0),
        Field("gap_to_leader", "gap_or_lapped", required=False, minimum=0.0, maximum=600.0),
    ),
)

PIT = EventSchema(
    event_type="pit",
    version="1",
    time_field="date",
    natural_key_fields=("session_key", "driver_number", "lap_number", "date"),
    fields=(
        Field("session_key", "int", minimum=1),
        Field("driver_number", "int", minimum=1, maximum=99),
        Field("meeting_key", "int", minimum=1),
        Field("date", "timestamp"),
        Field("lap_number", "int", minimum=1, maximum=200),
        Field("pit_duration", "float", minimum=0.0, maximum=600.0),
        Field("lane_duration", "float", required=False, minimum=0.0, maximum=600.0),
        Field("stop_duration", "float", required=False, minimum=0.0, maximum=600.0),
    ),
)

SCHEMAS: dict[str, EventSchema] = {
    schema.event_type: schema for schema in (LAP, POSITION, INTERVAL, PIT)
}

# Which payload key in a recorded fixture maps to which declared schema.
FIXTURE_SOURCES: dict[str, str] = {
    "laps": "lap",
    "position": "position",
    "intervals": "interval",
    "pit": "pit",
}


def schema_for(event_type: str) -> EventSchema:
    try:
        return SCHEMAS[event_type]
    except KeyError as exc:
        raise KeyError(
            f"no declared schema for event type {event_type!r}; declared: {sorted(SCHEMAS)}"
        ) from exc
