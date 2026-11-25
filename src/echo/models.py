"""Values shared by Echo producers and sinks."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum, IntEnum
from types import MappingProxyType
from typing import TypeAlias

FieldValue: TypeAlias = str | int | float | bool | None


class Level(IntEnum):
    TRACE = 0
    DEBUG = 1
    INFO = 2
    NOTICE = 3
    WARNING = 4
    ERROR = 5
    CRITICAL = 6


class LevelPolicy(Enum):
    MOST_RESTRICTIVE = "most_restrictive"
    LEAST_RESTRICTIVE = "least_restrictive"
    OVERRIDE = "override"
    REVERT = "revert"
    LOCAL_ONLY = "local_only"


class QueuePolicy(Enum):
    BLOCK = "block"
    DROP_NEWEST = "drop_newest"


class LogOutcome(Enum):
    ECHOED = "echoed"
    ECHOED_TRUNCATED = "echoed_truncated"
    SILENCED_LEVEL = "silenced_level"
    SILENCED_DROPPED = "silenced_dropped"
    SILENCED_CLOSED = "silenced_closed"
    SILENCED_RECURSIVE = "silenced_recursive"

    @property
    def admitted(self) -> bool:
        return self in (LogOutcome.ECHOED, LogOutcome.ECHOED_TRUNCATED)


@dataclass(frozen=True)
class Limits:
    """Per-record character/count limits; Python strings remain valid Unicode."""

    message_length: int = 1024
    origin_file_length: int = 512
    system_label_length: int = 64
    span_length: int = 64
    span_count: int = 16
    field_key_length: int = 64
    field_string_length: int = 256
    field_count: int = 16

    def __post_init__(self) -> None:
        for name, value in vars(self).items():
            if type(value) is not int or value <= 0:
                raise ValueError(f"{name} must be a positive integer")


@dataclass(frozen=True)
class Record:
    level: Level
    message: str
    system: str
    timestamp_ns: int
    monotonic_ns: int
    origin_file: str
    origin_line: int
    origin_function: str = ""
    spans: tuple[str, ...] = ()
    fields: Mapping[str, FieldValue] = field(default_factory=dict)
    truncated: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "spans", tuple(self.spans))
        object.__setattr__(self, "fields", MappingProxyType(dict(self.fields)))

    @property
    def timestamp(self) -> datetime:
        """Timezone-aware UTC time; timestamp_ns retains nanosecond precision."""
        seconds, nanoseconds = divmod(self.timestamp_ns, 1_000_000_000)

        return datetime.fromtimestamp(seconds, timezone.utc).replace(microsecond=nanoseconds // 1000)


Filter: TypeAlias = Callable[[Record], bool]


@dataclass(frozen=True)
class Statistics:
    attempted_count: int = 0
    admitted_count: int = 0
    level_silenced_count: int = 0
    filtered_count: int = 0
    sink_filtered_count: int = 0
    dropped_count: int = 0
    recursive_count: int = 0
    truncated_count: int = 0
    sink_failure_count: int = 0
    closed_count: int = 0
    filter_failure_count: int = 0


def validate_fields(fields: Mapping[str, FieldValue], limits: Limits) -> dict[str, FieldValue]:
    """Copy scalar fields so producer-owned mutable containers never reach a sink."""
    result: dict[str, FieldValue] = {}

    for key, value in fields.items():
        if not isinstance(key, str) or not key:
            raise ValueError("Field keys must be nonempty strings")

        if len(key) > limits.field_key_length:
            raise ValueError(f"Field key exceeds {limits.field_key_length} characters: {key!r}")

        if value is not None and type(value) not in (str, int, float, bool):
            raise TypeError(f"Field {key!r} must contain a string, number, boolean, or None")

        result[key] = value

    return result
