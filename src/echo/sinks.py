"""Worker-side destinations and presentation for Echo records."""

from __future__ import annotations

import json
import re
import sys
import threading
import time
from abc import ABC, abstractmethod
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, TextIO
from uuid import uuid4

from .models import Filter, Level, Record

if TYPE_CHECKING:
    from .runtime import Runtime


def _precision(value: int) -> int:
    if type(value) is not int or value not in (0, 3, 6, 9):
        raise ValueError("precision must be 0, 3, 6, or 9 fractional second digits")

    return value


@dataclass(frozen=True)
class Color:
    escape: str = ""

    @classmethod
    def ansi(cls, code: int) -> Color:
        if type(code) is not int or code not in (*range(30, 38), *range(90, 98)):
            raise ValueError("ANSI foreground code must be 30–37 or 90–97")

        return cls(f"\x1b[{code}m")

    @classmethod
    def rgb(cls, red: int, green: int, blue: int) -> Color:
        if any(type(value) is not int or not 0 <= value <= 255 for value in (red, green, blue)):
            raise ValueError("RGB components must be integers between 0 and 255")

        return cls(f"\x1b[38;2;{red};{green};{blue}m")

    def apply(self, text: str) -> str:
        if not self.escape:
            return text

        return f"{self.escape}{text}\x1b[0m"


@dataclass(frozen=True)
class TerminalStyle:
    time: Color = Color()
    system: Color = Color()
    file: Color = Color()
    levels: Mapping[Level, Color] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "levels", MappingProxyType(dict(self.levels)))

    @classmethod
    def ansi(cls) -> TerminalStyle:
        codes = (90, 34, 32, 35, 93, 31, 91)
        levels = {level: Color.ansi(code) for level, code in zip(Level, codes, strict=True)}

        return cls(time=Color.ansi(90), system=Color.ansi(33), file=Color.ansi(36), levels=levels)

    @classmethod
    def rgb(cls) -> TerminalStyle:
        colors = (
            (128, 128, 128),
            (70, 130, 180),
            (46, 204, 113),
            (155, 89, 182),
            (241, 196, 15),
            (231, 76, 60),
            (255, 0, 0),
        )
        levels = {level: Color.rgb(*color) for level, color in zip(Level, colors, strict=True)}

        return cls(time=Color.rgb(100, 100, 100), system=Color.rgb(255, 165, 0), levels=levels)


def format_record(record: Record, *, precision: int = 3, style: TerminalStyle | None = None) -> str:
    """Render a record as one physical line, escaping embedded control characters."""
    precision = _precision(precision)
    style = style or TerminalStyle()
    seconds, nanoseconds = divmod(record.timestamp_ns, 1_000_000_000)
    timestamp = datetime.fromtimestamp(seconds).strftime("%Y-%m-%d %H:%M:%S")

    if precision:
        fraction = f"{nanoseconds:09d}"[:precision]
        timestamp = f"{timestamp}.{fraction}"

    def escaped(value: str) -> str:
        return json.dumps(value, ensure_ascii=False)[1:-1]

    parts = [
        style.time.apply(f"[{timestamp}]"),
        style.levels.get(record.level, Color()).apply(f"[{record.level.name:<8}]"),
        style.system.apply(f"[{escaped(record.system)}]"),
        style.file.apply(f"[{escaped(record.origin_file)}:{record.origin_line}]"),
    ]

    if record.spans:
        parts.append("[" + " > ".join(escaped(span) for span in record.spans) + "]")

    if record.fields:
        fields = [f"{escaped(key)}={json.dumps(value, ensure_ascii=False)}" for key, value in record.fields.items()]
        parts.append("{" + ", ".join(fields) + "}")

    parts.append("- " + escaped(record.message))

    return " ".join(parts) + "\n"


class Sink(ABC):
    """Subclass submit(), optionally flush()/close(); a runtime owns registered sinks."""

    def __init__(self, *, filter: Filter | None = None, enabled: bool = True) -> None:
        if filter is not None and not callable(filter):
            raise TypeError("filter must be callable or None")

        self._lock = threading.RLock()
        self._filter = filter
        self._enabled = bool(enabled)
        self._owner: Runtime | None = None
        self._closed = False

    @property
    def enabled(self) -> bool:
        with self._lock:
            return self._enabled

    @enabled.setter
    def enabled(self, value: bool) -> None:
        with self._lock:
            self._enabled = bool(value)

    @property
    def filter(self) -> Filter | None:
        with self._lock:
            return self._filter

    @filter.setter
    def filter(self, value: Filter | None) -> None:
        if value is not None and not callable(value):
            raise TypeError("filter must be callable or None")

        with self._lock:
            self._filter = value

    def _claim(self, runtime: Runtime) -> None:
        with self._lock:
            if self._owner is not None or self._closed:
                raise ValueError("A sink can be registered with only one runtime and cannot be reused")

            self._owner = runtime

    @abstractmethod
    def submit(self, record: Record) -> None:
        """Deliver a record, raising an exception on failure."""

    def flush(self) -> None:
        """Flush buffered output; this does not imply fsync()."""
        return None

    def close(self) -> None:
        """Release owned resources."""
        return None

    def _finish(self) -> None:
        with self._lock:
            if self._closed:
                return

            self._closed = True

        self.close()


class CallbackSink(Sink):
    def __init__(
        self,
        submit: Callable[[Record], None],
        *,
        flush: Callable[[], None] | None = None,
        close: Callable[[], None] | None = None,
        filter: Filter | None = None,
        enabled: bool = True,
    ) -> None:
        super().__init__(filter=filter, enabled=enabled)

        if not callable(submit):
            raise TypeError("submit must be callable")

        if any(callback is not None and not callable(callback) for callback in (flush, close)):
            raise TypeError("flush and close must be callable or None")

        self._submit_callback = submit
        self._flush_callback = flush
        self._close_callback = close

    def submit(self, record: Record) -> None:
        self._submit_callback(record)

    def flush(self) -> None:
        if self._flush_callback is not None:
            self._flush_callback()

    def close(self) -> None:
        if self._close_callback is not None:
            self._close_callback()


class TerminalSink(Sink):
    def __init__(
        self,
        stream: TextIO | None = None,
        *,
        precision: int = 3,
        style: TerminalStyle | None = None,
        filter: Filter | None = None,
        enabled: bool = True,
    ) -> None:
        super().__init__(filter=filter, enabled=enabled)

        self.stream = stream if stream is not None else sys.stderr
        self.precision = _precision(precision)
        self.style = style or TerminalStyle()

    def submit(self, record: Record) -> None:
        self.stream.write(format_record(record, precision=self.precision, style=self.style))

    def flush(self) -> None:
        self.stream.flush()


class FileSink(Sink):
    def __init__(
        self,
        path: str | Path,
        *,
        append: bool = True,
        precision: int = 3,
        flush_threshold: int = 50,
        filter: Filter | None = None,
        enabled: bool = True,
    ) -> None:
        super().__init__(filter=filter, enabled=enabled)

        if type(flush_threshold) is not int or flush_threshold <= 0:
            raise ValueError("flush_threshold must be a positive integer")

        self.path = Path(path)
        self.precision = _precision(precision)
        self.flush_threshold = flush_threshold
        self._unflushed = 0
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._stream = self.path.open("a" if append else "w", encoding="utf-8")

    def submit(self, record: Record) -> None:
        self._stream.write(format_record(record, precision=self.precision))
        self._unflushed += 1

        if self._unflushed >= self.flush_threshold:
            self.flush()

    def flush(self) -> None:
        self._stream.flush()
        self._unflushed = 0

    def close(self) -> None:
        self._stream.close()


class RotatingFileSink(FileSink):
    """Create one timestamped file per instance, retaining max_logs matching files."""

    def __init__(
        self,
        directory: str | Path,
        *,
        prefix: str = "echo",
        max_logs: int = 10,
        precision: int = 3,
        flush_threshold: int = 50,
        filter: Filter | None = None,
        enabled: bool = True,
    ) -> None:
        if not prefix or any(
            character not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for character in prefix
        ):
            raise ValueError("prefix must contain only ASCII letters, digits, underscores, and hyphens")

        if type(max_logs) is not int or max_logs < 0:
            raise ValueError("max_logs must be a nonnegative integer; zero disables retention")

        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        path = directory / f"{prefix}-{timestamp}-{time.time_ns():020d}-{uuid4().hex}.log"

        # Reserve a unique name even if two instances have the same timestamp.
        with path.open("x", encoding="utf-8"):
            pass

        try:
            super().__init__(
                path,
                precision=precision,
                flush_threshold=flush_threshold,
                filter=filter,
                enabled=enabled,
            )

            if max_logs:
                pattern = re.compile(rf"{re.escape(prefix)}-\d{{8}}T\d{{6}}-\d{{20}}-[0-9a-f]{{32}}\.log")
                paths = sorted(
                    candidate
                    for candidate in directory.iterdir()
                    if candidate != path
                    and candidate.is_file()
                    and not candidate.is_symlink()
                    and pattern.fullmatch(candidate.name)
                )

                remove_count = max(0, len(paths) - max_logs + 1)

                for old_path in paths[:remove_count]:
                    old_path.unlink(missing_ok=True)
        except BaseException:
            if hasattr(self, "_stream"):
                self._stream.close()

            path.unlink(missing_ok=True)
            raise
