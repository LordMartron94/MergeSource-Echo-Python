"""Immutable bound logging contexts; derive a context for each logical task."""

from __future__ import annotations

import sys
from collections.abc import Mapping
from types import MappingProxyType, TracebackType

from .errors import RuntimeStateError
from .models import FieldValue, Level, LogOutcome, validate_fields
from .runtime import System


class Context:
    """A system plus scalar fields and spans. bind()/span() leave the source alone."""

    def __init__(
        self,
        system: System,
        *,
        fields: Mapping[str, FieldValue] | None = None,
        spans: tuple[str, ...] = (),
        _truncated: bool = False,
    ) -> None:
        runtime = system._runtime
        limits = runtime.limits
        values = validate_fields(fields if fields is not None else {}, limits)
        bounded: dict[str, FieldValue] = {}
        truncated = _truncated or len(values) > limits.field_count or len(spans) > limits.span_count

        for key, value in values.items():
            if len(bounded) == limits.field_count:
                break

            if isinstance(value, str) and len(value) > limits.field_string_length:
                value = value[: limits.field_string_length]
                truncated = True

            bounded[key] = value

        bounded_spans: list[str] = []

        for span in spans[: limits.span_count]:
            if not isinstance(span, str):
                raise TypeError("Spans must be strings")

            if len(span) > limits.span_length:
                truncated = True

            bounded_spans.append(span[: limits.span_length])

        with runtime._condition:
            runtime._require_configurable()
            runtime._require_system(system)
            self._system = system
            self._fields = MappingProxyType(bounded)
            self._spans = tuple(bounded_spans)
            self._truncated = truncated
            self._closed = False
            system._contexts.add(self)

    @property
    def system(self) -> System:
        return self._system

    @property
    def fields(self) -> Mapping[str, FieldValue]:
        return self._fields

    @property
    def spans(self) -> tuple[str, ...]:
        return self._spans

    @property
    def closed(self) -> bool:
        with self.system._runtime._condition:
            return self._closed

    def _require_open(self) -> None:
        if self._closed:
            raise RuntimeStateError("The logging context is closed")

    def bind(self, fields: Mapping[str, FieldValue] | None = None, **values: FieldValue) -> Context:
        with self.system._runtime._condition:
            self._require_open()
            merged = dict(self.fields)
            merged.update(fields if fields is not None else {})
            merged.update(values)

            return Context(self.system, fields=merged, spans=self.spans, _truncated=self._truncated)

    def clone(self) -> Context:
        return self.bind()

    def without_fields(self, *keys: str) -> Context:
        with self.system._runtime._condition:
            self._require_open()
            fields = {key: value for key, value in self.fields.items() if key not in keys}

            return Context(self.system, fields=fields, spans=self.spans, _truncated=self._truncated)

    def span(self, name: str, **fields: FieldValue) -> Context:
        """Return a child context, usable as `with context.span('request') as log:`."""
        if not isinstance(name, str):
            raise TypeError("Span names must be strings")

        with self.system._runtime._condition:
            self._require_open()
            merged = dict(self.fields)
            merged.update(fields)

            return Context(self.system, fields=merged, spans=(*self.spans, name), _truncated=self._truncated)

    def close(self) -> None:
        with self.system._runtime._condition:
            self._closed = True

    def __enter__(self) -> Context:
        self._require_open()

        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def is_enabled_for(self, level: Level) -> bool:
        level = Level(level)
        runtime = self.system._runtime

        with runtime._condition:
            return runtime.running and not self._closed and level >= self.system._level

    def log(
        self,
        level: Level,
        message: object,
        *args: object,
        fields: Mapping[str, FieldValue] | None = None,
        exc_info: bool | tuple[type[BaseException], BaseException, TracebackType | None] = False,
        stacklevel: int = 1,
        origin: tuple[str, int, str] | None = None,
    ) -> LogOutcome:
        """Capture a record; interpolate %-style arguments only after level checks."""
        if type(stacklevel) is not int or stacklevel < 1:
            raise ValueError("stacklevel must be a positive integer")

        if origin is None:
            try:
                frame = sys._getframe(stacklevel)
            except ValueError:
                origin = ("?", 0, "")
            else:
                origin = (frame.f_code.co_filename, frame.f_lineno, frame.f_code.co_name)
                del frame

        return self.system._runtime._log(self, Level(level), message, args, fields, origin, exc_info)

    def trace(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.TRACE, message, *args, fields=fields, stacklevel=stacklevel + 1)

    def debug(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.DEBUG, message, *args, fields=fields, stacklevel=stacklevel + 1)

    def info(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.INFO, message, *args, fields=fields, stacklevel=stacklevel + 1)

    def notice(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.NOTICE, message, *args, fields=fields, stacklevel=stacklevel + 1)

    def warning(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.WARNING, message, *args, fields=fields, stacklevel=stacklevel + 1)

    def error(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.ERROR, message, *args, fields=fields, stacklevel=stacklevel + 1)

    def critical(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.CRITICAL, message, *args, fields=fields, stacklevel=stacklevel + 1)

    def exception(
        self, message: object, *args: object, fields: Mapping[str, FieldValue] | None = None, stacklevel: int = 1
    ) -> LogOutcome:
        return self.log(Level.ERROR, message, *args, fields=fields, exc_info=True, stacklevel=stacklevel + 1)
