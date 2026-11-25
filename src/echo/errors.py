"""Exceptions raised by Echo configuration and synchronization operations."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .sinks import Sink


class EchoError(Exception):
    """Base class for Echo runtime errors."""


class RuntimeStateError(EchoError):
    """An operation is incompatible with the runtime's lifecycle."""


class SystemInUseError(EchoError):
    """A system still has an open logging context."""


@dataclass(frozen=True)
class CallbackFailure:
    sink: Sink | None
    operation: str
    exception: Exception


class SinkError(EchoError):
    """Callback failures collected by a flush or close barrier."""

    def __init__(self, failures: tuple[CallbackFailure, ...]) -> None:
        self.failures = failures
        first = failures[0]

        super().__init__(f"{len(failures)} Echo callback failure(s); {first.operation}: {first.exception}")
        self.__cause__ = first.exception
