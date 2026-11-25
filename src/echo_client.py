"""Compatibility imports for the original Echo Python draft. Prefer `import echo`."""

from echo import Context as EchoContext
from echo import Level as EchoLoggingSeverity
from echo import Runtime as EchoRuntime
from echo import System as EchoLoggingSystem

__all__ = [
    "EchoContext",
    "EchoLoggingSeverity",
    "EchoLoggingSystem",
    "EchoRuntime",
]
