# Echo

A Python port of the [Echo C library](https://github.com/LordMartron94/MergeSource-Echo).
Echo captures structured log records on producer threads and sends them through a
bounded queue to one worker. Filters, presentation, and sink I/O run on that worker.
Requires Python 3.10 or newer, with no runtime dependencies.

## Quick start

Install this directory with `pip install -e .`, or run `uv sync` for local development.

```python
from echo import Level, RotatingFileSink, Runtime, TerminalSink, TerminalStyle

runtime = Runtime(
    sinks=[
        TerminalSink(style=TerminalStyle.ansi()),
        RotatingFileSink("logs", prefix="application", max_logs=5),
    ],
    queue_capacity=256,
)

application = runtime.system("application", level=Level.INFO)

with runtime, application.context(service="api") as log:
    log.info("Starting on port %d", 8080)

    with log.span("request", request_id="abc123") as request:
        request.notice("Request accepted")
        request.info("Request finished", fields={"status": 200})

    runtime.flush()

print(runtime.statistics.admitted_count)
```

Register sinks before starting the runtime. Entering `with runtime:` starts it;
exiting stops admission, drains accepted records, flushes and closes its sinks,
and joins the worker. Explicit `start()`, `flush()`, and `close()` are available.
`close()` is idempotent, including its error result. A runtime cannot be restarted.
Always close it: the background worker is a daemon, so process termination alone
does not guarantee that queued records reach their destinations.

## Python API

`Runtime` owns the queue, systems, sinks, statistics, and worker. `System` is a
node in the level-control hierarchy. `Context` is a logging handle with immutable
fields and spans. `Record` and `Statistics` are frozen dataclasses; record fields
are read-only mappings containing scalar values.

```python
from echo import Level, LevelPolicy, Runtime

runtime = Runtime()
application = runtime.system("application")
database = application.child("database")

application.set_level(Level.WARNING)
database.set_level(Level.DEBUG, LevelPolicy.LOCAL_ONLY)

with runtime, database.context(component="storage") as log:
    request = log.bind(request_id="abc123")
    request.debug("Reading key %s", "user:42")
```

The levels are `TRACE`, `DEBUG`, `INFO`, `NOTICE`, `WARNING`, `ERROR`, and
`CRITICAL`. Context methods have matching lowercase names. `log.exception()`
adds the current exception traceback at error level. `log.log(level, ...)` also
accepts `exc_info`, `stacklevel`, and explicit `origin=(file, line, function)`.
Messages use Python logging's `%` interpolation: `log.info("item %s", item)`.
Suppressed messages are not converted to strings or interpolated. Formatting
errors are ordinary Python exceptions and do not stop the worker.

`bind()` and `span()` return independent contexts; they do not change the original.
Use a derived context per thread or async task. A span context can itself be used
in a `with` statement; leaving it closes that context, even after an exception.
`clone()` copies a context and `without_fields(*keys)` derives one without selected
fields. Per-call fields override bound fields with the same key. Values can be
strings, integers, floats, booleans, or `None`; mutable containers are rejected.

Systems are identified by object identity, so duplicate sibling names are allowed.
Level policies walk parent links and cannot accidentally affect a same-named
sibling. Names must be nonempty and cannot contain `.`. Children start at `TRACE`
unless a level is specified; parent changes affect descendants registered at the
time of the change.

| Level policy | Effect on the system and its existing descendants |
| --- | --- |
| `OVERRIDE` | Replace each level |
| `MOST_RESTRICTIVE` | Keep the higher of the current and requested level |
| `LEAST_RESTRICTIVE` | Keep the lower of the two levels |
| `REVERT` | Restore each node's level before its last non-revert change |
| `LOCAL_ONLY` | Replace only this node's level |

`system.unregister()` requires its contexts to be closed or garbage collected.
Its children move to its parent for subsequent level changes; their display
labels stay unchanged. Python garbage collection replaces C's explicit destroy
functions, while context managers provide deterministic resource cleanup.

## Sinks and filters

- `TerminalSink(stream=..., precision=3, style=...)` writes to a borrowed stream,
  defaulting to stderr. It never closes that stream. Styles support plain text,
  `TerminalStyle.ansi()`, `TerminalStyle.rgb()`, and custom `Color` values.
- `FileSink(path, append=True, flush_threshold=50)` writes UTF-8 text, creates
  parent directories, and owns its file.
- `RotatingFileSink(directory, prefix="echo", max_logs=10)` creates a uniquely
  named timestamped file per instance. Retention includes the new file and
  only matches this sink's filename format and prefix. `max_logs=0` disables
  retention. Rotation is per run, not based on file size, and does not coordinate
  retention between processes sharing a directory.
- `CallbackSink(submit, flush=..., close=..., filter=...)` wraps Python functions.
  A plain callable passed to `runtime.add_sink()` is wrapped automatically.
  You can also subclass `Sink` and implement `submit(record)`, with optional
  `flush()` and `close()` methods.

Timestamp precision is 0, 3, 6, or 9 fractional digits. Records retain wall-clock
and monotonic nanoseconds, plus source filename, line, and function. Text sinks
escape embedded control characters to keep each record on one physical line.
Custom sinks receive the original captured message and structured values.

```python
from echo import CallbackSink, Level, Runtime

records = []
sink = CallbackSink(records.append, filter=lambda record: record.level >= Level.WARNING)
runtime = Runtime(sinks=[sink], filter=lambda record: record.fields.get("private") is not True)

with runtime:
    log = runtime.system("example").context()
    log.warning("Retained")
    runtime.flush()

    sink.enabled = False
    log.error("No longer dispatched to this sink")
```

Runtime filters run before sink filters. Filters and `sink.enabled` can be changed
while running and apply at dispatch time. Flush includes disabled sinks so data
written before disabling one is still flushed. Critical records trigger a worker-side
flush after dispatch. `flush()` is the explicit synchronization point; it waits
for records admitted before its FIFO barrier and does not imply durable `fsync`.

A registered sink belongs to one runtime and is closed once. Submit, flush,
filter, and close callbacks run serially on its worker, without the runtime lock
held. Closing a runtime that was never started releases its sinks on the caller's
thread. Callbacks must return promptly enough for shutdown to finish. Recursive
logging into the same runtime is silenced; calling its `flush()` or `close()` from
callbacks or message formatting raises `RuntimeStateError` instead of deadlocking.

Callback exceptions do not prevent delivery to the other sinks. The next flush
or close raises `SinkError`; its `failures` tuple contains each failing sink,
operation, and original exception. Repeated failures of the same callback are
represented once per barrier, keeping retained errors bounded, while statistics
count every failure. A reported failure is cleared at its barrier. Unexpected
worker termination wakes waiting operations and is reported as `RuntimeStateError`.
Application exceptions raised inside a runtime context manager remain the primary
exception if cleanup also fails.

## Backpressure, bounds, and outcomes

`QueuePolicy.BLOCK` is the default. `QueuePolicy.DROP_NEWEST` drops records at
warning level or below when the queue is full. Error and critical records always
wait for space. Every logging method returns a `LogOutcome` describing admission,
truncation, level suppression, queue dropping, a closed context/runtime, or
recursion. Its `.admitted` property indicates whether a record entered the queue;
worker-side filtering and delivery happen afterward.

`Limits` controls retained message, origin-file, field, and span sizes. Defaults
are 1024 message characters, 512 filename characters, 64 system-label characters,
16 spans of 64 characters, and 16 fields with 64-character keys and 256-character
string values. Excess message/string/span content is truncated; excess fields or
spans are omitted. The outcome, record, and statistics expose truncation. Invalid
field keys, field types, and system labels raise errors instead of silently
renaming identifiers. Limits count Unicode characters, not C bytes; Python uses
normal allocation and arbitrary-precision integers.

`runtime.statistics` is a consistent immutable snapshot with attempted, admitted,
level-silenced, filtered, sink-filtered, dropped, recursive, truncated,
sink-failure, closed, and filter-failure counters. Attempts rejected because the
runtime or context is closed are counted too.

## Standard Python logging

```python
import logging

from echo import EchoHandler, Runtime, TerminalSink

with Runtime(sinks=[TerminalSink()]) as runtime:
    context = runtime.system("python").context()
    logger = logging.getLogger("my_application")
    handler = EchoHandler(context)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)

    try:
        logger.info("Hello %s", "world", extra={"echo_fields": {"request_id": "abc123"}})
    finally:
        logger.removeHandler(handler)
        handler.close()
```

`EchoHandler` preserves the standard record's call site and exception formatting,
and adds its logger name as a field. It maps standard logging levels to Echo's
levels (custom levels 5 and 25 map to trace and notice). It does not install
global handlers, exception hooks, or C-specific Nexus callbacks. Closing a handler
does not close the runtime. The original draft's `echo_client` module re-exports
the class names `EchoRuntime`, `EchoLoggingSystem`, `EchoLoggingSeverity`, and
`EchoContext`; the functional API is the `echo` package shown above.

## Development

```sh
uv sync
uv run python -m unittest discover -s tests -v
```

The tests exercise lifecycle and worker failures, concurrent producers and close,
queue saturation, hierarchical policies and duplicate identities, bound contexts,
async task isolation, fields and spans, filters, recursion, provenance, exception
reporting, file retention, and the standard logging bridge. The package includes
`py.typed` for editor and type-checker support.

--- 

Built by Mr.Hoorn

Contact: md.career@protonmail.com / office@mrhoorn.com
