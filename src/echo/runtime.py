"""Bounded asynchronous logging, hierarchical systems, and graceful shutdown."""

from __future__ import annotations

import sys
import threading
import time
import traceback
import weakref
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from dataclasses import fields as dataclass_fields
from functools import partial
from types import TracebackType
from typing import TYPE_CHECKING

from .errors import CallbackFailure, EchoError, RuntimeStateError, SinkError, SystemInUseError
from .models import (
    FieldValue,
    Filter,
    Level,
    LevelPolicy,
    Limits,
    LogOutcome,
    QueuePolicy,
    Record,
    Statistics,
    validate_fields,
)
from .sinks import CallbackSink, Sink

if TYPE_CHECKING:
    from .context import Context


@dataclass
class _Barrier:
    shutdown: bool = False
    done: threading.Event = field(default_factory=threading.Event)
    error: EchoError | None = None


class System:
    """An identity-based node; duplicate sibling labels are deliberately allowed."""

    def __init__(self, runtime: Runtime, name: str, parent: System | None, level: Level) -> None:
        self._runtime = runtime
        self._parent = parent
        self._label = f"{parent.label}.{name}" if parent is not None else name
        self._level = level
        self._previous_level = level
        self._contexts: weakref.WeakSet[Context] = weakref.WeakSet()

    @property
    def label(self) -> str:
        return self._label

    @property
    def parent(self) -> System | None:
        with self._runtime._condition:
            return self._parent

    @property
    def level(self) -> Level:
        with self._runtime._condition:
            return self._level

    @level.setter
    def level(self, value: Level) -> None:
        self.set_level(value)

    def set_level(self, level: Level, policy: LevelPolicy = LevelPolicy.OVERRIDE) -> None:
        level = Level(level)
        policy = LevelPolicy(policy)
        runtime = self._runtime

        with runtime._condition:
            runtime._require_configurable()
            runtime._require_system(self)

            for system in runtime._systems:
                current: System | None = system

                while current is not None and current is not self:
                    current = current._parent

                if current is None or (policy is LevelPolicy.LOCAL_ONLY and system is not self):
                    continue

                if policy is LevelPolicy.REVERT:
                    system._level = system._previous_level
                    continue

                system._previous_level = system._level

                if policy is LevelPolicy.MOST_RESTRICTIVE:
                    system._level = max(system._level, level)
                elif policy is LevelPolicy.LEAST_RESTRICTIVE:
                    system._level = min(system._level, level)
                else:
                    system._level = level

    def child(self, name: str, *, level: Level = Level.TRACE) -> System:
        return self._runtime.system(name, parent=self, level=level)

    def context(self, **fields: FieldValue) -> Context:
        from .context import Context

        return Context(self, fields=fields)

    def unregister(self) -> None:
        self._runtime.unregister_system(self)


class Runtime:
    """Own one worker, a bounded queue, system identities, and registered sinks."""

    def __init__(
        self,
        *,
        sinks: Iterable[Sink | Callable[[Record], None]] = (),
        queue_capacity: int = 256,
        saturation_policy: QueuePolicy = QueuePolicy.BLOCK,
        limits: Limits | None = None,
        filter: Filter | None = None,
    ) -> None:
        if type(queue_capacity) is not int or queue_capacity <= 0:
            raise ValueError("queue_capacity must be a positive integer")

        if filter is not None and not callable(filter):
            raise TypeError("filter must be callable or None")

        self._capacity = queue_capacity
        self._policy = QueuePolicy(saturation_policy)
        self._limits = limits or Limits()
        self._condition = threading.Condition(threading.RLock())
        self._queue: deque[Record | _Barrier] = deque()
        self._sinks: list[Sink] = []
        self._systems: set[System] = set()
        self._filter = filter
        self._state = "new"
        self._active_operations = 0
        self._worker: threading.Thread | None = None
        self._worker_failure: BaseException | None = None
        self._close_error: EchoError | None = None
        self._producing = threading.local()
        self._counts = {item.name: 0 for item in dataclass_fields(Statistics)}
        self._pending_failures: dict[tuple[Sink | None, str], CallbackFailure] = {}

        for sink in sinks:
            self.add_sink(sink)

    @property
    def limits(self) -> Limits:
        return self._limits

    @property
    def statistics(self) -> Statistics:
        with self._condition:
            return Statistics(**self._counts)

    @property
    def running(self) -> bool:
        with self._condition:
            return self._state == "running" and self._worker_failure is None

    @property
    def closed(self) -> bool:
        with self._condition:
            return self._state == "closed"

    @property
    def filter(self) -> Filter | None:
        with self._condition:
            return self._filter

    @filter.setter
    def filter(self, value: Filter | None) -> None:
        if value is not None and not callable(value):
            raise TypeError("filter must be callable or None")

        with self._condition:
            self._require_configurable()
            self._filter = value

    def _require_configurable(self) -> None:
        if self._state not in ("new", "running") or self._worker_failure is not None:
            raise RuntimeStateError("The runtime is closing, closed, or its worker has failed")

    def _require_system(self, system: System) -> None:
        if system not in self._systems:
            raise ValueError("The system is not registered with this runtime")

    def system(self, name: str, *, parent: System | None = None, level: Level = Level.TRACE) -> System:
        if not isinstance(name, str) or not name or "." in name:
            raise ValueError("System names must be nonempty strings without '.'")

        level = Level(level)

        with self._condition:
            self._require_configurable()

            if parent is not None:
                self._require_system(parent)

            system = System(self, name, parent, level)

            if len(system.label) > self._limits.system_label_length:
                raise ValueError(f"Joined system label exceeds {self._limits.system_label_length} characters")

            self._systems.add(system)

            return system

    def unregister_system(self, system: System) -> None:
        with self._condition:
            self._require_configurable()
            self._require_system(system)

            if any(not context.closed for context in system._contexts):
                raise SystemInUseError(f"System {system.label!r} still has open contexts")

            for child in self._systems:
                if child._parent is system:
                    child._parent = system._parent

            self._systems.remove(system)

    def add_sink(self, sink: Sink | Callable[[Record], None]) -> Sink:
        if not isinstance(sink, Sink):
            sink = CallbackSink(sink)

        with self._condition:
            if self._state != "new":
                raise RuntimeStateError("Register sinks before starting the runtime")

            sink._claim(self)
            self._sinks.append(sink)

        return sink

    def start(self) -> Runtime:
        with self._condition:
            if self._state != "new":
                raise RuntimeStateError("A runtime can be started only once")

            worker = threading.Thread(target=self._run, name="echo-worker", daemon=True)
            self._worker = worker
            self._state = "running"

            try:
                worker.start()
            except BaseException:
                self._state = "new"
                self._worker = None
                raise

        return self

    def __enter__(self) -> Runtime:
        return self.start()

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            self.close()
        except EchoError as cleanup_error:
            if exc is not None:
                raise exc.with_traceback(tb) from cleanup_error

            raise

    def _check_wait_allowed(self) -> None:
        if threading.current_thread() is self._worker or getattr(self._producing, "active", False):
            raise RuntimeStateError(
                "flush() and close() cannot run inside this runtime's callbacks or message formatting"
            )

    def _put(self, item: Record | _Barrier, *, drop: bool = False) -> bool:
        """Called with the condition held; waits release it so the worker can drain."""
        while len(self._queue) >= self._capacity:
            if self._worker_failure is not None:
                raise RuntimeStateError("Echo's worker has failed") from self._worker_failure

            if drop:
                return False

            self._condition.wait()

        if self._worker_failure is not None:
            raise RuntimeStateError("Echo's worker has failed") from self._worker_failure

        self._queue.append(item)
        self._condition.notify_all()

        return True

    def flush(self) -> None:
        """Wait for a FIFO barrier and flush every sink, including disabled ones."""
        self._check_wait_allowed()
        barrier = _Barrier()

        with self._condition:
            if self._state != "running":
                raise RuntimeStateError("flush() requires a running runtime")

            self._active_operations += 1

            try:
                self._put(barrier)
            finally:
                self._active_operations -= 1
                self._condition.notify_all()

        barrier.done.wait()

        if barrier.error is not None:
            raise barrier.error

    def close(self) -> None:
        """Stop admission, drain accepted records, release sinks, and join once."""
        self._check_wait_allowed()
        barrier = _Barrier(shutdown=True)

        with self._condition:
            while self._state == "closing":
                self._condition.wait()

            if self._state == "closed":
                if self._close_error is not None:
                    raise self._close_error

                return

            self._state = "closing"

            while self._active_operations:
                self._condition.wait()

            worker = self._worker

            if worker is not None and self._worker_failure is None:
                try:
                    self._put(barrier)
                except RuntimeStateError:
                    if self._worker_failure is None:
                        raise

        if worker is None:
            self._flush_sinks()
            self._close_sinks()
            barrier.error = self._take_error()
        else:
            worker.join()

            if self._worker_failure is not None:
                barrier.error = self._worker_error()

        with self._condition:
            self._close_error = barrier.error
            self._state = "closed"
            self._condition.notify_all()

        if barrier.error is not None:
            raise barrier.error

    def _count(self, name: str) -> None:
        with self._condition:
            self._counts[name] += 1

    def _log(
        self,
        context: Context,
        level: Level,
        message: object,
        args: tuple[object, ...],
        fields: Mapping[str, FieldValue] | None,
        origin: tuple[str, int, str],
        exc_info: bool | tuple[type[BaseException], BaseException, TracebackType | None],
    ) -> LogOutcome:
        with self._condition:
            self._counts["attempted_count"] += 1

            if threading.current_thread() is self._worker or getattr(self._producing, "active", False):
                self._counts["recursive_count"] += 1

                return LogOutcome.SILENCED_RECURSIVE

            if self._state != "running" or self._worker_failure is not None or context._closed:
                self._counts["closed_count"] += 1

                return LogOutcome.SILENCED_CLOSED

            if level < context.system._level:
                self._counts["level_silenced_count"] += 1

                return LogOutcome.SILENCED_LEVEL

            self._active_operations += 1
            label = context.system.label

        self._producing.active = True

        try:
            timestamp_ns = time.time_ns()
            monotonic_ns = time.monotonic_ns()
            text = str(message)

            if args:
                text = text % args

            if exc_info:
                info = sys.exc_info() if exc_info is True else exc_info

                if info[0] is not None:
                    text += "\n" + "".join(traceback.format_exception(*info)).rstrip()

            merged = dict(context.fields)
            merged.update(validate_fields(fields if fields is not None else {}, self._limits))
            bounded: dict[str, FieldValue] = {}
            truncated = context._truncated or len(merged) > self._limits.field_count

            for key, value in merged.items():
                if len(bounded) == self._limits.field_count:
                    break

                if isinstance(value, str) and len(value) > self._limits.field_string_length:
                    value = value[: self._limits.field_string_length]
                    truncated = True

                bounded[key] = value

            filename, line, function = origin
            truncated = (
                truncated or len(text) > self._limits.message_length or len(filename) > self._limits.origin_file_length
            )
            record = Record(
                level=level,
                message=text[: self._limits.message_length],
                system=label,
                timestamp_ns=timestamp_ns,
                monotonic_ns=monotonic_ns,
                origin_file=filename[: self._limits.origin_file_length],
                origin_line=line,
                origin_function=function,
                spans=context.spans,
                fields=bounded,
                truncated=truncated,
            )

            with self._condition:
                drop = self._policy is QueuePolicy.DROP_NEWEST and level < Level.ERROR

                if not self._put(record, drop=drop):
                    self._counts["dropped_count"] += 1

                    return LogOutcome.SILENCED_DROPPED

                self._counts["admitted_count"] += 1

                if truncated:
                    self._counts["truncated_count"] += 1

            return LogOutcome.ECHOED_TRUNCATED if truncated else LogOutcome.ECHOED
        finally:
            self._producing.active = False

            with self._condition:
                self._active_operations -= 1
                self._condition.notify_all()

    def _remember_failure(self, sink: Sink | None, operation: str, exception: Exception) -> None:
        counter = "filter_failure_count" if operation == "filter" else "sink_failure_count"
        self._count(counter)
        failure = CallbackFailure(sink, operation, exception)
        self._pending_failures.setdefault((sink, operation), failure)

    def _call(self, sink: Sink, operation: str, callback: Callable[[], None]) -> None:
        previous = getattr(self._producing, "active", False)
        self._producing.active = True

        try:
            callback()
        except Exception as error:
            self._remember_failure(sink, operation, error)
        finally:
            self._producing.active = previous

    def _accepts(self, filter: Filter | None, record: Record, sink: Sink | None = None) -> bool:
        if filter is None:
            return True

        try:
            return bool(filter(record))
        except Exception as error:
            self._remember_failure(sink, "filter", error)

            return False

    def _dispatch(self, record: Record) -> None:
        with self._condition:
            filter = self._filter

        if not self._accepts(filter, record):
            self._count("filtered_count")

            return

        for sink in self._sinks:
            with sink._lock:
                enabled = sink._enabled
                sink_filter = sink._filter

            if not enabled:
                continue

            if not self._accepts(sink_filter, record, sink):
                self._count("sink_filtered_count")
                continue

            submit = partial(sink.submit, record)
            self._call(sink, "submit", submit)

        if record.level is Level.CRITICAL:
            self._flush_sinks()

    def _flush_sinks(self) -> None:
        for sink in self._sinks:
            self._call(sink, "flush", sink.flush)

    def _close_sinks(self) -> None:
        failure: BaseException | None = None

        for sink in self._sinks:
            try:
                self._call(sink, "close", sink._finish)
            except BaseException as error:
                if failure is None:
                    failure = error

        if failure is not None:
            raise failure

    def _take_error(self) -> SinkError | None:
        if not self._pending_failures:
            return None

        error = SinkError(tuple(self._pending_failures.values()))
        self._pending_failures.clear()

        return error

    def _worker_error(self) -> RuntimeStateError:
        error = RuntimeStateError("Echo's worker terminated unexpectedly")
        error.__cause__ = self._worker_failure

        return error

    def _run(self) -> None:
        current: Record | _Barrier | None = None

        try:
            while True:
                with self._condition:
                    while not self._queue:
                        self._condition.wait()

                    current = self._queue.popleft()
                    self._condition.notify_all()

                if isinstance(current, Record):
                    self._dispatch(current)
                    continue

                self._flush_sinks()

                if current.shutdown:
                    self._close_sinks()

                current.error = self._take_error()
                current.done.set()

                if current.shutdown:
                    return
        except BaseException as error:
            with self._condition:
                self._worker_failure = error
                pending = list(self._queue)
                self._queue.clear()
                self._condition.notify_all()

            try:
                self._close_sinks()
            except BaseException:
                pass

            for item in [current, *pending]:
                if isinstance(item, _Barrier):
                    item.error = self._worker_error()
                    item.done.set()
