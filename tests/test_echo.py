from __future__ import annotations

import asyncio
import io
import logging
import subprocess
import sys
import tempfile
import textwrap
import threading
import unittest
from pathlib import Path

from echo import (
    CallbackSink,
    Color,
    EchoHandler,
    FileSink,
    Level,
    LevelPolicy,
    Limits,
    LogOutcome,
    RotatingFileSink,
    Runtime,
    RuntimeStateError,
    SinkError,
    SystemInUseError,
    TerminalSink,
    TerminalStyle,
    format_record,
)


class EchoTests(unittest.TestCase):
    def make_runtime(self, **options):
        records = []
        runtime = Runtime(sinks=[records.append], **options)
        self.addCleanup(runtime.close)
        context = runtime.system("test").context()

        return runtime, context, records

    def test_levels_and_duplicate_system_identities(self):
        runtime, context, records = self.make_runtime()
        root = context.system
        child = root.child("worker")
        twin = root.child("worker")
        leaf = child.child("leaf")

        self.assertIsNot(child, twin)
        self.assertEqual(child.label, twin.label)

        child.set_level(Level.ERROR)
        self.assertEqual(leaf.level, Level.ERROR)
        self.assertEqual(twin.level, Level.TRACE)

        root.set_level(Level.WARNING, LevelPolicy.MOST_RESTRICTIVE)
        self.assertEqual(child.level, Level.ERROR)
        self.assertEqual(twin.level, Level.WARNING)

        root.set_level(Level.INFO, LevelPolicy.LEAST_RESTRICTIVE)
        self.assertEqual(child.level, Level.INFO)

        root.set_level(Level.CRITICAL, LevelPolicy.LOCAL_ONLY)
        self.assertEqual(root.level, Level.CRITICAL)
        self.assertEqual(child.level, Level.INFO)

        root.set_level(Level.TRACE, LevelPolicy.REVERT)
        self.assertEqual(root.level, Level.INFO)
        self.assertEqual(child.level, Level.ERROR)
        self.assertEqual(twin.level, Level.WARNING)

        with runtime:
            self.assertEqual(context.debug("hidden"), LogOutcome.SILENCED_LEVEL)
            self.assertTrue(context.info("shown").admitted)

        self.assertEqual([record.message for record in records], ["shown"])

    def test_unregistration_reparents_children_and_requires_closed_contexts(self):
        runtime, context, _ = self.make_runtime()
        root = context.system
        middle = root.child("middle")
        leaf = middle.child("leaf")
        middle_context = middle.context()

        with self.assertRaises(SystemInUseError):
            middle.unregister()

        middle_context.close()
        middle.unregister()
        self.assertIs(leaf.parent, root)
        self.assertEqual(leaf.label, "test.middle.leaf")

        root.set_level(Level.ERROR)
        self.assertEqual(leaf.level, Level.ERROR)

        with self.assertRaises(ValueError):
            middle.context()

        other = Runtime()
        self.addCleanup(other.close)

        with self.assertRaises(ValueError):
            other.system("foreign", parent=root)

    def test_context_binding_spans_and_record_snapshots(self):
        runtime, context, records = self.make_runtime()
        values = {"request": "original", "enabled": True, "empty": None}
        bound = context.bind(values)
        values["request"] = "changed"

        with runtime:
            with bound.span("request", request="scoped") as scoped:
                with scoped.span("database") as nested:
                    line = sys._getframe().f_lineno + 1
                    nested.info("hello %s", "world", fields={"request": "call", "count": 3})

            bound.info("outside")

        self.assertEqual(records[0].message, "hello world")
        self.assertEqual(records[0].spans, ("request", "database"))
        self.assertEqual(records[0].fields["request"], "call")
        self.assertEqual(records[0].fields["count"], 3)
        self.assertEqual(records[0].origin_file, __file__)
        self.assertEqual(records[0].origin_line, line)
        self.assertEqual(records[0].origin_function, self._testMethodName)
        self.assertEqual(records[1].spans, ())
        self.assertEqual(records[1].fields["request"], "original")
        self.assertIsNotNone(records[0].timestamp.tzinfo)
        self.assertGreater(records[0].monotonic_ns, 0)

        with self.assertRaises(TypeError):
            records[0].fields["count"] = 4

        with self.assertRaises(TypeError):
            context.bind(mutable=[])

        with self.assertRaises(RuntimeStateError):
            scoped.bind(new=True)

    def test_contexts_are_independent_between_async_tasks(self):
        runtime, context, records = self.make_runtime()

        async def produce(name):
            with context.span(name, task=name) as log:
                await asyncio.sleep(0)
                log.info("ready")

        async def run():
            await asyncio.gather(produce("first"), produce("second"))

        with runtime:
            asyncio.run(run())

        self.assertEqual({record.spans for record in records}, {("first",), ("second",)})
        self.assertTrue(all(record.fields["task"] == record.spans[0] for record in records))
        self.assertEqual(context.spans, ())
        self.assertEqual(dict(context.fields), {})

    def test_filtering_happens_on_worker_and_disabled_sinks_flush(self):
        records = []
        calls = []
        runtime = Runtime(filter=lambda record: record.message != "runtime skip")
        sink = runtime.add_sink(
            CallbackSink(
                lambda record: (calls.append(threading.get_ident()), records.append(record)),
                filter=lambda record: record.message != "sink skip",
            )
        )
        flushed = threading.Event()
        disabled = runtime.add_sink(CallbackSink(lambda record: None, flush=flushed.set, enabled=False))
        context = runtime.system("filter").context()

        with runtime:
            context.info("runtime skip")
            context.info("sink skip")
            context.info("accepted")
            runtime.flush()
            sink.enabled = False
            context.info("disabled")
            runtime.flush()

        self.assertEqual([record.message for record in records], ["accepted"])
        self.assertNotEqual(calls[0], threading.get_ident())
        self.assertTrue(flushed.is_set())
        self.assertFalse(disabled.enabled)
        self.assertEqual(runtime.statistics.filtered_count, 1)
        self.assertEqual(runtime.statistics.sink_filtered_count, 1)

    def test_truncation_bounds_fields_spans_and_unicode(self):
        limits = Limits(
            message_length=5,
            origin_file_length=4,
            field_string_length=3,
            field_count=2,
            span_length=2,
            span_count=1,
        )
        runtime, context, records = self.make_runtime(limits=limits)
        bound = context.bind(a="abcdef", b=12, c=True).span("hello").span("extra")

        with runtime:
            outcome = bound.info("😀😀😀😀😀😀", fields={"b": 24})

        self.assertEqual(outcome, LogOutcome.ECHOED_TRUNCATED)
        self.assertEqual(records[0].message, "😀" * 5)
        self.assertEqual(records[0].spans, ("he",))
        self.assertEqual(dict(records[0].fields), {"a": "abc", "b": 24})
        self.assertEqual(len(records[0].origin_file), 4)
        self.assertEqual(runtime.statistics.truncated_count, 1)

    def test_silenced_messages_are_not_formatted(self):
        runtime, context, _ = self.make_runtime()
        context.system.level = Level.ERROR

        class Unformattable:
            def __str__(self):
                raise AssertionError("silenced message was formatted")

        self.assertEqual(context.error(Unformattable()), LogOutcome.SILENCED_CLOSED)

        with runtime:
            self.assertEqual(context.info(Unformattable()), LogOutcome.SILENCED_LEVEL)

        self.assertEqual(runtime.statistics.attempted_count, 2)
        self.assertEqual(runtime.statistics.closed_count, 1)
        self.assertEqual(runtime.statistics.level_silenced_count, 1)

    def test_queue_drops_ordinary_records_but_errors_wait(self):
        entered = threading.Event()
        release = threading.Event()
        admitted_error = threading.Event()
        records = []
        outcomes = []

        def submit(record):
            if record.message == "first":
                entered.set()
                release.wait(5)

            records.append(record)

        runtime = Runtime(sinks=[submit], queue_capacity=1, saturation_policy="drop_newest")
        context = runtime.system("queue").context()
        runtime.start()
        self.addCleanup(runtime.close)
        self.addCleanup(release.set)

        context.info("first")
        self.assertTrue(entered.wait(2))
        context.info("second")
        self.assertEqual(context.warning("dropped"), LogOutcome.SILENCED_DROPPED)

        def produce_error():
            outcomes.append(context.error("important"))
            admitted_error.set()

        producer = threading.Thread(target=produce_error)
        producer.start()
        self.assertFalse(admitted_error.wait(0.05))
        release.set()
        producer.join(2)
        self.assertFalse(producer.is_alive())
        self.assertEqual(outcomes, [LogOutcome.ECHOED])
        runtime.flush()

        self.assertEqual([record.message for record in records], ["first", "second", "important"])
        self.assertEqual(runtime.statistics.dropped_count, 1)

    def test_concurrent_producers_and_close_drain_exactly_once(self):
        runtime, context, records = self.make_runtime(queue_capacity=2)
        runtime.start()
        outcomes = []
        lock = threading.Lock()

        def produce(producer):
            for number in range(75):
                outcome = context.info("%s:%s", producer, number)

                with lock:
                    outcomes.append(outcome)

        producers = [threading.Thread(target=produce, args=(index,)) for index in range(4)]

        for producer in producers:
            producer.start()

        for producer in producers:
            producer.join(5)
            self.assertFalse(producer.is_alive())

        closers = [threading.Thread(target=runtime.close) for _ in range(3)]

        for closer in closers:
            closer.start()

        for closer in closers:
            closer.join(5)
            self.assertFalse(closer.is_alive())

        self.assertEqual(len(records), 300)
        self.assertEqual(runtime.statistics.admitted_count, 300)
        self.assertTrue(all(outcome.admitted for outcome in outcomes))

        for producer in range(4):
            numbers = [
                int(record.message.split(":")[1]) for record in records if record.message.startswith(f"{producer}:")
            ]
            self.assertEqual(numbers, list(range(75)))

        self.assertEqual(context.info("late"), LogOutcome.SILENCED_CLOSED)

    def test_close_racing_producers_accounts_for_all_admitted_records(self):
        runtime, context, records = self.make_runtime(queue_capacity=1)
        runtime.start()
        started = threading.Event()
        outcomes = []

        def produce():
            for number in range(500):
                outcomes.append(context.info("record %s", number))
                started.set()

        producer = threading.Thread(target=produce)
        producer.start()
        self.assertTrue(started.wait(2))
        runtime.close()
        producer.join(5)
        self.assertFalse(producer.is_alive())
        self.assertEqual(len(records), sum(outcome.admitted for outcome in outcomes))
        self.assertEqual(runtime.statistics.attempted_count, 500)

    def test_recursion_and_callback_lifecycle_calls_do_not_deadlock(self):
        outcomes = []
        errors = []
        runtime = Runtime(queue_capacity=1)
        context = runtime.system("recursive").context()

        def submit(record):
            outcomes.append(context.error("recursive"))

            for action in (runtime.flush, runtime.close):
                try:
                    action()
                except RuntimeStateError as error:
                    errors.append(error)

        runtime.add_sink(submit)

        with runtime:
            context.info("outer")

        self.assertEqual(outcomes, [LogOutcome.SILENCED_RECURSIVE])
        self.assertEqual(len(errors), 2)
        self.assertEqual(runtime.statistics.recursive_count, 1)

    def test_formatting_recursion_is_silenced_and_invalid_format_does_not_break_close(self):
        runtime, context, records = self.make_runtime()
        outcomes = []

        class Message:
            def __str__(self):
                outcomes.append(context.info("recursive format"))

                return "outer"

        with runtime:
            context.info(Message())

            with self.assertRaises(TypeError):
                context.info("%d", "wrong")

        self.assertEqual(outcomes, [LogOutcome.SILENCED_RECURSIVE])
        self.assertEqual([record.message for record in records], ["outer"])

    def test_sink_failures_surface_at_barriers_and_other_sinks_continue(self):
        records = []
        closed = []

        def fail(record):
            raise OSError("disk full")

        runtime = Runtime(sinks=[CallbackSink(fail, close=lambda: closed.append(True)), records.append])
        context = runtime.system("failure").context()
        runtime.start()

        try:
            context.error("one")
            context.error("two")

            with self.assertRaises(SinkError) as caught:
                runtime.flush()

            self.assertEqual(caught.exception.failures[0].operation, "submit")
            self.assertIsInstance(caught.exception.__cause__, OSError)
            self.assertEqual(runtime.statistics.sink_failure_count, 2)
            self.assertEqual(len(records), 2)
            runtime.flush()
        finally:
            runtime.close()

        runtime.close()
        self.assertEqual(closed, [True])

    def test_filter_exception_and_close_exception_are_reported(self):
        def bad_filter(record):
            raise ValueError("bad filter")

        def bad_close():
            raise OSError("bad close")

        runtime = Runtime(sinks=[CallbackSink(lambda record: None, close=bad_close)], filter=bad_filter)
        context = runtime.system("failure").context()
        runtime.start()
        context.info("rejected")

        with self.assertRaises(SinkError) as caught:
            runtime.flush()

        self.assertEqual(caught.exception.failures[0].operation, "filter")
        self.assertEqual(runtime.statistics.filter_failure_count, 1)

        with self.assertRaises(SinkError) as first:
            runtime.close()

        with self.assertRaises(SinkError) as second:
            runtime.close()

        self.assertIs(first.exception, second.exception)
        self.assertTrue(runtime.closed)

    def test_worker_base_exception_unblocks_flush_and_close(self):
        class FatalCallback(BaseException):
            pass

        def fail(record):
            raise FatalCallback("fatal")

        closed = threading.Event()
        runtime = Runtime(sinks=[CallbackSink(fail, close=closed.set)], queue_capacity=1)
        context = runtime.system("fatal").context()
        runtime.start()
        context.info("trigger")

        with self.assertRaises(RuntimeStateError):
            runtime.flush()

        with self.assertRaises(RuntimeStateError):
            runtime.close()

        self.assertTrue(closed.is_set())
        self.assertTrue(runtime.closed)

    def test_fatal_close_callback_does_not_skip_other_sink_cleanup(self):
        class FatalClose(BaseException):
            pass

        closed = []

        def fatal_close():
            closed.append("first")
            raise FatalClose("fatal cleanup")

        runtime = Runtime(
            sinks=[
                CallbackSink(lambda record: None, close=fatal_close),
                CallbackSink(lambda record: None, close=lambda: closed.append("second")),
            ]
        )
        runtime.start()

        with self.assertRaises(RuntimeStateError):
            runtime.close()

        self.assertEqual(closed, ["first", "second"])
        self.assertTrue(runtime.closed)

    def test_unstarted_close_releases_sinks_and_prevents_reentrant_close(self):
        errors = []
        runtime = Runtime()

        def close_callback():
            try:
                runtime.close()
            except RuntimeStateError as error:
                errors.append(error)

        runtime.add_sink(CallbackSink(lambda record: None, close=close_callback))
        runtime.close()
        runtime.close()

        self.assertEqual(len(errors), 1)

        with self.assertRaises(RuntimeStateError):
            runtime.start()

    def test_critical_flushes_without_an_explicit_barrier(self):
        flushed = threading.Event()
        runtime = Runtime(sinks=[CallbackSink(lambda record: None, flush=flushed.set)])
        context = runtime.system("critical").context()

        with runtime:
            context.critical("flush now")
            self.assertTrue(flushed.wait(2))

    def test_terminal_file_rotation_and_safe_presentation(self):
        stream = io.StringIO()

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "nested" / "plain.log"
            file_sink = FileSink(path, flush_threshold=2)
            terminal = TerminalSink(stream, style=TerminalStyle.ansi(), precision=9)

            with Runtime(sinks=[file_sink, terminal]) as runtime:
                context = runtime.system("output").context().bind(value='quote"\nline')
                context.info("message\nnew line\x1b[31m")
                runtime.flush()
                plain = path.read_text()

            self.assertEqual(len(plain.splitlines()), 1)
            self.assertIn("\\n", plain)
            self.assertNotIn("\x1b", plain)
            self.assertIn("\x1b[", stream.getvalue())
            self.assertFalse(stream.closed)
            unrelated = Path(directory) / "echo-unrelated.log"
            unrelated.write_text("keep")

            for index in range(4):
                sink = RotatingFileSink(directory, max_logs=2)

                with Runtime(sinks=[sink]) as runtime:
                    runtime.system("rotation").context().info("run %s", index)

            logs = sorted(Path(directory).glob("echo-*.log"))
            self.assertEqual(len(logs), 3)
            self.assertTrue(unrelated.exists())
            self.assertIn("run 3", sink.path.read_text())

        self.assertEqual(Color.rgb(1, 2, 3).escape, "\x1b[38;2;1;2;3m")

    def test_standard_logging_bridge_preserves_provenance_and_exception(self):
        runtime, context, records = self.make_runtime()
        logger = logging.getLogger("echo.test.bridge")
        handler = EchoHandler(context)
        old_level = logger.level
        old_propagate = logger.propagate
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        logger.addHandler(handler)

        try:
            with runtime:
                line = sys._getframe().f_lineno + 1
                logger.warning("standard %s", "logging", extra={"echo_fields": {"answer": 42}})

                try:
                    raise ValueError("expected error")
                except ValueError:
                    logger.exception("failed")

                handler.flush()
        finally:
            logger.removeHandler(handler)
            logger.setLevel(old_level)
            logger.propagate = old_propagate
            handler.close()

        handler.flush()
        self.assertEqual(records[0].message, "standard logging")
        self.assertEqual(records[0].level, Level.WARNING)
        self.assertEqual(records[0].origin_line, line)
        self.assertEqual(records[0].fields["answer"], 42)
        self.assertEqual(records[0].fields["logger"], logger.name)
        self.assertIn("ValueError: expected error", records[1].message)
        self.assertEqual(records[1].level, Level.ERROR)

    def test_logging_bridge_does_not_deadlock_when_a_sink_logs_back(self):
        script = textwrap.dedent(
            """
            import logging
            import threading

            from echo import EchoHandler, Runtime

            entered = threading.Event()
            recurse = threading.Event()
            formatted = threading.Event()
            runtime = Runtime(queue_capacity=1)
            context = runtime.system("bridge").context()
            logger = logging.getLogger("recursive.bridge")
            logger.setLevel(logging.INFO)
            logger.propagate = False
            handler = EchoHandler(context)
            logger.addHandler(handler)

            def submit(record):
                if record.message == "first":
                    entered.set()
                    assert recurse.wait(2)
                    logger.error("recursive")

            class Message:
                def __str__(self):
                    formatted.set()

                    return "third"

            runtime.add_sink(submit)
            runtime.start()
            logger.info("first")
            assert entered.wait(2)
            logger.info("second")
            producer = threading.Thread(target=lambda: logger.error(Message()), daemon=True)
            producer.start()
            assert formatted.wait(2)
            recurse.set()
            producer.join(2)
            assert not producer.is_alive(), "handler lock deadlocked the worker"
            runtime.close()
            assert runtime.statistics.recursive_count == 1
            logger.removeHandler(handler)
            handler.close()
            """
        )
        subprocess.run([sys.executable, "-c", script], check=True, capture_output=True, text=True, timeout=8)

    def test_exception_helper_and_context_manager_preserve_application_error(self):
        runtime, context, records = self.make_runtime()

        with self.assertRaisesRegex(ValueError, "application"):
            with runtime:
                try:
                    raise ValueError("application")
                except ValueError:
                    context.exception("failed")
                    raise

        self.assertIn("ValueError: application", records[0].message)
        self.assertTrue(runtime.closed)

    def test_invalid_configuration_and_sink_ownership(self):
        for capacity in (0, -1, True):
            with self.assertRaises(ValueError):
                Runtime(queue_capacity=capacity)

        with self.assertRaises(ValueError):
            Limits(field_count=0)

        runtime, context, _ = self.make_runtime()

        with self.assertRaises(ValueError):
            runtime.system("bad.name")

        with self.assertRaises(ValueError):
            context.bind({"": "invalid"})

        sink = runtime.add_sink(lambda record: None)
        other = Runtime()
        self.addCleanup(other.close)

        with self.assertRaises(ValueError):
            other.add_sink(sink)

        with runtime:
            with self.assertRaises(RuntimeStateError):
                runtime.add_sink(lambda record: None)

        self.assertTrue(runtime.closed)

    def test_plain_formatter_has_no_ansi_and_supports_all_precisions(self):
        runtime, context, records = self.make_runtime()

        with runtime:
            context.notice("value", fields={"number": 1.25})

        for precision in (0, 3, 6, 9):
            text = format_record(records[0], precision=precision)
            self.assertIn("NOTICE", text)
            self.assertIn("number=1.25", text)
            self.assertNotIn("\x1b", text)

        with self.assertRaises(ValueError):
            format_record(records[0], precision=2)


if __name__ == "__main__":
    unittest.main()
