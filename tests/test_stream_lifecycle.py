"""Blocking and asyncio streams: start, stop, kill, join, the with block and iteration.

See `tests/test_stream.py` for how these tests are set up."""

from __future__ import annotations

import contextlib
import gc
import inspect
import logging
import shlex
import sys
import threading
import time
import types
from typing import TYPE_CHECKING, Any, cast

import pytest

from logprobe import (
    Device,
    Gap,
    LogEntry,
    LogprobeError,
    _adb,
    _stream,
    stream,
)
from logprobe._identity import with_identity
from logprobe._outbox import Outbox
from logprobe._stream import reader as stream_reader
from tests.fake_adb_server import FakeAdbServer, ShellScript, Wait, program_of
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_support import (
    GUARD,
    LATE,
    PROMPT,
    attach,
    collect,
    hold,
    kill_if_hung,
    lines,
    logline,
    names,
    stream_threads,
    wait_threads_gone,
    wait_until,
)
from tests.stream_support import no_threads_left as no_threads_left
from tests.stream_support import single_connection as single_connection

if TYPE_CHECKING:
    import socket
    from collections.abc import Callable, Sequence

    from logprobe import LogStream
    from logprobe._adb import ShellStream
    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

SDK = "getprop ro.build.version.sdk"
# The request that opens a logcat connection; the getprop before it is answered.
LOGCAT_REQUEST = 'shell,v2,raw:export ANDROID_LOG_TAGS=""; exec ' + shlex.join(
    with_identity(["logcat"])
)


# --- lifecycle ---------------------------------------------------------------


def test_lifecycle_a_stream_starts_once(server: FakeAdbServer, mode: Mode) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a"))
    s = mode.device_stream(device)
    assert s.start() is s
    with pytest.raises(RuntimeError):
        s.start()
    s.stop()
    s.join()
    with pytest.raises(RuntimeError):
        s.start()
    with pytest.raises(RuntimeError), s:
        pass


def test_lifecycle_iteration_and_join_need_a_started_stream(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    s = mode.device_stream(device)
    with pytest.raises(RuntimeError):
        iter(s)
    with pytest.raises(RuntimeError):
        s.items()
    with pytest.raises(RuntimeError):
        s.join()
    assert s.summary.devices[0].error is None


@pytest.mark.parametrize("request_name", ["stop", "kill"])
def test_lifecycle_stop_or_kill_before_start_connects_to_nothing(
    server: FakeAdbServer, mode: Mode, request_name: str
) -> None:
    (device,) = attach(server, "a")
    before = list(server.requests)
    s = mode.device_stream(device)
    getattr(s, request_name)()
    getattr(s, request_name)()
    assert s.start() is s
    assert server.requests == before
    assert server.records == []
    assert list(s) == []
    summary = s.join()
    assert summary.devices[0].error is None
    assert summary.devices[0].ended_at is not None
    assert summary.devices[0].end == ("killed" if request_name == "kill" else "stopped")
    assert summary.complete
    assert s.join() == summary
    with pytest.raises(RuntimeError):
        s.start()


def test_lifecycle_with_after_stop_does_nothing(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    s = mode.device_stream(device)
    s.stop()
    with s:
        assert list(s) == []


def test_lifecycle_stop_and_kill_can_be_repeated(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s.summary.devices[0].entries == 3)
    for _ in range(3):
        s.stop()
    got, error = collect(s)
    assert got == names(0, 3)
    assert error is None
    for _ in range(3):
        s.stop()
        s.kill()
    assert s.join().devices[0].error is None


def test_lifecycle_one_iteration_at_a_time(server: FakeAdbServer, mode: Mode) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    s = mode.device_stream(device).start()
    first = iter(s)
    with pytest.raises(RuntimeError):
        iter(s)
    with pytest.raises(RuntimeError):
        s.items()
    assert next(first).message == "m0"
    first.close()  # ty: ignore[missing-attribute]
    second = s.items()
    with pytest.raises(RuntimeError):
        iter(s)
    del second  # an iteration that is dropped gives its place back
    gc.collect()
    third = iter(s)
    s.kill()
    assert list(third) == []


def test_lifecycle_an_iteration_that_ended_gives_its_place_back(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 2)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s.summary.devices[0].entries == 2)
    s.stop()
    assert [e.message for e in s] == ["m0", "m1"]
    assert list(s) == []
    assert list(s.items()) == []


def test_lifecycle_on_entry_forbids_iteration(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a"))
    s = device.stream(on_entry=lambda _entry: None).start()
    with pytest.raises(RuntimeError):
        iter(s)
    with pytest.raises(RuntimeError):
        s.items()
    s.stop()
    s.join()


def test_lifecycle_failure_is_raised_after_the_queued_items_and_is_the_same_object(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stdout", lines(0, 50)), ("stderr", b"boom\n")], exit_status=2
        ),
    )
    s = mode.device_stream(device).start()
    got, error = collect(s)
    assert got == names(0, 50)
    assert isinstance(error, LogprobeError)
    assert error.code == "logcat_failed"
    assert error.details == {"serial": "a", "exit_status": 2, "stderr": ["boom"]}
    with pytest.raises(LogprobeError) as joined:
        s.join()
    assert joined.value is error
    assert s.summary.devices[0].error is error
    assert not s.summary.complete
    with pytest.raises(LogprobeError) as again:
        list(s)  # a new iteration of a failed stream raises the same error
    assert again.value is error


def test_lifecycle_the_with_exit_raises_the_same_error(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 5))]))
    with pytest.raises(LogprobeError) as info, mode.device_stream(device) as s:
        wait_until(lambda: s.summary.devices[0].ended_at is not None)
        # Leaving early (nothing was taken): the stream is killed, then joined.
    assert info.value is s.summary.devices[0].error
    assert info.value.code == "device_lost"
    assert s.summary.devices[0].entries == 5


def test_lifecycle_the_body_exception_wins_and_the_stream_error_is_logged(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stdout", lines(0, 1)), Wait("fail")],
            exit_status=3,
        ),
    )
    with caplog.at_level(logging.ERROR, logger="logprobe"):  # noqa: SIM117
        with pytest.raises(ValueError, match="body"):  # noqa: PT012
            with mode.device_stream(device) as s:
                assert next(iter(s)).message == "m0"
                server.release("fail")
                wait_until(lambda: s.summary.devices[0].ended_at is not None)
                msg = "body"
                raise ValueError(msg)
    error = s.summary.devices[0].error
    assert error is not None
    assert error.code == "logcat_failed"
    records = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(records) == 1
    assert records[0].exc_info
    assert records[0].exc_info[1] is error


def test_lifecycle_the_body_exception_wins_and_the_stream_error_is_logged_with_on_entry(
    server: FakeAdbServer, caplog: pytest.LogCaptureFixture
) -> None:
    """Blocking only: ``on_entry`` makes the with exit a different path."""
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stdout", lines(0, 1)), Wait("fail")],
            exit_status=3,
        ),
    )
    seen = threading.Event()

    def on_entry(_entry: LogEntry) -> None:
        seen.set()

    with caplog.at_level(logging.ERROR, logger="logprobe"):  # noqa: SIM117
        with pytest.raises(ValueError, match="body"):  # noqa: PT012
            with device.stream(on_entry=on_entry) as s:
                assert seen.wait(GUARD)
                server.release("fail")
                wait_until(lambda: s.summary.devices[0].ended_at is not None)
                msg = "body"
                raise ValueError(msg)
    error = s.summary.devices[0].error
    assert error is not None
    assert error.code == "logcat_failed"
    records = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(records) == 1
    assert records[0].exc_info
    assert records[0].exc_info[1] is error


def test_lifecycle_a_body_error_that_is_the_stream_error_is_not_logged(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 2))]))
    with caplog.at_level(logging.ERROR, logger="logprobe"):  # noqa: SIM117
        with pytest.raises(LogprobeError):  # noqa: PT012
            with mode.device_stream(device) as s:
                for _ in s:
                    pass
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def test_lifecycle_join_timeout_raises_and_the_stream_keeps_running(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 2)))
    s = mode.device_stream(device).start()
    began = time.monotonic()
    with pytest.raises(TimeoutError):
        s.join(0.3)
    assert 0.25 <= time.monotonic() - began < LATE + 0.5
    with pytest.raises(TimeoutError):
        s.join(0)
    assert mode.readers_running(s, "a") == 1
    # The stream still works: a line that arrives now is delivered.
    wait_until(lambda: server.inject(lines(2, 1), "a") == 1)
    wait_until(lambda: s.summary.devices[0].entries == 3)
    s.stop()
    assert [e.message for e in s] == names(0, 3)
    assert s.join(GUARD).devices[0].error is None


def test_lifecycle_join_with_no_time_after_the_end_returns_the_summary(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 2)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s.summary.devices[0].entries == 2)
    s.stop()
    s.join(GUARD)
    mode.wait_readers_ended(s, GUARD)
    assert s.join(0).devices[0].entries == 2


def test_lifecycle_join_from_inside_on_entry_is_a_runtime_error(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 1)))
    outcome: list[BaseException] = []
    done = threading.Event()

    def on_entry(_entry: LogEntry) -> None:
        try:
            s.join()
        except RuntimeError as error:
            outcome.append(error)
        done.set()

    s = device.stream(on_entry=on_entry)
    s.start()
    assert done.wait(GUARD)
    s.stop()
    s.join()
    assert len(outcome) == 1


@pytest.mark.parametrize(
    "make", [lambda: ValueError("bad"), lambda: SystemExit(3), KeyboardInterrupt]
)
def test_lifecycle_on_entry_exceptions_stop_the_stream_and_are_raised_as_is(
    server: FakeAdbServer, make: Callable[[], BaseException]
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 100)))
    raised = make()
    calls: list[str] = []

    def on_entry(entry: LogEntry) -> None:
        calls.append(entry.message)
        raise raised

    s = device.stream(on_entry=on_entry).start()
    wait_threads_gone(GUARD)
    assert calls == ["m0"]  # the queue was dropped
    with pytest.raises(type(raised)) as first:
        s.join()
    assert first.value is raised
    with pytest.raises(type(raised)) as second:
        s.join()
    assert second.value is raised
    with pytest.raises(type(raised)) as third:
        s.__exit__(None, None, None)
    assert third.value is raised


def test_lifecycle_on_entry_exception_is_raised_by_the_with_exit(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 5)))
    raised = ValueError("callback failed")
    reached = threading.Event()

    def on_entry(_entry: LogEntry) -> None:
        reached.set()
        raise raised

    with pytest.raises(ValueError, match="callback failed") as info:  # noqa: SIM117
        with device.stream(on_entry=on_entry):
            assert reached.wait(GUARD)
    assert info.value is raised


def test_lifecycle_on_entry_gets_every_entry_in_order_on_one_thread(
    server: FakeAdbServer,
) -> None:
    devices = attach(server, "a", "b")
    for serial in ("a", "b"):
        server.add_sequence(
            "logcat",
            hold(serial, b"".join(logline(n, tag=serial) for n in range(200))),
            serial=serial,
        )
    got: list[tuple[str, str]] = []
    thread_names = set()

    def on_entry(entry: LogEntry) -> None:
        thread_names.add(threading.current_thread().name)
        got.append((entry.serial or "", entry.message))

    with stream(devices, on_entry=on_entry) as s:
        wait_until(lambda: len(got) == 400)
    assert thread_names == {"logprobe-consumer"}
    for serial in ("a", "b"):
        assert [m for who, m in got if who == serial] == names(0, 200)
    assert all(d.error is None for d in s.summary.devices)


@pytest.mark.parametrize("body_fails", [False, True])
def test_lifecycle_the_with_exit_in_the_on_entry_form_stops_and_delivers(
    server: FakeAdbServer, *, body_fails: bool
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 10)))
    got: list[str] = []
    first = threading.Event()
    release = threading.Event()

    def on_entry(entry: LogEntry) -> None:
        got.append(entry.message)
        first.set()
        if entry.message == "m0":
            assert release.wait(GUARD)

    s = device.stream(on_entry=on_entry)

    def release_at_exit() -> None:
        wait_until(lambda: s._core.outbox.stopping)  # the with exit asks to stop
        release.set()

    releaser = threading.Thread(target=release_at_exit)
    releaser.start()
    try:
        with contextlib.suppress(ValueError), s:
            assert first.wait(GUARD)
            wait_until(lambda: s.summary.devices[0].entries == 10)
            if body_fails:
                msg = "body"
                raise ValueError(msg)
    finally:
        release.set()
        releaser.join()
    assert got == names(0, 10)
    assert s.summary.devices[0].error is None
    assert s.summary.devices[0].ended_at is not None


def test_lifecycle_iterator_with_exit_kills_when_the_iteration_is_unfinished(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 100)))
    with mode.device_stream(device) as s:
        first = next(iter(s))
    assert first.message == "m0"
    assert s._core.outbox.killed
    assert s.summary.devices[0].error is None


def test_lifecycle_start_then_kill_twenty_times_leaves_nothing(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        *[hold("a", lines(0, 2), name=f"round-{n}") for n in range(20)],
    )
    for _ in range(20):
        s = mode.device_stream(device).start()
        s.kill()
        s.join()
        wait_threads_gone()
    assert server.wait_idle(GUARD)
    assert len(server.records) == 40  # a getprop and a logcat per start


def test_lifecycle_kill_inside_on_entry_delivers_no_further_entry(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 50)))
    got: list[str] = []

    def on_entry(entry: LogEntry) -> None:
        got.append(entry.message)
        s.kill()

    s = device.stream(on_entry=on_entry)
    s.start()
    s.join()
    assert got == ["m0"]


def test_lifecycle_kill_from_another_thread_lets_the_entry_in_flight_through(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 50)))
    inside = threading.Event()
    go = threading.Event()
    got: list[str] = []

    def on_entry(entry: LogEntry) -> None:
        got.append(entry.message)
        inside.set()
        assert go.wait(GUARD)

    s = device.stream(on_entry=on_entry).start()
    assert inside.wait(GUARD)
    s.kill()
    go.set()
    s.join()
    assert got == ["m0"]


def test_lifecycle_kill_in_the_iteration_body_stops_at_the_next_entry(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 50)))
    s = mode.device_stream(device).start()
    got = []
    for entry in s:
        got.append(entry.message)
        s.kill()
    assert got == ["m0"]
    assert s.join().devices[0].error is None


def _full_queue_stream(server: FakeAdbServer, mode: Mode) -> StreamLike:
    """A stream whose reader waits on a full queue; nobody consumes."""
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stdout", lines(0, 10)), Wait("second"), ("stdout", lines(10, 10))],
            exit_status=None,
        ),
    )
    s = mode.device_stream(device, buffer_lines=1).start()
    wait_until(lambda: s._core.outbox.pending_lines == 10)
    server.release("second")
    wait_until(lambda: s._core.outbox.waiting == 1)
    return s


def test_lifecycle_kill_while_a_reader_waits_on_a_full_queue(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    s = _full_queue_stream(server, mode)
    began = time.monotonic()
    s.kill()
    s.join(GUARD)
    assert time.monotonic() - began < PROMPT
    assert s._core.outbox.pending_lines == 0
    assert s.summary.devices[0].error is None


def test_lifecycle_stop_while_a_reader_waits_on_a_full_queue(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    s = _full_queue_stream(server, mode)
    s.stop()
    got, error = collect(s)
    # The reader let its chunk in without waiting, so nothing is lost.
    assert got == names(0, 20)
    assert error is None


def test_lifecycle_stop_during_the_features_check(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.silent_prefix = "host-serial:"
    s = mode.device_stream(device)
    stopped_at: list[float] = []

    def stopper() -> None:
        assert server.silent_started.wait(GUARD)
        stopped_at.append(time.monotonic())
        s.stop()

    thread = threading.Thread(target=stopper)
    thread.start()
    assert s.start() is s
    returned = time.monotonic()
    thread.join()
    assert returned - stopped_at[0] < PROMPT
    assert server.records == []
    assert s.join().devices[0].error is None
    assert list(s) == []


@pytest.mark.parametrize(
    ("detect_skips", "stop_after"),
    [(False, "features"), (True, "features"), (True, "api level")],
)
def test_lifecycle_a_stop_between_the_start_steps_runs_no_further_command(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    stop_after: str,
    *,
    detect_skips: bool,
) -> None:
    """A stop that arrives as a step ends must not let the next step run.

    The API level would be read, the device clock would fail, and the start
    marker would write into the device's log: none may happen after the stop.
    """
    server.add_sequence(
        "date +%s", ShellScript(steps=[("stderr", b"odd\n")], exit_status=1)
    )
    server.answer("getprop ro.build.version.sdk", b"24\n")
    (device,) = attach(server, "a")
    s = mode.device_stream(device, since="now", detect_skips=detect_skips)
    if stop_after == "features":
        mode.after_features_check(monkeypatch, device, s.stop)
    else:
        judge = _stream._judge_logd

        def judged(*args: Any) -> None:  # noqa: ANN401
            judge(*args)
            s.stop()

        patch_stream(monkeypatch, "_judge_logd", judged)
        patch_astream(monkeypatch, "_judge_logd", judged)
    assert s.start() is s
    ran = [program_of(record.command).split()[0] for record in server.records]
    assert ran == ([] if stop_after == "features" else ["getprop"])  # no logcat
    assert s.join().devices[0].error is None
    assert list(s) == []


@pytest.mark.parametrize("request_name", ["stop", "kill"])
def test_lifecycle_a_stop_or_kill_while_the_api_level_is_read_ends_the_start(
    server: FakeAdbServer, mode: Mode, request_name: str
) -> None:
    """The start does not wait for a hanging ``getprop`` nor run anything after it."""
    server.oneoff["getprop"] = ShellScript(steps=[Wait("getprop")])
    (device,) = attach(server, "a")
    s = mode.device_stream(device, detect_skips=True)
    requested_at: list[float] = []

    def requester() -> None:
        assert server.wait_reached("getprop", GUARD)
        requested_at.append(time.monotonic())
        getattr(s, request_name)()

    thread = threading.Thread(target=requester)
    thread.start()
    with kill_if_hung(s):
        assert s.start() is s
        returned = time.monotonic()
    thread.join(GUARD)
    assert returned - requested_at[0] < PROMPT
    ran = [program_of(record.command).split()[0] for record in server.records]
    assert ran == ["getprop"]  # no date, marker or logcat
    assert s.join(GUARD).devices[0].error is None
    assert list(s) == []


def test_lifecycle_stop_during_the_connection_handshake(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.silent_prefix = LOGCAT_REQUEST
    s = mode.device_stream(device)
    stopped_at: list[float] = []

    def stopper() -> None:
        assert server.silent_started.wait(GUARD)
        stopped_at.append(time.monotonic())
        s.stop()

    thread = threading.Thread(target=stopper)
    thread.start()
    assert s.start() is s
    returned = time.monotonic()
    thread.join()
    assert returned - stopped_at[0] < PROMPT
    assert stream_threads() == []  # no reader was started
    # Only the getprop ran, to its end; the logcat connection that was being
    # opened is closed.
    assert [program_of(r.command) for r in server.records] == [SDK]
    assert server.records[0].done.wait(GUARD)
    assert not server.records[0].dropped
    assert server.wait_idle(GUARD)
    assert s.join().devices[0].error is None
    assert list(s) == []


def test_lifecycle_kill_during_the_connection_handshake(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.silent_prefix = LOGCAT_REQUEST
    s = mode.device_stream(device)
    stopped_at: list[float] = []

    def killer() -> None:
        assert server.silent_started.wait(GUARD)
        stopped_at.append(time.monotonic())
        s.kill()

    thread = threading.Thread(target=killer)
    thread.start()
    assert s.start() is s
    returned = time.monotonic()
    thread.join()
    assert returned - stopped_at[0] < PROMPT
    assert [program_of(r.command) for r in server.records] == [SDK]
    assert server.records[0].done.wait(GUARD)
    assert not server.records[0].dropped
    assert s.join().devices[0].error is None


def test_lifecycle_stop_while_a_reader_waits_for_data(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 1)))
    s = mode.device_stream(device).start()
    assert next(iter(s)).message == "m0"
    began = time.monotonic()
    s.stop()
    s.join(GUARD)
    assert time.monotonic() - began < PROMPT
    assert s.summary.devices[0].error is None


def after_the_api_level_of_b(
    server: FakeAdbServer, arm: Callable[[], None]
) -> threading.Thread:
    """Hold the getprop of "b", then ``arm()`` and let it end.

    The API levels are read after every device is prepared and before any
    logcat connection opens, so what ``arm`` sets up meets the logcat
    connection of "b" (opened after that of "a"), not its getprop.
    """
    server.add_sequence(SDK, ShellScript(steps=[Wait("sdk-b")]), serial="b")

    def go() -> None:
        assert server.wait_reached("sdk-b", GUARD)
        arm()
        server.release("sdk-b")

    thread = threading.Thread(target=go)
    thread.start()
    return thread


def test_lifecycle_start_failure_on_the_second_device_closes_everything(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    devices = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a"), serial="a")

    def fail_b() -> None:
        server.fail["host:transport:b"] = "device 'b' not found"

    armer = after_the_api_level_of_b(server, fail_b)
    s = mode.stream(devices)
    with pytest.raises(LogprobeError) as info:
        s.start()
    armer.join(GUARD)
    assert info.value.code == "device_not_found"
    assert server.wait_idle(GUARD)  # the first connection was closed again ...
    # ... after it had been opened
    assert [(r.serial, program_of(r.command).split()[0]) for r in server.records] == [
        ("a", "getprop"),
        ("b", "getprop"),
        ("a", "logcat"),
    ]
    assert stream_threads() == []
    assert s._core.expected == 0  # no reader was launched, thread or task
    assert s.summary.devices[0].error is None
    assert s.summary.devices[1].error is info.value
    with pytest.raises(RuntimeError):
        s.start()
    with pytest.raises(RuntimeError):
        iter(s)
    with pytest.raises(LogprobeError) as joined:
        s.join()
    assert joined.value is info.value


def test_lifecycle_a_stop_while_the_second_device_connects_closes_the_first(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    devices = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a"), serial="a")

    def silence_b() -> None:
        server.silent_prefix = "host:transport:b"

    armer = after_the_api_level_of_b(server, silence_b)
    s = mode.stream(devices)
    stopped_at: list[float] = []

    def stopper() -> None:
        assert server.silent_started.wait(GUARD)
        stopped_at.append(time.monotonic())
        s.stop()

    thread = threading.Thread(target=stopper)
    thread.start()
    try:
        assert s.start() is s
        returned = time.monotonic()
    finally:
        thread.join(GUARD)
        armer.join(GUARD)
    assert returned - stopped_at[0] < PROMPT
    # The first device's connection is closed again, well before the fake's own
    # limit on a wait would end it.
    assert server.wait_idle(LATE)
    # after it had been opened
    assert [(r.serial, program_of(r.command).split()[0]) for r in server.records] == [
        ("a", "getprop"),
        ("b", "getprop"),
        ("a", "logcat"),
    ]
    assert stream_threads() == []
    assert s._core.expected == 0  # no reader was launched, thread or task
    summary = s.join()
    assert [device.error for device in summary.devices] == [None, None]
    assert all(device.ended_at is not None for device in summary.devices)
    assert list(s) == []


def test_lifecycle_a_missing_shell_v2_fails_before_anything_is_opened(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    devices = attach(server, "a", "b")
    server.features["b"] = ["cmd"]
    s = mode.stream(devices)
    with pytest.raises(LogprobeError) as info:
        s.start()
    assert info.value.code == "adb_error"
    assert info.value.details["missing_feature"] == "shell_v2"
    assert server.records == []
    assert not any(r.startswith("host:transport") for r in server.requests)
    assert s.summary.devices[1].error is info.value
    ends = [device.end for device in s.summary.devices]
    assert ends == ["stopped_by_other_device", "failed"]


def test_lifecycle_keyboard_interrupt_in_start_closes_everything(
    server: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    devices = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a"), serial="a")

    def interrupted(
        _argv: Sequence[str], _cancelled: Callable[[], bool] | None = None
    ) -> ShellStream:
        raise KeyboardInterrupt

    s = stream(devices)
    monkeypatch.setattr(devices[1], "_open_logcat", interrupted)
    with pytest.raises(KeyboardInterrupt):
        s.start()
    assert server.wait_idle(GUARD)
    assert stream_threads() == []
    summaries = s.summary.devices
    assert [(device.end, device.error) for device in summaries] == [
        ("killed", None),
        ("killed", None),
    ]
    with pytest.raises(RuntimeError):
        s.start()


def test_lifecycle_a_hung_server_in_start_is_an_adb_error(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    (device,) = attach(server, "a")
    mode.open_fails(monkeypatch, device, TimeoutError("timed out"))
    s = mode.device_stream(device)
    with pytest.raises(LogprobeError) as info:
        s.start()
    assert info.value.code == "adb_error"
    assert isinstance(info.value.__cause__, TimeoutError)
    assert s.summary.devices[0].error is info.value


def test_lifecycle_an_abandoned_stream_stops_its_reader(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 5)))
    s = device.stream().start()
    assert len(stream_threads()) == 1
    del s
    gc.collect()
    wait_threads_gone()
    assert server.wait_idle(GUARD)


def test_lifecycle_an_abandoned_stream_with_on_entry_stops_both_threads(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 5)))
    got = []
    s = device.stream(on_entry=lambda e: got.append(e)).start()
    wait_until(lambda: len(got) == 5)
    assert {t.name for t in stream_threads()} == {
        "logprobe-reader-a",
        "logprobe-consumer",
    }
    del s
    gc.collect()
    wait_threads_gone()


def test_lifecycle_thread_names_counts_and_daemons(server: FakeAdbServer) -> None:
    devices = attach(server, "a", "b")
    for serial in ("a", "b"):
        server.add_sequence("logcat", hold(serial), serial=serial)
    s = stream(devices).start()
    threads = stream_threads()
    assert {t.name for t in threads} == {"logprobe-reader-a", "logprobe-reader-b"}
    assert all(t.daemon for t in threads)
    assert len(threads) == 2
    s.stop()
    s.join()
    wait_threads_gone()
    server.add_sequence("logcat", hold("a", name="again"), serial="a")
    with devices[0].stream(on_entry=lambda _e: None):
        assert {t.name for t in stream_threads()} == {
            "logprobe-reader-a",
            "logprobe-consumer",
        }
        assert len(stream_threads()) == 2
        assert all(t.daemon for t in stream_threads())


def test_lifecycle_a_failing_device_stops_the_others_after_the_queue_is_delivered(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    devices = attach(server, "a", "b")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stdout", lines(0, 30)), Wait("a-fail")],
            exit_status=2,
        ),
        serial="a",
    )
    server.add_sequence("logcat", hold("b", lines(0, 30, tag="b")), serial="b")
    s = mode.stream(devices).start()
    # Both devices' lines are queued before the failure, so none can be lost.
    wait_until(lambda: s._core.outbox.pending_lines == 60)
    server.release("a-fail")
    mode.wait_readers_ended(s, LATE)  # the failure is handled before anything is read
    got = []
    error = None
    with kill_if_hung(s):
        try:
            got.extend((e.serial, e.message) for e in s)
        except LogprobeError as raised:
            error = raised
    assert error is not None
    assert error.code == "logcat_failed"
    assert error.details["serial"] == "a"
    assert [m for who, m in got if who == "a"] == names(0, 30)
    assert [m for who, m in got if who == "b"] == names(0, 30)
    summary = s.summary
    assert summary.devices[0].error is error
    # The other device was only stopped: it ended without an error.
    assert summary.devices[1].error is None
    assert summary.devices[1].ended_at is not None
    with pytest.raises(LogprobeError) as joined:
        s.join()
    assert joined.value is error


def test_lifecycle_a_failing_device_frees_a_reader_that_waits_on_the_full_queue(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    devices = attach(server, "a", "b")
    server.add_sequence(
        "logcat",
        ShellScript(steps=[Wait("a-fail")], exit_status=2),
        serial="a",
    )
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[
                ("stdout", lines(0, 1, tag="b")),
                Wait("b-second"),
                ("stdout", lines(1, 1, tag="b")),
                Wait("b-end", live=True),
            ]
        ),
        serial="b",
    )
    s = mode.stream(devices, buffer_lines=1).start()
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 1)  # the queue is at its cap
    server.release("b-second")
    wait_until(lambda: outbox.waiting == 1)  # b's next line waits for room
    server.release("a-fail")
    # Nobody consumes yet: the failure alone must let the waiting reader in and
    # end both readers.
    mode.wait_readers_ended(s, LATE)
    got: list[str] = []
    error = None
    with kill_if_hung(s):
        try:
            got.extend(entry.message for entry in s)
        except LogprobeError as raised:
            error = raised
    assert got == names(0, 2)
    assert error is not None
    assert error.code == "logcat_failed"
    assert error.details["serial"] == "a"
    summary = s.summary
    assert summary.devices[0].error is error
    assert summary.devices[1].error is None
    assert all(device.ended_at is not None for device in summary.devices)
    with pytest.raises(LogprobeError) as joined:
        s.join()
    assert joined.value is error


# -- kill(wait_callback=False) ---------------------------------------------------


def _blocking_on_entry(
    started: threading.Event, release: threading.Event, calls: list[str]
) -> Callable[[LogEntry], None]:
    def on_entry(entry: LogEntry) -> None:
        calls.append(entry.message)
        started.set()
        release.wait(GUARD)

    return on_entry


def test_lifecycle_kill_without_waiting_returns_while_the_callback_runs(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    started, release = threading.Event(), threading.Event()
    calls: list[str] = []
    s = device.stream(on_entry=_blocking_on_entry(started, release, calls)).start()
    try:
        assert started.wait(GUARD)
        s.kill(wait_callback=False)
        began = time.monotonic()
        s.join()
        assert time.monotonic() - began < PROMPT
        assert s.callback_running
    finally:
        release.set()
    wait_until(lambda: not s.callback_running)
    assert calls == ["m0"]  # nothing more after the kill


def test_lifecycle_a_plain_kill_still_waits_for_the_callback(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    started, release = threading.Event(), threading.Event()
    s = device.stream(on_entry=_blocking_on_entry(started, release, [])).start()
    try:
        assert started.wait(GUARD)
        s.kill()
        with pytest.raises(TimeoutError):
            s.join(timeout=0.5)
    finally:
        release.set()
    s.join()
    assert not s.callback_running


def test_lifecycle_kill_without_waiting_ends_a_join_that_waits_already(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    started, release = threading.Event(), threading.Event()
    s = device.stream(on_entry=_blocking_on_entry(started, release, [])).start()
    waiting = threading.Event()
    consumer = s._core.consumer
    assert consumer is not None
    consumer_join = consumer.join

    def join_and_tell(timeout: float | None = None) -> None:
        waiting.set()  # join() is now waiting for the consumer thread
        consumer_join(timeout)

    consumer.join = join_and_tell  # type: ignore[method-assign]
    joined = threading.Event()
    try:
        assert started.wait(GUARD)
        s.kill()
        joiner = threading.Thread(target=lambda: (s.join(), joined.set()))
        joiner.start()
        assert waiting.wait(GUARD)
        s.kill(wait_callback=False)
        assert joined.wait(PROMPT)  # before the callback is released
        assert s.callback_running
        joiner.join(GUARD)
    finally:
        release.set()
    wait_until(lambda: not s.callback_running)


def test_lifecycle_callback_running_is_false_for_an_idle_consumer(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a"))
    s = device.stream(on_entry=lambda _entry: None).start()
    s.kill(wait_callback=False)
    s.join()
    assert not s.callback_running


def test_lifecycle_the_with_exit_does_not_wait_after_kill_without_waiting(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    started, release = threading.Event(), threading.Event()
    try:
        began = 0.0
        with device.stream(on_entry=_blocking_on_entry(started, release, [])) as s:
            assert started.wait(GUARD)
            s.kill(wait_callback=False)
            began = time.monotonic()
        assert time.monotonic() - began < PROMPT
    finally:
        release.set()
    wait_until(lambda: not s.callback_running)


def test_lifecycle_a_callback_error_after_join_returned_is_logged_not_raised(
    server: FakeAdbServer, caplog: pytest.LogCaptureFixture
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    started, release = threading.Event(), threading.Event()
    failed = ValueError("late")

    def on_entry(_entry: LogEntry) -> None:
        started.set()
        release.wait(GUARD)
        raise failed

    s = device.stream(on_entry=on_entry).start()
    with caplog.at_level(logging.ERROR, logger="logprobe._stream.state"):
        try:
            assert started.wait(GUARD)
            s.kill(wait_callback=False)
            first = s.join()
        finally:
            release.set()
        consumer = s._core.consumer
        assert consumer is not None
        consumer.join(GUARD)  # the log record is written before the thread ends
        assert not consumer.is_alive()
    records = [r for r in caplog.records if r.name == "logprobe._stream.state"]
    assert len(records) == 1
    exc_info = records[0].exc_info
    assert isinstance(exc_info, tuple)
    assert exc_info[1] is failed
    assert s.join() == first  # not raised, and the result does not change


def test_lifecycle_kill_takes_a_bool_for_wait_callback(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    s = device.stream()
    with pytest.raises(TypeError, match="wait_callback must be a bool"):
        s.kill(wait_callback=0)  # ty: ignore[invalid-argument-type]
    assert not s.callback_running


def test_lifecycle_a_loop_error_caught_in_the_body_is_not_raised_again(
    server: FakeAdbServer,
) -> None:
    """The exit does not raise what the loop raised; join() still does."""
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 3))]))

    with device.stream(reconnect=0) as s:
        got, error = collect(s)

    assert got == names(0, 3)
    assert isinstance(error, LogprobeError)
    assert error.code == "device_lost"
    with pytest.raises(LogprobeError) as again:
        s.join()
    assert again.value is error


def test_lifecycle_a_loop_error_not_caught_is_raised_once(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 3))]))
    inside: list[LogprobeError] = []
    outside: list[LogprobeError] = []

    try:
        with device.stream(reconnect=0) as s:
            try:
                for _entry in s:
                    pass
            except LogprobeError as error:
                inside.append(error)
                raise
    except LogprobeError as error:
        outside.append(error)

    assert [e.code for e in inside] == ["device_lost"]
    assert len(outside) == 1
    assert outside[0] is inside[0]  # the loop's error, not a second one


def test_lifecycle_an_interrupt_before_the_loop_raises_keeps_the_error() -> None:
    """A Ctrl-C that replaces the loop's raise leaves the error unmarked."""
    from logprobe._stream.state import _CoreBase

    error = LogprobeError("device_lost", "gone", {})
    core = types.SimpleNamespace(error_given=False)
    target = _CoreBase.give_error.__code__
    source, first = inspect.getsourcelines(_CoreBase.give_error)
    raise_line = first + next(
        i for i, text in enumerate(source) if text.strip() == "raise error"
    )

    def tracer(frame: types.FrameType, event: str, _arg: object) -> Any:  # noqa: ANN401
        if frame.f_code is target:
            if event == "line" and frame.f_lineno == raise_line:
                raise KeyboardInterrupt
            return tracer
        return None

    previous = sys.gettrace()
    sys.settrace(tracer)
    try:
        with pytest.raises(KeyboardInterrupt):
            _CoreBase.give_error(cast("Any", core), error)
    finally:
        sys.settrace(previous)
    assert core.error_given is False

    with pytest.raises(LogprobeError) as raised:
        _CoreBase.give_error(cast("Any", core), error)
    assert raised.value is error
    assert core.error_given is True

    # A later interrupt does not take back a mark from an earlier raise.
    sys.settrace(tracer)
    try:
        with pytest.raises(KeyboardInterrupt):
            _CoreBase.give_error(cast("Any", core), error)
    finally:
        sys.settrace(previous)
    assert core.error_given is True


def test_lifecycle_a_loop_in_another_thread_counts_when_it_raised_before_the_exit(
    server: FakeAdbServer,
) -> None:
    """The error that a worker's loop raised before the exit is not raised again."""
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 3))]))
    results: list[tuple[list[str], BaseException | None]] = []

    with device.stream(reconnect=0) as s:
        worker = threading.Thread(target=lambda: results.append(collect(s)))
        worker.start()
        worker.join(GUARD)
        assert not worker.is_alive()

    ((got, error),) = results
    assert got == names(0, 3)
    assert isinstance(error, LogprobeError)


# -- delivered, end and waited in the summary ------------------------------------


def test_summary_stop_delivers_everything_and_ends_stopped(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 5)))
    with device.stream() as s:
        for i, _entry in enumerate(s):
            if i == 4:
                s.stop()
    (summary,) = s.summary.devices
    assert (summary.entries, summary.delivered, summary.end) == (5, 5, "stopped")
    data = summary.to_dict()
    assert (data["delivered"], data["end"]) == (5, "stopped")
    assert isinstance(data["waited"], float)


@pytest.mark.parametrize("how", ["kill", "break"])
def test_summary_kill_or_early_exit_counts_only_what_was_handed_over(
    server: FakeAdbServer, how: str
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 5)))
    with device.stream() as s:
        wait_until(lambda: s.summary.devices[0].entries == 5)  # all read first
        for i, _entry in enumerate(s):
            if i == 1:
                if how == "kill":
                    s.kill()
                else:
                    break
    (summary,) = s.summary.devices
    assert (summary.entries, summary.delivered, summary.end) == (5, 2, "killed")
    assert summary.complete  # complete describes what was read, as before


def test_summary_tells_a_device_stopped_by_another_ones_failure(
    server: FakeAdbServer,
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 3)), serial="a")
    server.add_sequence(
        "logcat",
        ShellScript(steps=[("stdout", lines(10, 2))], exit_status=None),
        serial="b",
    )
    s = stream([device_a, device_b], reconnect=0)
    _got, error = collect_with(s)
    assert isinstance(error, LogprobeError)
    assert error.code == "device_lost"
    summary_a, summary_b = s.summary.devices
    assert (summary_a.end, summary_a.error) == ("stopped_by_other_device", None)
    assert summary_b.end == "failed"
    assert summary_b.error is error


def test_summary_counts_on_entry_calls_as_delivered(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 4)))
    got: list[str] = []
    s = device.stream(on_entry=lambda entry: got.append(entry.message)).start()
    wait_until(lambda: len(got) == 4)
    s.stop()
    (summary,) = s.join().devices
    assert (summary.delivered, summary.end) == (4, "stopped")


def test_summary_waited_is_counted_for_the_device_that_waited(
    server: FakeAdbServer, mode: Mode
) -> None:
    device_a, device_b = attach(server, "a", "b")
    # a's first line fills the queue of one line; its next 19 must wait for
    # room. b sends nothing.
    steps: list[Any] = [
        ("stdout", lines(0, 1)),
        Wait("more"),
        ("stdout", lines(1, 19)),
        Wait("hold-a", live=True),
    ]
    server.add_sequence("logcat", ShellScript(steps=steps), serial="a")
    server.add_sequence("logcat", hold("b"), serial="b")
    s = mode.stream([device_a, device_b], buffer_lines=1)
    with s:
        wait_until(lambda: s.summary.devices[0].entries == 1)
        server.release("more")
        wait_until(lambda: s.summary.devices[0].waited > 0.05)
        for i, _entry in enumerate(s):
            if i == 19:
                s.stop()
    summary_a, summary_b = s.summary.devices
    assert summary_a.waited > 0.05
    assert summary_b.waited == 0.0
    assert (summary_a.delivered, summary_a.end) == (20, "stopped")


def collect_with(s: LogStream) -> tuple[list[str], BaseException | None]:
    """Collect inside the stream's with block; the loop's error, if any."""
    with s:
        return collect(s)


def test_summary_a_failing_on_entry_ends_the_device_as_killed(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))

    def fail(_entry: object) -> None:
        raise ValueError("bad")

    s = device.stream(on_entry=fail).start()
    with pytest.raises(ValueError, match="bad"):
        s.join()
    (summary,) = s.summary.devices
    assert (summary.delivered, summary.end, summary.error) == (1, "killed", None)


def test_summary_does_not_wait_for_the_queue_lock(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    with device.stream() as s:
        wait_until(lambda: s.summary.devices[0].entries == 3)
        # As a signal handler that interrupts a thread holding the lock would.
        with s._core.outbox._space:
            assert s.summary.devices[0].entries == 3
        s.kill()


# -- idle_timeout ------------------------------------------------------------------


def _quiet_device(server: FakeAdbServer, connections: int) -> Device:
    """A device that sends three lines on each connection and then nothing."""
    (device,) = attach(server, "a")
    for n in range(connections):
        server.add_sequence("logcat", hold("a", lines(0, 3), name=f"quiet-{n}"))
    return device


def _logcat_commands(server: FakeAdbServer) -> list[str]:
    return [r for r in server.requests if r.startswith("shell") and "logcat" in r]


def test_idle_timeout_reconnects_a_quiet_device_without_gaps(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    device = _quiet_device(server, 10)
    s = mode.device_stream(device, idle_timeout=0.3, reconnect=0)
    with caplog.at_level(logging.INFO, logger="logprobe"), s:
        wait_until(lambda: s.summary.devices[0].reconnects >= 2)
        s.stop()
        items = list(s.items())
    (summary,) = s.summary.devices
    assert [type(item) for item in items] == [LogEntry] * 3  # no replay, no gap
    assert summary.complete
    commands = _logcat_commands(server)
    assert len(commands) == summary.reconnects + 1  # one logcat per connection
    assert all(" -T " in command for command in commands[1:])
    idle = [r for r in caplog.records if "idle_timeout" in r.getMessage()]
    assert idle
    assert all(r.levelno == logging.INFO for r in idle)
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_without_idle_timeout_a_quiet_device_is_not_reconnected(
    server: FakeAdbServer, mode: Mode
) -> None:
    device = _quiet_device(server, 2)
    s = mode.device_stream(device, reconnect=0)
    with s:
        wait_until(lambda: s.summary.devices[0].entries == 3)
        time.sleep(0.6)
        s.stop()
    assert s.summary.devices[0].reconnects == 0
    assert len(_logcat_commands(server)) == 1


def test_idle_timeout_counts_only_the_silence_since_the_last_data(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    steps: list[Any] = [
        ("stdout", lines(0, 1)),
        Wait("second"),
        ("stdout", lines(1, 1)),
        Wait("rest", live=True),
    ]
    server.add_sequence("logcat", ShellScript(steps=steps))
    server.add_sequence("logcat", hold("a", lines(0, 2), name="again"))
    s = mode.device_stream(device, idle_timeout=2.0, reconnect=0)
    with s:
        wait_until(lambda: s.summary.devices[0].entries == 1)
        first = time.monotonic()
        time.sleep(1.5)
        server.release("second")
        wait_until(lambda: s.summary.devices[0].entries == 2)
        # Counted from the first data the limit would have ended at 2.0 s.
        time.sleep(max(0.0, first + 2.5 - time.monotonic()))
        assert len(_logcat_commands(server)) == 1
        # Counted from the second data it ends at about 3.5 s.
        wait_until(lambda: len(_logcat_commands(server)) == 2)
        s.stop()


def test_idle_timeout_waits_for_the_resume_check_and_reports_its_gap(
    server: FakeAdbServer, mode: Mode
) -> None:
    """The replay after an idle reconnect is empty: the check still ends (after
    its own second of silence) and reports the gap, with the cause ``idle``."""
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3), name="first"))
    for n in range(5):
        server.add_sequence("logcat", hold("a", name=f"empty-{n}"))
    s = mode.device_stream(device, idle_timeout=0.2, reconnect=0)
    with s:
        wait_until(lambda: s.summary.devices[0].gaps >= 1)
        s.stop()
        items = list(s.items())
    gaps = [item for item in items if isinstance(item, Gap)]
    assert [gap.cause for gap in gaps][:1] == ["idle"]


def test_receive_limit_is_cut_to_the_silence_left() -> None:
    unit = cast("Any", types.SimpleNamespace(idle_after=None))
    run = cast("Any", types.SimpleNamespace(silent=0.0, pending=lambda: None))
    assert _stream._receive_limit(unit, run, 0.25) == 0.25
    unit.idle_after = 0.05
    run.silent = 0.01
    assert _stream._receive_limit(unit, run, 0.25) == pytest.approx(0.04)
    run.pending = lambda: object()  # a resume check decides the wait
    assert _stream._receive_limit(unit, run, 0.25) == 0.25


# --- a quiet stream ends at once ---------------------------------------------


@pytest.fixture
def slow_checks(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reader looks for a stop only once a minute: it has to be woken."""
    patch_stream(monkeypatch, "TICK", 60.0)
    defaults = cast("dict[str, Any]", Outbox.__init__.__kwdefaults__)
    monkeypatch.setitem(defaults, "tick", 60.0)


@pytest.mark.usefixtures("slow_checks")
@pytest.mark.parametrize("how", ["stop", "kill", "with"])
def test_a_reader_that_waits_for_data_ends_at_once(
    server: FakeAdbServer, how: str
) -> None:
    devices = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 1)), hold("b", lines(0, 1)))
    with stream(devices) as s:
        records = iter(s)
        for _ in devices:
            next(records)
        began = time.monotonic()
        if how != "with":
            getattr(s, how)()
            s.join()
    assert time.monotonic() - began < PROMPT
    assert [d.end for d in s.summary.devices] == [
        "stopped" if how == "stop" else "killed"
    ] * 2


@pytest.mark.usefixtures("slow_checks")
def test_a_failure_of_one_device_wakes_the_other_readers(
    server: FakeAdbServer,
) -> None:
    devices = attach(server, "a", "b")
    ends = ShellScript(steps=[("stdout", lines(0, 1))], exit_status=0)
    server.add_sequence("logcat", hold("a", lines(0, 1)), ends)
    began = time.monotonic()
    with pytest.raises(LogprobeError) as info, stream(devices) as s:
        list(s)
    assert info.value.code == "device_lost"
    assert time.monotonic() - began < PROMPT


@pytest.mark.usefixtures("slow_checks")
def test_an_exception_of_on_entry_wakes_the_readers(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 1)))

    def fail(_entry: LogEntry) -> None:
        msg = "on purpose"
        raise RuntimeError(msg)

    s = device.stream(on_entry=fail).start()
    began = time.monotonic()
    with pytest.raises(RuntimeError, match="on purpose"):
        s.join()
    assert time.monotonic() - began < PROMPT


@pytest.mark.usefixtures("slow_checks")
def test_a_ctrl_c_caught_inside_the_with_block_wakes_the_readers(
    server: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 1)))

    begun: list[None] = []
    done: list[None] = []
    receive = _stream._receive

    def counted(sock: socket.socket) -> bytes | None:
        begun.append(None)
        try:
            return receive(sock)
        finally:
            done.append(None)

    def interrupted(_timeout: float | None = None) -> None:
        raise KeyboardInterrupt

    patch_stream(monkeypatch, "_receive", counted)
    with device.stream() as s:
        entries = iter(s)
        next(entries)
        # The receive that brought the entry is done: the reader waits in the next.
        wait_until(lambda: len(begun) > len(done))
        monkeypatch.setattr(s._core.outbox, "take", interrupted)
        began = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            next(entries)
    assert time.monotonic() - began < PROMPT
    assert s.summary.devices[0].end == "killed"


@pytest.mark.usefixtures("slow_checks")
def test_a_kill_ends_an_idle_callback_consumer_at_once(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a"))
    s = device.stream(on_entry=lambda _entry: None).start()
    wait_until(lambda: s._core.outbox._ready._waiters)  # ty: ignore[missing-attribute]
    began = time.monotonic()
    s.kill()
    s.join()
    assert time.monotonic() - began < PROMPT


@pytest.mark.usefixtures("slow_checks")
def test_an_error_known_before_the_kill_reaches_a_waiting_iteration(
    server: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reader still has steps to do; the iteration must not end before them."""
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[], exit_status=0))
    s = device.stream()
    outbox = s._core.outbox
    finish, clear = stream_reader._finish, outbox.clear
    waiting: list[int] = []

    def killed_first(core: Any, unit: Any, error: Any) -> None:  # noqa: ANN401
        wait_until(lambda: outbox._ready._waiters)  # ty: ignore[missing-attribute]
        s.kill()
        finish(core, unit, error)

    def clear_and_look() -> None:
        clear()
        # Waking a waiter takes it off this list at once.
        waiting.append(len(outbox._ready._waiters))  # ty: ignore[missing-attribute]

    monkeypatch.setattr(stream_reader, "_finish", killed_first)
    monkeypatch.setattr(outbox, "clear", clear_and_look)
    s.start()
    with pytest.raises(LogprobeError) as info:
        list(s)
    assert info.value.code == "device_lost"
    assert waiting[0] == 1  # emptying the queue left the iteration waiting


class _HeldSocket:
    """A socket whose ``name`` call stays under way until ``go_on`` is set."""

    def __init__(self, name: str) -> None:
        self.entered, self.go_on = threading.Event(), threading.Event()
        self.calls: list[str] = []
        self._name = name

    def _call(self, name: str) -> None:
        self.calls.append(name)
        if name == self._name and not self.go_on.is_set():
            self.entered.set()
            assert self.go_on.wait(GUARD)

    def shutdown(self, _how: int) -> None:
        self._call("shutdown")

    def close(self) -> None:
        self._call("close")


@pytest.mark.parametrize(
    ("first", "second", "name", "calls"),
    [
        ("close", "wake", "close", ["shutdown", "close"]),
        ("wake", "close", "shutdown", ["shutdown", "shutdown", "close"]),
        ("wake", "wake", "shutdown", ["shutdown"]),
    ],
)
def test_a_wake_and_a_close_never_touch_the_socket_at_once(
    first: str, second: str, name: str, calls: list[str]
) -> None:
    """The number of a closed socket may belong to another one a moment later."""
    sock = _HeldSocket(name)
    conn = _adb.ShellStream(cast("Any", sock))
    one = threading.Thread(target=getattr(conn, first))
    two = threading.Thread(target=getattr(conn, second))
    one.start()
    try:
        assert sock.entered.wait(GUARD)
        before = list(sock.calls)
        two.start()
        two.join(0.05)  # it returns or waits, and touches nothing
        assert two.is_alive() == (second == "close")
        assert sock.calls == before
    finally:
        sock.go_on.set()
        one.join(GUARD)
        two.join(GUARD)
    assert sock.calls == calls


def test_a_wake_leaves_a_connection_alone_that_is_being_closed() -> None:
    """Else calls of `wake` in a row could keep `close` waiting to its limit."""
    sock = _HeldSocket("none")
    conn = _adb.ShellStream(cast("Any", sock))
    conn._closed = True  # `close` has begun and waits for its turn
    taken: list[None] = []

    class Owner(list[None]):
        def pop(self, *_args: object) -> None:
            taken.append(None)
            super().pop()

    conn._owner = Owner([None])
    conn.wake()
    assert (taken, sock.calls) == ([], [])
    conn.close()
    assert sock.calls == ["shutdown", "close"]


def test_a_close_waits_no_longer_than_its_limit_for_a_wake_that_was_cut_off(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = 100.0

    def sleep(seconds: float) -> None:
        nonlocal now
        now += seconds

    clock = types.SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    monkeypatch.setattr("logprobe._adb.shell.time", clock)
    monkeypatch.setattr("logprobe._adb.shell._WAKE_LIMIT", 0.25025)
    sock = _HeldSocket("none")
    conn = _adb.ShellStream(cast("Any", sock))
    conn._owner.clear()  # as after an exception right behind the pop in `wake`
    conn.close()
    assert sock.calls == []
    assert now == pytest.approx(100.25025, abs=1e-6)  # the last pause is shorter
