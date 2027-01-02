"""Blocking and asyncio streams: Ctrl-C, the end of the connection, and corner cases.

See `tests/test_stream.py` for how these tests are set up."""

from __future__ import annotations

import _thread
import logging
import struct
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    Anr,
    Crash,
    Gap,
    LogEntry,
    LogprobeError,
    _stream,
    stream,
)
from logprobe import _feed as feed_module
from logprobe import _outbox as outbox_module
from tests.fake_adb_server import FakeAdbServer, ShellScript, program_of
from tests.stream_support import (
    CTRL_C,
    GUARD,
    attach,
    collect,
    hold,
    interrupt_main_when,
    kill_if_hung,
    lines,
    logline,
    names,
    real_sigint,
    stream_threads,
    wait_threads_gone,
    wait_until,
)
from tests.stream_support import no_threads_left as no_threads_left
from tests.stream_support import single_connection as single_connection

if TYPE_CHECKING:
    from collections.abc import Sequence

    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


# --- Ctrl-C ----------------------------------------------------------------------


def test_lifecycle_ctrl_c_while_iterating_leaves_the_with_block_quickly(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 1)))
    outboxes: list[outbox_module.Outbox] = []

    def iteration_waits() -> bool:
        # The main thread has registered as a waiter for a chunk (second fetch).
        return bool(outboxes) and bool(outboxes[0]._ready._waiters)  # ty: ignore[missing-attribute]

    with real_sigint(), interrupt_main_when(iteration_waits):
        began = 0.0
        with pytest.raises(KeyboardInterrupt), device.stream() as s:  # noqa: PT012
            it = iter(s)
            assert next(it).message == "m0"
            with kill_if_hung(s):  # fails the test if Ctrl-C never comes
                began = time.monotonic()
                outboxes.append(s._core.outbox)
                for _ in it:  # waits for more; the interrupt arrives meanwhile
                    pass
        assert time.monotonic() - began < CTRL_C
    assert s._core.outbox.killed
    wait_threads_gone()
    assert server.wait_idle(GUARD)


def test_lifecycle_ctrl_c_with_a_stuck_callback_does_not_wait_for_it(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 20)))
    inside = threading.Event()
    release = threading.Event()
    calls: list[str] = []

    def on_entry(entry: LogEntry) -> None:
        calls.append(entry.message)
        inside.set()
        release.wait(GUARD)

    go = threading.Event()
    with real_sigint(), interrupt_main_when(go.is_set):
        began = 0.0
        with pytest.raises(KeyboardInterrupt), device.stream(on_entry=on_entry):  # noqa: PT012
            assert inside.wait(GUARD)
            began = time.monotonic()
            go.set()
            # Poll for delivery in short sleeps. (Not Event.wait slices, which
            # wait in a Condition; see interrupt_main_when.)
            for _ in range(int(GUARD / 0.01)):
                time.sleep(0.01)
        assert time.monotonic() - began < CTRL_C
    # The readers ended and their sockets are closed; the consumer thread
    # stays until the callback returns, and then calls nothing more.
    wait_until(lambda: [t.name for t in stream_threads()] == ["logprobe-consumer"])
    assert server.wait_idle(GUARD)
    release.set()
    wait_threads_gone()
    assert calls == ["m0"]


def test_lifecycle_ctrl_c_while_joining_kills_the_stream(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 20)))
    inside = threading.Event()
    release = threading.Event()

    def on_entry(_entry: LogEntry) -> None:
        inside.set()
        release.wait(GUARD)

    s = device.stream(on_entry=on_entry).start()
    assert inside.wait(GUARD)
    reader = s._core.units[0].thread
    assert reader is not None
    real_join = reader.join

    def interrupting_join(timeout: float | None = None) -> None:
        # Ctrl-C arrives exactly while join() is waiting (once).
        reader.join = real_join
        _thread.interrupt_main()
        real_join(timeout)

    reader.join = interrupting_join
    with real_sigint():
        began = time.monotonic()
        with pytest.raises(KeyboardInterrupt):
            s.join()
        assert time.monotonic() - began < CTRL_C
    assert s._core.outbox.killed
    release.set()
    s.join()


# --- end of the connection ---------------------------------------------------------


@pytest.mark.parametrize(
    ("exit_status", "stderr", "output", "code"),
    [
        (None, b"", True, "device_lost"),
        (0, b"", True, "device_lost"),
        (143, b"", False, "device_lost"),
        (1, b"", True, "logcat_failed"),
        (1, b"logcat: bad\n", False, "logcat_failed"),
        (2, b"usage\n", False, "logcat_failed"),
    ],
)
def test_the_end_of_a_connection_ends_the_stream_with_an_error(
    server: FakeAdbServer,
    mode: Mode,
    exit_status: int | None,
    stderr: bytes,
    output: bool,  # noqa: FBT001
    code: str,
) -> None:
    (device,) = attach(server, "a")
    steps: list[Any] = [("stderr", stderr)] if stderr else []
    if output:
        steps.append(("stdout", lines(0, 2)))
    server.add_sequence("logcat", ShellScript(steps=steps, exit_status=exit_status))
    s = mode.device_stream(device).start()
    got, error = collect(s)
    assert isinstance(error, LogprobeError)
    assert error.code == code
    assert got == (names(0, 2) if output else [])
    assert error.details["serial"] == "a"
    assert error.details["exit_status"] == exit_status
    assert len(server.records) == 2  # getprop and logcat: no reconnect was tried
    if code == "logcat_failed":
        assert error.details["stderr"] == stderr.decode().splitlines()


def test_a_requested_stop_is_a_normal_end(server: FakeAdbServer, mode: Mode) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 2)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s.summary.devices[0].entries == 2)
    s.stop()
    got, error = collect(s)
    assert got == names(0, 2)
    assert error is None
    summary = s.join()
    assert summary.devices[0].error is None
    assert summary.complete


def test_stderr_is_logged_at_a_limited_rate_and_the_tail_is_kept(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    (device,) = attach(server, "a")
    err = b"".join(f"warning {n}\n".encode() for n in range(40))
    server.add_sequence(
        "logcat",
        ShellScript(steps=[("stderr", err), ("stdout", lines(0, 1))], exit_status=2),
    )
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        s = mode.device_stream(device).start()
        _, error = collect(s)
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert 1 <= len(warnings) <= 10
    assert "warning 0" in warnings[0].getMessage()
    assert isinstance(error, LogprobeError)
    assert error.details["stderr"] == [f"warning {n}" for n in range(20, 40)]


def test_stderr_tail_rate_limit_with_a_clock() -> None:
    now = [100.0]
    tail = _stream._StderrTail("a", clock=lambda: now[0])
    handler = _Capture()
    logger = logging.getLogger("logprobe._stream")
    logger.addHandler(handler)
    try:
        tail.feed(b"".join(f"l{n}\n".encode() for n in range(25)))
        assert len(handler.messages) == 10
        now[0] += 0.9
        tail.feed(b"x\n")
        assert len(handler.messages) == 10
        now[0] += 0.2  # a second after the first line of the window
        tail.feed(b"y\nz\n")
        assert len(handler.messages) == 12
    finally:
        logger.removeHandler(handler)
    assert tail.lines()[-3:] == ["x", "y", "z"]
    assert len(tail.lines()) == 20


def test_stderr_tail_handles_partial_long_and_crlf_lines() -> None:
    tail = _stream._StderrTail("a", clock=lambda: 0.0)
    tail.feed(b"one\r\ntw")
    tail.feed(b"o\n\n" + b"z" * 5000 + b"\npart")
    lines_ = tail.lines()
    assert lines_[:2] == ["one", "two"]
    assert lines_[2] == "z" * 1024
    assert lines_[3] == "part"


class _Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def test_a_reader_with_a_broken_decoder_ends_the_stream_with_an_error(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 1))]))

    def broken(_self: object, _out: bytes) -> list[Any]:
        msg = "bug"
        raise ZeroDivisionError(msg)

    monkeypatch.setattr(feed_module.Feeder, "feed", broken)
    s = mode.device_stream(device).start()
    _, error = collect(s)
    assert isinstance(error, LogprobeError)
    assert error.code == "internal_error"
    assert isinstance(error.__cause__, ZeroDivisionError)


def test_the_shell_stream_exposes_its_socket(server: FakeAdbServer) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", b"x\n")]))
    conn = device._open_logcat(["logcat"])
    try:
        assert conn.sock.recv(1) != b""
    finally:
        conn.close()


def test_summary_can_be_read_while_running(server: FakeAdbServer, mode: Mode) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 7)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s.summary.devices[0].entries == 7)
    running = s.summary.devices[0]
    assert running.ended_at is None
    assert running.lines == 7
    s.stop()
    s.join()
    assert s.summary.devices[0].ended_at is not None


def test_summary_can_be_read_while_a_callback_consumes(
    server: FakeAdbServer,
) -> None:
    """Blocking only: a consumer thread reads while the summary is taken."""
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 7)))
    s = device.stream(on_entry=lambda _e: None).start()
    wait_until(lambda: s.summary.devices[0].entries == 7)
    running = s.summary.devices[0]
    assert running.ended_at is None
    assert running.lines == 7
    s.stop()
    s.join()
    assert s.summary.devices[0].ended_at is not None


# --- leftovers of an iteration, the app conditions, and corner cases -----------------


def test_a_new_iteration_carries_on_after_a_break(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 10)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s.summary.devices[0].entries == 10)
    first = []
    for entry in s:
        first.append(entry.message)
        if entry.message == "m2":
            break
    s.stop()
    assert first == names(0, 3)
    assert [e.message for e in s] == names(3, 7)


def test_a_new_iteration_carries_on_after_next_and_close(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 10)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s.summary.devices[0].entries == 10)
    it = iter(s)
    assert next(it).message == "m0"
    it.close()  # ty: ignore[missing-attribute]
    s.stop()
    rest = list(s.items())
    assert [e.message for e in rest if isinstance(e, LogEntry)] == names(1, 9)
    assert not [item for item in rest if isinstance(item, Gap)]


@pytest.mark.parametrize(
    "where",
    [Crash(package="com.example"), Anr(package="com.example")],
    ids=["crash", "anr"],
)
def test_crash_and_anr_with_a_package_filter_without_attribution(
    server: FakeAdbServer, mode: Mode, where: Crash | Anr
) -> None:
    (device,) = attach(server, "a")
    payload = (
        logline(0)
        + logline(
            1,
            tag="AndroidRuntime",
            level="E",
            message="Process: com.example, PID: 1234",
        )
        + logline(
            2,
            tag="ActivityManager",
            level="E",
            message="ANR in com.example (com.example/.Main)",
        )
        + logline(
            3,
            tag="AndroidRuntime",
            level="E",
            message="Process: com.other, PID: 99",
        )
        + logline(
            4, tag="ActivityManager", level="E", message="ANR in com.other (x/.Y)"
        )
    )
    server.add_sequence("logcat", ShellScript(steps=[("stdout", payload)]))
    s = mode.device_stream(device, where=where).start()
    got, error = collect(s)
    expected = (
        ["Process: com.example, PID: 1234"]
        if isinstance(where, Crash)
        else ["ANR in com.example (com.example/.Main)"]
    )
    assert error is not None  # the connection ended without a stop
    assert got == expected
    assert s.summary.devices[0].entries == 1
    assert s.summary.devices[0].lines == 5
    # These terms read the message text: no package list, no clock.
    assert [program_of(r.command).split()[0] for r in server.records] == [
        "getprop",
        "logcat",
    ]
    assert s._core.units[0].attributor is None


def test_crash_and_anr_with_a_package_combine_with_shortcuts(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    payload = (
        logline(0)
        + logline(
            1,
            tag="AndroidRuntime",
            level="E",
            message="Process: com.example, PID: 1234",
        )
        + logline(
            2,
            tag="ActivityManager",
            level="E",
            message="ANR in com.example (com.example/.Main)",
        )
        + logline(3, tag="ActivityManager", level="I", message="ANR in com.example")
    )
    server.add_sequence("logcat", ShellScript(steps=[("stdout", payload)]))
    where = Crash(package="com.example") | Anr(package="com.example")
    s = mode.device_stream(
        device, where=where, level="E", message="com.example"
    ).start()
    got, _ = collect(s)
    assert got == [
        "Process: com.example, PID: 1234",
        "ANR in com.example (com.example/.Main)",
    ]


def _packet(kind: int, payload: bytes) -> bytes:
    return struct.pack("<BI", kind, len(payload)) + payload


class _ScriptedSocket:
    """A socket that returns the given chunks and then reports the end."""

    def __init__(self, *chunks: bytes) -> None:
        self._chunks = list(chunks)

    def settimeout(self, _timeout: float | None) -> None:
        pass

    def recv(self, _size: int) -> bytes:
        return self._chunks.pop(0) if self._chunks else b""


class _ScriptedConnection:
    def __init__(self, *chunks: bytes) -> None:
        self.sock = _ScriptedSocket(*chunks)

    def wake(self) -> None:
        pass

    def close(self) -> None:
        pass


def _run_reader(
    server: FakeAdbServer, *chunks: bytes
) -> tuple[_stream._Unit, list[str]]:
    """Run one reader over scripted chunks; return the unit and what it queued."""
    (device,) = attach(server, "a")
    unit = _stream._Unit(device, None, 0.0)
    # a connection says who the device is before the output of logcat
    identity = _packet(1, server.identity)
    unit.conn = _ScriptedConnection(identity, *chunks)  # ty: ignore[invalid-assignment]
    core = _stream._Core([unit], outbox_module.Outbox(100, 1 << 20))
    core.expected = 1
    _stream._reader(core, unit)
    delivered: list[str] = []
    while (chunk := core.outbox.take(0)) is not None:
        for segment in chunk:
            if type(segment) is list:
                delivered.extend(entry.message for entry in segment)
    return unit, delivered


def test_bytes_after_the_exit_packet_are_ignored(server: FakeAdbServer) -> None:
    data = _packet(1, lines(0, 3)) + _packet(3, b"\x00") + b"Z"
    unit, delivered = _run_reader(server, data)
    assert delivered == names(0, 3)
    assert unit.error is not None
    assert unit.error.code == "device_lost"  # an exit status 0 is still an end
    assert unit.error.details["exit_status"] == 0


def test_output_before_an_empty_exit_packet_is_delivered(
    server: FakeAdbServer,
) -> None:
    unit, delivered = _run_reader(server, _packet(1, lines(0, 3)) + _packet(3, b""))
    assert delivered == names(0, 3)
    assert unit.error is not None
    assert unit.error.code == "adb_error"


def test_the_stderr_tail_keeps_at_most_twenty_lines_with_the_unfinished_one() -> None:
    tail = _stream._StderrTail("a")
    tail.feed(b"".join(f"e{n}\n".encode() for n in range(25)) + b"partial")
    kept = tail.lines()
    assert len(kept) == 20
    assert kept[0] == "e6"
    assert kept[-2:] == ["e24", "partial"]


def test_a_killed_stream_does_not_hold_queued_entries(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    s = mode.device_stream(device).start()
    wait_until(lambda: s._core.outbox.pending_lines == 3)
    s.kill()
    s.join(GUARD)
    assert s._core.outbox.pending_lines == 0
    assert list(s) == []


@pytest.mark.parametrize("on_entry_raises_ctrl_c", [True, False])
def test_lifecycle_the_body_exception_wins_over_a_keyboard_interrupt_of_the_callback(
    server: FakeAdbServer,
    caplog: pytest.LogCaptureFixture,
    *,
    on_entry_raises_ctrl_c: bool,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a", lines(0, 3)))
    raised = KeyboardInterrupt("from on_entry")

    def on_entry(_entry: LogEntry) -> None:
        if on_entry_raises_ctrl_c:
            raise raised

    with caplog.at_level(logging.ERROR, logger="logprobe"):  # noqa: SIM117
        with pytest.raises(ValueError, match="body"):  # noqa: PT012
            with device.stream(on_entry=on_entry) as s:
                if on_entry_raises_ctrl_c:
                    wait_until(
                        lambda: (
                            s._core.consumer is not None
                            and not s._core.consumer.is_alive()
                        )
                    )
                msg = "body"
                raise ValueError(msg)
    records = [r for r in caplog.records if r.levelno == logging.ERROR]
    if on_entry_raises_ctrl_c:
        assert len(records) == 1
        assert records[0].exc_info
        assert records[0].exc_info[1] is raised
    else:
        assert not records


def test_lifecycle_a_stream_error_is_logged_when_the_body_raises_ctrl_c(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat", ShellScript(steps=[("stdout", lines(0, 1))], exit_status=3)
    )
    with caplog.at_level(logging.ERROR, logger="logprobe"):  # noqa: SIM117
        with pytest.raises(KeyboardInterrupt):  # noqa: PT012
            with mode.device_stream(device) as s:
                mode.wait_readers_ended(s, GUARD)
                raise KeyboardInterrupt
    error = s.summary.devices[0].error
    assert error is not None
    assert error.code == "logcat_failed"
    records = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(records) == 1
    assert records[0].exc_info
    assert records[0].exc_info[1] is error


def test_lifecycle_a_start_failure_of_any_kind_is_raised_again_by_join(
    server: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a"))
    real_start = threading.Thread.start
    refusal = RuntimeError("can't start new thread")

    def refuse(self: threading.Thread) -> None:
        if self.name.startswith("logprobe-"):
            raise refusal
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", refuse)
    s = device.stream()
    with pytest.raises(RuntimeError) as info:
        s.start()
    assert info.value is refusal
    assert server.wait_idle(GUARD)
    assert stream_threads() == []
    with pytest.raises(RuntimeError) as joined:
        s.join()
    assert joined.value is refusal
    assert s.summary.devices[0].error is None
    with pytest.raises(RuntimeError):
        s.start()


def test_lifecycle_a_reader_that_cannot_start_stops_the_one_that_did(
    server: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    devices = attach(server, "a", "b")
    for serial in ("a", "b"):
        server.add_sequence("logcat", hold(serial), serial=serial)
    real_start = threading.Thread.start
    refusal = RuntimeError("can't start new thread")

    def refuse_the_second(self: threading.Thread) -> None:
        if self.name == "logprobe-reader-b":
            raise refusal
        real_start(self)

    monkeypatch.setattr(threading.Thread, "start", refuse_the_second)
    s = stream(devices)
    with pytest.raises(RuntimeError) as info:
        s.start()
    assert info.value is refusal
    wait_threads_gone()  # the first reader had started and ended
    assert server.wait_idle(GUARD)
    assert s._core.outbox.killed
    assert s._core.expected == 0
    with pytest.raises(RuntimeError) as joined:
        s.join()
    assert joined.value is refusal
    for device in s.summary.devices:
        assert device.error is None
        assert device.ended_at is not None
    with pytest.raises(RuntimeError) as again:
        s.start()
    assert again.value is not refusal


def test_lifecycle_ctrl_c_in_a_bare_iteration_kills_the_stream(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", hold("a"))
    s = device.stream().start()
    outbox = s._core.outbox
    real_take = outbox.take

    def interrupted_take(timeout: float | None = None) -> Sequence[object] | None:
        # Ctrl-C arrives exactly while the iteration waits for a chunk (once).
        outbox.take = real_take
        _thread.interrupt_main()
        return real_take(timeout)

    outbox.take = interrupted_take
    with real_sigint():
        with pytest.raises(KeyboardInterrupt):
            next(iter(s))
        assert outbox.killed
        again = iter(s)  # the interrupted iteration gave its place back
        assert list(again) == []
    s.join(GUARD)
    wait_threads_gone()
    assert s.summary.devices[0].error is None
