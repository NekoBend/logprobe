"""The log streams: arguments, lifecycle, limits and errors.

A test that requests the ``mode`` fixture runs twice, against ``LogStream`` and
against ``AsyncLogStream`` (through the adapter of ``tests.stream_modes``), from
one body. The tests that do not request it are about what only the blocking
stream has: ``on_entry``, reader threads, a ``KeyboardInterrupt`` that reaches a
blocking wait, and the private seams of the blocking client; tests that start
no stream are not parametrized either. What only the asyncio stream has is in
``test_astream``.
"""

from __future__ import annotations

import contextlib
import functools
import math
import shlex
import unittest.mock
from typing import TYPE_CHECKING, Any

import pytest

import logprobe
from logprobe import (
    And,
    Gap,
    LogEntry,
    LogprobeError,
    Not,
    Package,
    Tag,
    _stream,
    stream,
)
from logprobe._identity import READ_IDENTITY
from tests.fake_adb_server import FakeAdbServer, ShellScript, Wait, program_of
from tests.stream_support import (
    GUARD,
    attach,
    collect,
    hold,
    kill_if_hung,
    lines,
    logline,
    names,
    stream_threads,
    wait_until,
)
from tests.stream_support import no_threads_left as no_threads_left
from tests.stream_support import single_connection as single_connection

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Sequence

    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


# --- arguments ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"buffer_lines": 0}, ValueError),
        ({"buffer_lines": -5}, ValueError),
        ({"buffer_lines": True}, TypeError),
        ({"buffer_lines": 10.0}, TypeError),
        ({"buffer_lines": "10"}, TypeError),
        ({"buffer_bytes": 65535}, ValueError),
        ({"buffer_bytes": False}, TypeError),
        ({"buffer_bytes": 1e6}, TypeError),
        ({"reconnect": True}, TypeError),
        ({"reconnect": None}, TypeError),
        ({"reconnect": "60"}, TypeError),
        ({"reconnect": float("nan")}, ValueError),
        ({"reconnect": -1}, ValueError),
        ({"reconnect": -0.001}, ValueError),
        ({"reconnect": float("-inf")}, ValueError),
        ({"reconnect": -(10**400)}, ValueError),
        ({"level": "X"}, ValueError),
        ({"tag": []}, ValueError),
        ({"detect_skips": 1}, TypeError),
        ({"detect_skips": "yes"}, TypeError),
        ({"detect_skips": None}, TypeError),
        ({"idle_timeout": 0}, ValueError),
        ({"idle_timeout": -1}, ValueError),
        ({"idle_timeout": float("nan")}, ValueError),
        ({"idle_timeout": -(10**400)}, ValueError),
        ({"idle_timeout": True}, TypeError),
        ({"idle_timeout": "5"}, TypeError),
    ],
)
def test_arguments_are_checked_at_call_time(
    server: FakeAdbServer, mode: Mode, kwargs: dict[str, Any], error: type[Exception]
) -> None:
    (device,) = attach(server, "a")
    before = list(server.requests)
    with pytest.raises(error):
        mode.device_stream(device, **kwargs)
    with pytest.raises(error):
        mode.stream([device], **kwargs)
    assert server.requests == before


def test_on_entry_must_be_callable(server: FakeAdbServer) -> None:
    """Blocking only: the asyncio stream has no ``on_entry``."""
    (device,) = attach(server, "a")
    before = list(server.requests)
    with pytest.raises(TypeError):
        device.stream(on_entry="not callable")  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        stream([device], on_entry="not callable")  # ty: ignore[invalid-argument-type]
    assert server.requests == before


class _AsyncCallable:
    async def __call__(self, entry: object) -> None:
        pass


async def _async_on_entry(entry: object) -> None:
    pass


async def _async_generator(entry: object) -> AsyncIterator[object]:
    yield entry


class _AsyncMethod:
    async def handle(self, entry: object) -> None:
        pass


@pytest.mark.parametrize(
    "callback",
    [
        _async_on_entry,
        _AsyncCallable(),
        functools.partial(_async_on_entry),
        functools.partial(_AsyncCallable()),
        _AsyncMethod().handle,
        _async_generator,
    ],
    ids=[
        "function",
        "callable_object",
        "partial",
        "partial_of_callable_object",
        "bound_method",
        "async_generator",
    ],
)
def test_async_on_entry_is_refused(server: FakeAdbServer, callback: object) -> None:
    """An async callback would never be awaited: it fails before anything runs."""
    (device,) = attach(server, "a")
    before = list(server.requests)
    with pytest.raises(TypeError, match=r"never be awaited.*astream"):
        device.stream(on_entry=callback)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="never be awaited"):
        stream([device], on_entry=callback)  # ty: ignore[invalid-argument-type]
    assert server.requests == before


def _sync_on_entry(entry: object) -> None:
    pass


class _SyncPartial(functools.partial):
    """A partial subclass whose own synchronous __call__ wraps an async function."""

    def __call__(self, *args: object, **kwargs: object) -> None:
        del args, kwargs


class _NeedsInstance:
    """A synchronous callable whose __call__ is a descriptor needing an instance."""

    class _Call:
        def __get__(self, obj: object, owner: object = None) -> object:
            if obj is None:
                raise AttributeError("__call__ needs an instance")
            return lambda _entry: None

    __call__ = _Call()


@pytest.mark.parametrize(
    "callback",
    [
        _sync_on_entry,
        print,
        list,
        unittest.mock.Mock(spec=_sync_on_entry),
        unittest.mock.MagicMock(spec=_sync_on_entry),
        functools.partial(_sync_on_entry),
        _SyncPartial(_async_on_entry),
        _NeedsInstance(),
    ],
    ids=[
        "function",
        "builtin",
        "class",
        "mock",
        "magicmock",
        "partial",
        "partial_subclass_with_sync_call",
        "descriptor_call",
    ],
)
def test_sync_on_entry_is_accepted(server: FakeAdbServer, callback: object) -> None:
    """Synchronous callables, mocks included, still make a stream."""
    (device,) = attach(server, "a")
    device.stream(on_entry=callback)  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize("reconnect", [0, 0.0, 1, 59.5, math.inf, 10**400])
def test_reconnect_accepts_zero_numbers_and_infinity(
    server: FakeAdbServer, mode: Mode, reconnect: float
) -> None:
    (device,) = attach(server, "a")
    mode.device_stream(device, reconnect=reconnect)
    mode.stream([device], reconnect=reconnect)


def test_buffer_limits_at_their_minimum_are_accepted(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    mode.device_stream(device, buffer_lines=1, buffer_bytes=65536)


def test_devices_must_be_a_non_empty_iterable_of_devices_or_strings(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    with pytest.raises(ValueError, match="empty"):
        mode.stream([])
    with pytest.raises(ValueError, match="serial"):
        mode.stream([device, device])
    with pytest.raises(ValueError, match="serial"):
        mode.stream([device, "a"])
    with pytest.raises(TypeError):
        mode.stream("a")
    with pytest.raises(TypeError):
        mode.stream(5)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        mode.stream([device, 5])  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError):
        mode.stream([None])  # ty: ignore[invalid-argument-type]


def test_serial_strings_become_devices(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    attach(server, "a", "b")
    monkeypatch.setenv("ADB_SERVER_SOCKET", server.address)
    s = mode.stream(["a", "b"])
    assert s.serials == ("a", "b")
    with pytest.raises(ValueError, match="serial"):
        mode.stream(["a", "a"])
    with pytest.raises(LogprobeError) as info:
        mode.stream(["a", "nope"])
    assert info.value.code == "device_not_found"


def test_the_stream_is_not_started_and_connects_to_nothing(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    before = list(server.requests)
    s = mode.device_stream(device, level="W", tag="x", message="m", pid=1)
    assert isinstance(mode.unwrap(s), mode.cls)
    assert s.serials == ("a",)
    assert server.requests == before
    assert server.records == []
    assert stream_threads() == []
    assert s.summary.devices[0].ended_at is None


@pytest.mark.parametrize(
    "kwargs",
    [
        {"package": "com.example"},
        {"package": ["com.a", "com.b"]},
        {"where": Package("com.example")},
        {"where": And(Tag("x"), Package("com.example"))},
        {"where": Not(Package("com.example"))},
        {"where": Tag("x"), "package": "com.example"},
    ],
)
def test_package_conditions_are_accepted_and_connect_to_nothing_before_start(
    server: FakeAdbServer, mode: Mode, kwargs: dict[str, Any]
) -> None:
    (device,) = attach(server, "a")
    before = list(server.requests)
    for s in (mode.device_stream(device, **kwargs), mode.stream([device], **kwargs)):
        assert s._core.units[0].attributor is not None
    assert server.requests == before
    assert server.records == []


def test_public_names() -> None:
    assert {"LogStream", "stream"} <= set(logprobe.__all__)
    assert logprobe.stream is _stream.stream


# --- reading -----------------------------------------------------------------


def test_the_logcat_command_reads_the_backlog_in_the_live_format(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 2))]))
    s = mode.device_stream(device).start()
    got, error = collect(s)
    assert got == names(0, 2)
    assert error is not None
    assert program_of(server.records[0].command) == "getprop ro.build.version.sdk"
    command = program_of(server.records[1].command)
    assert command == "logcat -v threadtime -v year -v usec -v zone -v uid"


def test_entries_carry_the_serial_and_items_yields_them(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", lines(0, 3))]))
    s = mode.device_stream(device).start()
    got = []
    with pytest.raises(LogprobeError):
        got.extend(s.items())
    assert [type(item) for item in got] == [LogEntry] * 3
    assert {item.serial for item in got if isinstance(item, LogEntry)} == {"a"}
    assert not any(isinstance(item, Gap) for item in got)


def test_the_condition_filters_and_the_counts_follow_the_feeder(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    data = (
        b"--------- beginning of main\n"
        + lines(0, 3, level="I")
        + lines(3, 2, level="W")
        + logline(5, level="I", message="x" * 70_000)
    )
    server.add_sequence("logcat", ShellScript(steps=[("stdout", data)]))
    s = mode.device_stream(device, level="W").start()
    got, _ = collect(s)
    assert got == ["m3", "m4"]
    summary = s.summary.devices[0]
    # Lines the condition removed (and the divider) still count as lines; a
    # removed line that was cut still counts as truncated.
    assert (summary.lines, summary.entries, summary.truncated) == (7, 2, 1)
    assert summary.unparsed == 0
    assert summary.flush == "not_requested"
    assert summary.gaps == summary.lost == summary.reconnects == 0
    assert summary.unattributed == 0


def test_unparsed_lines_are_counted_and_delivered(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    data = lines(0, 1) + b"this is not a log line\n" + lines(1, 1)
    server.add_sequence("logcat", ShellScript(steps=[("stdout", data)]))
    s = mode.device_stream(device).start()
    got = []
    with contextlib.suppress(LogprobeError):
        got.extend(entry for entry in s)
    assert [entry.parsed for entry in got] == [True, False, True]
    assert [entry.time_source for entry in got] == ["device", "host", "device"]
    summary = s.summary.devices[0]
    assert (summary.lines, summary.entries, summary.unparsed) == (3, 3, 1)
    assert not summary.complete


def test_a_condition_with_where_and_shortcuts(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    data = lines(0, 2, tag="keep") + lines(2, 2, tag="drop")
    server.add_sequence("logcat", ShellScript(steps=[("stdout", data)]))
    s = mode.device_stream(device, Tag("keep"), message="m1").start()
    got, _ = collect(s)
    assert got == ["m1"]


def test_multiple_devices_keep_each_devices_order_and_serials(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    # Both connections stay open: a device that ended would stop the stream,
    # and a stop leaves what the other reader has not read yet unread.
    devices = attach(server, "a", "b")
    for serial in ("a", "b"):
        data = b"".join(logline(n, tag=serial) for n in range(300))
        server.add_sequence("logcat", hold(serial, data), serial=serial)
    s = mode.stream(devices).start()
    entries: list[LogEntry] = []
    with kill_if_hung(s):
        for entry in s:
            entries.append(entry)
            if len(entries) == 600:
                s.stop()
        s.join(GUARD)
    for serial in ("a", "b"):
        mine = [e for e in entries if e.serial == serial]
        assert [e.message for e in mine] == names(0, 300)
        assert {e.tag for e in mine} == {serial}
    assert s.serials == ("a", "b")
    assert [d.serial for d in s.summary.devices] == ["a", "b"]
    assert [d.lines for d in s.summary.devices] == [300, 300]


def test_both_devices_connections_open_after_all_preparation(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    devices = attach(server, "a", "b")
    for serial in ("a", "b"):
        server.add_sequence("logcat", hold(serial), serial=serial)
    s = mode.stream(devices).start()
    s.stop()
    s.join()
    steps = [
        r
        for r in server.requests
        if r.startswith(("host-serial:", "host:transport:", "shell"))
    ]
    kinds = [r.split(":")[0].split(",")[0] for r in steps]
    # Each device's preparation (features, getprop, then who it is) comes before any
    # logcat connection opens.
    first_logcat = next(i for i, r in enumerate(steps) if "exec logcat" in r)
    assert kinds[:first_logcat].count("host-serial") == 2
    assert set(kinds[first_logcat:]) <= {"host", "shell"}
    prepared = [r for r in steps[:first_logcat] if r.startswith("shell")]
    commands = [r.rsplit("exec ", 1)[1] for r in prepared]
    assert (
        commands
        == ["getprop ro.build.version.sdk"] * 2 + [shlex.join(READ_IDENTITY)] * 2
    )
    assert [r.serial for r in server.identity_reads] == ["a", "b"]
    assert [r for r in steps if r.startswith("host-serial:")] == [
        "host-serial:a:features",
        "host-serial:b:features",
    ]


# --- limits and backpressure --------------------------------------------------


def test_backpressure_makes_the_reader_wait_and_loses_nothing(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    batches = [lines(i * 20, 20) for i in range(5)]
    steps: list[Any] = []
    for number, batch in enumerate(batches):
        steps += [("stdout", batch), Wait(f"b{number}")]
    server.add_sequence("logcat", ShellScript(steps=steps, exit_status=0))
    s = mode.device_stream(device, buffer_lines=20).start()
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 20)
    server.release("b0")
    # The second batch finds the queue at its cap and waits (nobody consumes).
    wait_until(lambda: outbox.waiting == 1)
    assert outbox.pending_lines == 20
    for number in range(1, 5):
        server.release(f"b{number}")
    got, error = collect(s)
    assert got == names(0, 100)
    assert error is not None
    assert outbox.backpressure()["a"] > 0


def test_the_byte_limit_applies_to_the_charged_input_bytes(
    server: FakeAdbServer,
    mode: Mode,
) -> None:
    (device,) = attach(server, "a")
    # Two batches stay under the cap one by one (each below 64 KiB) and reach it
    # together; the charge of a batch is its input bytes.
    big = b"".join(logline(n, message="y" * 1200) for n in range(30))
    size = len(big)
    assert size < 65536 <= 2 * size
    steps: list[Any] = []
    for number in range(4):
        steps += [("stdout", big), Wait(f"c{number}")]
    server.add_sequence("logcat", ShellScript(steps=steps, exit_status=0))
    s = mode.device_stream(device, buffer_bytes=65536).start()
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_bytes == size)
    server.release("c0")
    wait_until(lambda: outbox.pending_bytes == 2 * size)
    server.release("c1")
    wait_until(lambda: outbox.waiting == 1)  # the third batch waits for room
    assert outbox.pending_bytes == 2 * size
    server.release("c2")
    server.release("c3")
    got, _ = collect(s)
    assert len(got) == 4 * 30


def test_the_limits_are_shared_by_all_devices(
    server: FakeAdbServer, mode: Mode
) -> None:
    devices = attach(server, "a", "b")
    for serial in ("a", "b"):
        server.add_sequence(
            "logcat",
            ShellScript(
                steps=[("stdout", lines(0, 10)), Wait(f"more-{serial}")],
                exit_status=0,
            ),
            serial=serial,
        )
    s = mode.stream(devices, buffer_lines=1).start()
    outbox = s._core.outbox
    # The first chunk is admitted whatever its size; the other device waits.
    wait_until(lambda: outbox.waiting == 1 and outbox.pending_lines == 10)
    server.release("more-a")
    server.release("more-b")
    got, _ = collect(s)
    assert sorted(got) == sorted(names(0, 10) * 2)


def test_a_large_chunk_is_not_starved_by_small_ones(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A chunk above the cap still gets in while a later small chunk waits.

    The arrival order itself is pinned in test_outbox.
    """
    devices = attach(server, "a", "b")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[Wait("a-go"), ("stdout", lines(0, 100)), Wait("a-end", live=True)]
        ),
        serial="a",
    )
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[
                ("stdout", lines(0, 5)),
                Wait("b-late"),
                ("stdout", logline(5, message="late")),
                Wait("b-end", live=True),
            ]
        ),
        serial="b",
    )
    s = mode.stream(devices, buffer_lines=5).start()
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 5)  # b fills the queue to its cap
    admitted: list[int] = []  # the lines of each chunk let in from now on
    admit = outbox._admit

    def recording_admit(segments: Sequence[object], lines: int, charge: int) -> None:
        admitted.append(lines)
        admit(segments, lines, charge)

    monkeypatch.setattr(outbox, "_admit", recording_admit)
    server.release("a-go")
    wait_until(lambda: outbox.waiting == 1)  # a's chunk is above the cap and waits
    server.release("b-late")
    wait_until(lambda: outbox.waiting == 2)  # b's small chunk lines up behind it
    got: list[tuple[str | None, str]] = []
    with kill_if_hung(s):
        for entry in s:
            got.append((entry.serial, entry.message))
            if len(got) == 106:
                s.stop()
    assert len(got) == 106
    # The case only holds if a's lines reached the queue as a chunk above the cap.
    assert max(admitted) > 5
    assert got[:5] == [("b", message) for message in names(0, 5)]
    assert got.index(("b", "late")) > min(
        position for position, (who, _) in enumerate(got) if who == "a"
    )
    assert [message for who, message in got if who == "a"] == names(0, 100)
