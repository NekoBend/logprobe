"""Isolated-process uid names on Android 8 and 9: the device's API level decides.

Android 8.0 to 9 (API levels 26 to 28) start isolated uids at 99000, later
releases at 90000. A dump, a snapshot and a stream read the device's API level
once (``getprop ro.build.version.sdk``) and read ``u<user>_i<n>`` with the
device's start; a level that cannot be read keeps 90000 without failing. Files
and text have no device and keep 90000. The fake adb server plays the device.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, NoReturn

import pytest

import logprobe
from logprobe import (
    Device,
    DumpResult,
    LogEntry,
    LogprobeError,
    Uid,
    _aadb,
    _adb,
    _adump,
    _dump,
    _marks,
    _resume,
)
from logprobe._feed import Feeder
from logprobe._parse.uid import isolated_start, parse_uid
from tests.fake_adb_server import FakeAdbServer, ShellScript, Wait, program_of
from tests.stream_support import (
    GUARD,
    attach,
    hold,
    kill_if_hung,
    wait_until,
)
from tests.stream_support import no_threads_left as no_threads_left
from tests.stream_support import single_connection as single_connection

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine
    from pathlib import Path

    from logprobe._parse import ParseContext
    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

SERIAL = "a"
#: One tick of the monotonic clock: an asyncio timer can fire this much early.
TICK = time.get_clock_info("monotonic").resolution
SDK = "getprop ro.build.version.sdk"
LOGCAT = "logcat"
#: An isolated process of user 0 with offset 5, and an app uid beside it.
ISOLATED_LINE = b"2026-11-16 12:00:00.000001 +0900 u0_i5  100  101 I T: iso\n"
APP_LINE = b"2026-11-16 12:00:00.000002 +0900 u0_a5  200  201 I T: app\n"
LINES = ISOLATED_LINE + APP_LINE

# (what getprop prints, its exit status, the uid of u0_i5)
READ_LEVELS = [
    pytest.param(b"26\n", 0, 99005, id="api26"),
    pytest.param(b"27\n", 0, 99005, id="api27"),
    pytest.param(b"28\n", 0, 99005, id="api28"),
    pytest.param(b"29\n", 0, 90005, id="api29"),
    pytest.param(b"36\n", 0, 90005, id="api36"),
    pytest.param(b"", 0, 90005, id="empty"),
    pytest.param(b"oreo\n", 0, 90005, id="not-a-number"),
    pytest.param(b"28\n", 1, 90005, id="exit-status-1"),
    pytest.param(b"28\n", None, 90005, id="no-exit-status"),
]


def api_level(fake: FakeAdbServer, stdout: bytes, exit_status: int | None = 0) -> None:
    """Make ``getprop ro.build.version.sdk`` print ``stdout`` and exit so."""
    steps: list[Any] = [("stdout", stdout)] if stdout else []
    fake.add_sequence(SDK, ShellScript(steps=steps, exit_status=exit_status))


def ran(fake: FakeAdbServer) -> list[str]:
    """The program of every shell command the fake served, in order."""
    return [program_of(record.command) for record in fake.records]


def uid_of(entries: list[LogEntry] | tuple[LogEntry, ...], message: str) -> int | None:
    (entry,) = [entry for entry in entries if entry.message == message]
    return entry.uid


def drain(s: StreamLike) -> list[LogEntry]:
    """The entries of ``s`` until it ends; a logcat that ended is no failure here."""
    got: list[LogEntry] = []
    with contextlib.suppress(LogprobeError):
        got.extend(s)
    return got


def run[T](scenario: Coroutine[object, object, T]) -> T:
    """Run ``scenario`` on a fresh event loop; a hang fails after ``GUARD`` s."""

    async def guarded() -> T:
        async with asyncio.timeout(GUARD):
            return await scenario

    return asyncio.run(guarded())


@pytest.fixture
def device(fake: FakeAdbServer) -> Device:
    (made,) = attach(fake, SERIAL)
    return made


type Dump = Callable[..., list[LogEntry]]
type Snapshot = Callable[..., DumpResult]


@pytest.fixture(params=["blocking", "async"])
def dump(request: pytest.FixtureRequest) -> Dump:
    """``Device.dump``, or ``Device.adump`` run on a fresh event loop."""
    if request.param == "blocking":
        return lambda device, *args, **kwargs: device.dump(*args, **kwargs)
    return lambda device, *args, **kwargs: run(device.adump(*args, **kwargs))


@pytest.fixture(params=["blocking", "async"])
def snapshot(request: pytest.FixtureRequest) -> Snapshot:
    """``Device.snapshot``, or ``Device.asnapshot`` run on a fresh event loop."""
    if request.param == "blocking":
        return lambda device, *args, **kwargs: device.snapshot(*args, **kwargs)
    return lambda device, *args, **kwargs: run(device.asnapshot(*args, **kwargs))


# --- the reading itself --------------------------------------------------------


@pytest.mark.parametrize(
    ("sdk", "start"),
    [
        (None, 90000),
        (24, 90000),
        (25, 90000),
        (26, 99000),
        (27, 99000),
        (28, 99000),
        (29, 90000),
        (30, 90000),
        (36, 90000),
    ],
)
def test_isolated_start_follows_the_api_level(sdk: int | None, start: int) -> None:
    assert isolated_start(sdk) == start


@pytest.mark.parametrize(
    ("token", "isolated", "uid"),
    [
        ("u0_i5", 90000, 90005),
        ("u0_i5", 99000, 99005),
        ("u9_i9", 99000, 999009),
        ("u0_i999", 99000, 99999),  # the last isolated id
        ("u0_i1000", 99000, None),  # would be user 1's uid 0
        ("u3_i1000", 99000, None),
        ("u0_i9999", 90000, 99999),  # with 90000 as before: no bound
        ("u0_i10000", 90000, 100000),
        ("u0_i99999", 90000, 189999),
        ("u0_a5", 99000, 10005),  # app names do not depend on it
        ("root", 99000, 0),
        ("99005", 90000, 99005),  # numbers neither
    ],
)
def test_parse_uid_reads_isolated_names_with_the_start_given(
    token: str, isolated: int, uid: int | None
) -> None:
    assert parse_uid(token, isolated) == uid


def test_parse_uid_defaults_to_the_android_10_start() -> None:
    assert parse_uid("u0_i5") == 90005


def test_parse_lines_and_read_file_keep_90000(tmp_path: Path) -> None:
    text = LINES.decode()
    entries = list(logprobe.parse_lines(text.splitlines()))
    assert [(e.uid, e.uid_raw) for e in entries] == [(90005, "u0_i5"), (10005, "u0_a5")]
    path = tmp_path / "log.txt"
    path.write_bytes(LINES)
    read = list(logprobe.read_file(path))
    assert [(e.uid, e.uid_raw) for e in read] == [(90005, "u0_i5"), (10005, "u0_a5")]


# --- dumps and snapshots ------------------------------------------------------------


@pytest.mark.parametrize(("stdout", "exit_status", "uid"), READ_LEVELS)
def test_dump_reads_isolated_names_with_the_devices_start(
    fake: FakeAdbServer,
    device: Device,
    dump: Dump,
    stdout: bytes,
    exit_status: int | None,
    uid: int,
) -> None:
    api_level(fake, stdout, exit_status)
    fake.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    entries = dump(device)
    assert uid_of(entries, "iso") == uid
    assert uid_of(entries, "app") == 10005
    assert {e.uid_raw for e in entries} == {"u0_i5", "u0_a5"}
    commands = ran(fake)
    assert [c.split()[0] for c in commands] == ["getprop", "logcat"]
    assert commands[0] == SDK


@pytest.mark.parametrize(("stdout", "exit_status", "uid"), READ_LEVELS)
def test_snapshot_reads_isolated_names_with_the_devices_start(
    fake: FakeAdbServer,
    device: Device,
    snapshot: Snapshot,
    stdout: bytes,
    exit_status: int | None,
    uid: int,
) -> None:
    api_level(fake, stdout, exit_status)
    fake.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    result = snapshot(device)
    assert result.complete
    assert uid_of(result.entries, "iso") == uid
    assert [c.split()[0] for c in ran(fake)] == ["getprop", "logcat"]


def test_dump_uid_condition_matches_the_corrected_uid_on_api_28(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    api_level(fake, b"28\n")
    fake.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    assert [e.message for e in dump(device, Uid(99005))] == ["iso"]


def test_dump_uid_condition_does_not_match_99005_on_api_29(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    api_level(fake, b"29\n")
    fake.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    assert dump(device, Uid(99005)) == []


def test_dump_goes_on_when_getprop_takes_too_long(
    fake: FakeAdbServer,
    device: Device,
    dump: Dump,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A getprop past its limit gives 90000, a DEBUG line and no error."""
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 0.3)
    fake.add_sequence(SDK, ShellScript(steps=[Wait("sdk")]))
    fake.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    caplog.set_level(logging.DEBUG, logger="logprobe")
    try:
        entries = dump(device)
    finally:
        fake.release("sdk")
    assert uid_of(entries, "iso") == 90005
    notes = [r for r in caplog.records if "could not read the API level" in r.message]
    assert [(r.levelno, r.name) for r in notes] == [(logging.DEBUG, "logprobe._dump")]
    assert "timed out" in notes[0].message
    assert [c.split()[0] for c in ran(fake)] == ["getprop", "logcat"]


class SteppingClock:
    """A ``monotonic`` that moves ``step`` seconds on every read."""

    def __init__(self, start: float = 100.0, step: float = 0.002) -> None:
        self.now = start
        self.step = step

    def __call__(self) -> float:
        now = self.now
        self.now += self.step
        return now


def probe(mode: str, deadline: _dump.Deadline) -> int:
    """Run the dump's API level probe of the blocking or the asyncio dump."""
    address = _adb.ServerAddress("127.0.0.1", 1, is_default=False)  # patched out
    if mode == "blocking":
        return _dump._read_isolated_start(address, SERIAL, deadline)
    return run(_adump._read_isolated_start(address, SERIAL, deadline))


def time_out_at_once(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Make run_shell and arun_shell time out at once, as a timer that fires a
    little early would; return the list of the limits they were given."""
    limits: list[float] = []

    def timed_out(*args: Any, **_kwargs: Any) -> NoReturn:  # noqa: ANN401
        limits.append(args[3])
        raise TimeoutError

    async def atimed_out(*args: Any, **kwargs: Any) -> NoReturn:  # noqa: ANN401
        timed_out(*args, **kwargs)

    monkeypatch.setattr(_adb, "run_shell", timed_out)
    monkeypatch.setattr(_aadb, "arun_shell", atimed_out)
    return limits


@pytest.mark.parametrize("mode", ["blocking", "async"])
@pytest.mark.parametrize(
    ("left", "dump_timeout"),
    [(5.0015, False), (4.999, True)],
    ids=["command-limit", "dump-deadline"],
)
def test_the_probe_limit_and_its_source_come_from_one_clock_read(
    monkeypatch: pytest.MonkeyPatch, mode: str, left: float, *, dump_timeout: bool
) -> None:
    """The clock moves 2 ms on every read, across the 5 s command limit.

    Whatever limit the command gets decides what its timeout means: the
    command's own limit keeps 90000, the dump's deadline is the dump's timeout.
    """
    monkeypatch.setattr(_dump, "monotonic", SteppingClock())
    limits = time_out_at_once(monkeypatch)
    deadline = _dump.Deadline(left, start=100.0)  # the first read is 100.0
    if dump_timeout:
        with pytest.raises(logprobe.DumpTimeoutError):
            probe(mode, deadline)
        assert limits == [pytest.approx(left)]
    else:
        assert probe(mode, deadline) == 90000
        assert limits == [_marks.COMMAND_LIMIT]


@pytest.mark.parametrize("mode", ["blocking", "async"])
def test_a_probe_cut_by_the_dump_deadline_is_its_timeout_before_logcat(
    fake: FakeAdbServer,
    device: Device,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """A probe timer that fires before the deadline passed (the clock is
    frozen here) still ends the dump with its timeout; logcat never opens."""
    monkeypatch.setattr(_dump, "monotonic", lambda: 100.0)
    limits = time_out_at_once(monkeypatch)
    opened: list[object] = []
    monkeypatch.setattr(_dump, "_open", lambda *args: opened.append(args))
    monkeypatch.setattr(_adump, "_open", lambda *args: opened.append(args))
    deadline = _dump.Deadline(4.999, start=100.0)
    address = device._address

    def dump() -> object:
        if mode == "blocking":
            return _dump.run_dump(address, SERIAL, None, None, deadline=deadline)
        return run(_adump.arun_dump(address, SERIAL, None, None, deadline=deadline))

    with pytest.raises(logprobe.DumpTimeoutError, match=r"within 4\.999 seconds"):
        dump()
    assert limits == [pytest.approx(4.999)]
    assert opened == []
    assert ran(fake) == []  # the probe never reached the fake: it was patched


def test_dump_timeout_covers_a_hanging_getprop(
    fake: FakeAdbServer,
    device: Device,
    dump: Dump,
    request: pytest.FixtureRequest,
) -> None:
    """The dump's own ``timeout`` still bounds the call; logcat never runs.

    The asyncio dump's timer may fire up to a clock tick early; that is still
    the dump's timeout, not a getprop that failed.
    """
    fake.add_sequence(SDK, ShellScript(steps=[Wait("sdk")]))
    early = TICK if request.node.callspec.params["dump"] == "async" else 0.0
    began = time.monotonic()
    try:
        with pytest.raises(logprobe.DumpTimeoutError, match=r"within 0\.3 seconds"):
            dump(device, timeout=0.3)
    finally:
        fake.release("sdk")
    elapsed = time.monotonic() - began
    assert 0.3 - early <= elapsed < 0.3 + 1.0
    assert ran(fake) == [SDK]


def test_snapshot_returns_the_timeout_during_getprop(
    fake: FakeAdbServer, device: Device, snapshot: Snapshot
) -> None:
    """A snapshot does not raise the dump's timeout: it returns it."""
    fake.add_sequence(SDK, ShellScript(steps=[Wait("sdk")]))
    try:
        result = snapshot(device, timeout=0.3)
    finally:
        fake.release("sdk")
    assert isinstance(result.error, logprobe.DumpTimeoutError)
    assert result.entries == ()
    assert not result.complete
    assert ran(fake) == [SDK]


def test_dump_logs_nothing_when_the_level_is_read(
    fake: FakeAdbServer, device: Device, dump: Dump, caplog: pytest.LogCaptureFixture
) -> None:
    api_level(fake, b"28\n")
    fake.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    caplog.set_level(logging.DEBUG, logger="logprobe")
    dump(device)
    assert [r for r in caplog.records if "API level" in r.message] == []


def test_dump_with_a_package_term_attributes_after_the_level(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    """getprop runs before the package list; the isolated line has no package."""
    api_level(fake, b"28\n")
    fake.answer("pm list packages", b"package:com.example uid:10005\n")
    fake.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    entries = dump(device, package="com.example")
    assert [(e.message, e.uid) for e in entries] == [("app", 10005)]
    assert [c.split()[0] for c in ran(fake)] == ["getprop", "pm", "logcat"]


# --- streams --------------------------------------------------------------------


@pytest.mark.parametrize(("stdout", "exit_status", "uid"), READ_LEVELS)
def test_stream_reads_isolated_names_with_the_devices_start(
    server: FakeAdbServer,
    mode: Mode,
    stdout: bytes,
    exit_status: int | None,
    uid: int,
) -> None:
    api_level(server, stdout, exit_status)
    server.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    s = mode.stream(attach(server, SERIAL))
    with kill_if_hung(s), s:
        entries = drain(s)
    assert uid_of(entries, "iso") == uid
    assert uid_of(entries, "app") == 10005
    assert [c.split()[0] for c in ran(server)] == ["getprop", "logcat"]


@pytest.mark.parametrize("sdk", [b"28\n", b"29\n"])
def test_device_stream_uid_condition_follows_the_level(
    server: FakeAdbServer, mode: Mode, sdk: bytes
) -> None:
    api_level(server, sdk)
    server.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    (device,) = attach(server, SERIAL)
    s = mode.device_stream(device, where=Uid(99005))
    with kill_if_hung(s), s:
        got = [entry.message for entry in drain(s)]
    assert got == (["iso"] if sdk == b"28\n" else [])


@pytest.mark.parametrize("detect_skips", [False, True])
def test_stream_sends_getprop_once_per_device(
    server: FakeAdbServer, mode: Mode, *, detect_skips: bool
) -> None:
    """With ``detect_skips`` the level read for it is the one used: one getprop."""
    api_level(server, b"28\n")
    server.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    s = mode.stream(attach(server, SERIAL), detect_skips=detect_skips)
    with kill_if_hung(s), s:
        entries = drain(s)
    assert uid_of(entries, "iso") == 99005
    assert ran(server).count(SDK) == 1
    assert [c.split()[0] for c in ran(server)] == ["getprop", "logcat"]


def test_stream_reads_each_devices_own_level(server: FakeAdbServer, mode: Mode) -> None:
    for serial, sdk in (("a", b"28\n"), ("b", b"36\n")):
        server.add_sequence(SDK, ShellScript(steps=[("stdout", sdk)]), serial=serial)
        line = ISOLATED_LINE.replace(b"iso", serial.encode())
        server.add_sequence(LOGCAT, hold(serial, line), serial=serial)
    s = mode.stream(attach(server, "a", "b"))
    got: dict[str, int | None] = {}
    with kill_if_hung(s), s:
        for entry in s:
            got[entry.message] = entry.uid
            if len(got) == 2:
                s.stop()
    assert got == {"a": 99005, "b": 90005}
    sdk_serials = sorted(
        r.serial or "" for r in server.records if r.command.endswith(SDK)
    )
    assert sdk_serials == ["a", "b"]


def test_stream_keeps_the_level_after_a_reconnect(
    server: FakeAdbServer, mode: Mode
) -> None:
    """The level is read at the start only; the next connection keeps it."""
    api_level(server, b"28\n")
    second = ISOLATED_LINE.replace(b"12:00:00.000001", b"12:00:01.000000").replace(
        b"iso", b"again"
    )
    server.add_sequence(
        LOGCAT,
        ShellScript(steps=[("stdout", ISOLATED_LINE)]),  # ends: a reconnect
        ShellScript(steps=[("stdout", ISOLATED_LINE + second)]),
    )
    s = mode.stream(attach(server, SERIAL), reconnect=30.0)
    with kill_if_hung(s), s:
        got: dict[str, int | None] = {}
        for entry in s:
            got[entry.message] = entry.uid
            if entry.message == "again":
                s.stop()
    assert got == {"iso": 99005, "again": 99005}
    assert ran(server).count(SDK) == 1


def test_stream_goes_on_when_getprop_takes_too_long(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A getprop past its limit gives 90000 and one DEBUG line, not an error."""
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 0.3)
    server.add_sequence(SDK, ShellScript(steps=[Wait("sdk")]))
    server.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    caplog.set_level(logging.DEBUG, logger="logprobe")
    s = mode.stream(attach(server, SERIAL))
    try:
        with kill_if_hung(s), s:
            entries = drain(s)
    finally:
        server.release("sdk")
    assert uid_of(entries, "iso") == 90005
    notes = [r for r in caplog.records if "could not read the API level" in r.message]
    assert [r.levelno for r in notes] == [logging.DEBUG]
    assert "timed out" in notes[0].message
    assert [c.split()[0] for c in ran(server)] == ["getprop", "logcat"]


def test_stream_with_detect_skips_logs_only_its_own_warning(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    """An unreadable level is told once, by ``detect_skips``'s WARNING."""
    api_level(server, b"", exit_status=1)
    server.add_sequence(LOGCAT, ShellScript(steps=[("stdout", LINES)]))
    caplog.set_level(logging.DEBUG, logger="logprobe")
    s = mode.stream(attach(server, SERIAL), detect_skips=True)
    with kill_if_hung(s), s:
        entries = drain(s)
    assert uid_of(entries, "iso") == 90005
    notes = [r for r in caplog.records if "could not read the API level" in r.message]
    assert [r.levelno for r in notes] == [logging.WARNING]


def test_stream_summary_counts_isolated_lines_on_api_28(
    server: FakeAdbServer, mode: Mode
) -> None:
    """With a package term, the corrected uid is still an isolated one."""
    api_level(server, b"28\n")
    server.answer("pm list packages", b"package:com.example uid:10005\n")
    server.answer("date +%s", b"1763262000\n")
    server.add_sequence(LOGCAT, hold(SERIAL, LINES))
    s = mode.stream(attach(server, SERIAL), package="com.example")
    with kill_if_hung(s), s:
        got: list[tuple[str, int | None]] = []
        for entry in s:
            got.append((entry.message, entry.uid))
            wait_until(lambda: s.summary.devices[0].lines == 2)
            s.stop()
    assert got == [("app", 10005)]
    assert s.summary.devices[0].isolated == 1
    assert [c.split()[0] for c in ran(server)] == ["date", "pm", "getprop", "logcat"]


def start_steps(server: FakeAdbServer) -> list[str]:
    """The start's requests in order: the features check and each shell program."""
    steps: list[str] = []
    for request in list(server.requests):
        if request.startswith("host-serial:") and request.endswith(":features"):
            steps.append("features")
        elif request.startswith("shell"):
            steps.append(request.split("exec ", 1)[1].split()[0])
    return steps


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        # main: features, date, log; getprop comes after the marker
        ({"since": "now"}, ["features", "date", "log", "getprop", "logcat"]),
        # main: features, pm, date, log
        (
            {"since": "now", "package": "com.example"},
            ["features", "pm", "date", "log", "getprop", "logcat"],
        ),
        # main: features, date, pm
        (
            {"package": "com.example"},
            ["features", "date", "pm", "getprop", "logcat"],
        ),
        # main's position with detect_skips: right after the features check
        (
            {"since": "now", "detect_skips": True},
            ["features", "getprop", "date", "log", "logcat"],
        ),
    ],
    ids=["since-now", "since-now-package", "package", "since-now-detect-skips"],
)
def test_stream_start_sends_getprop_after_mains_start_commands(
    server: FakeAdbServer, mode: Mode, kwargs: dict[str, object], expected: list[str]
) -> None:
    """Without ``detect_skips`` getprop does not delay the clock or the marker."""
    api_level(server, b"28\n")
    server.answer("date +%s", b"1763262000\n")
    server.answer("pm list packages", b"package:com.example uid:10005\n")
    server.add_sequence(LOGCAT, hold(SERIAL))
    s = mode.stream(attach(server, SERIAL), **kwargs)
    with kill_if_hung(s):
        s.start()
        s.stop()
        s.join(GUARD)
    assert start_steps(server) == expected
    if "since" in kwargs:
        assert len(server.logged) == 1  # the start marker


def test_resume_planning_parses_the_history_with_the_feeders_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The history the replay check is built from is read as the feeder reads."""
    feeder = Feeder(SERIAL)
    feeder.use_isolated_start(99000)
    feeder.feed(ISOLATED_LINE)
    starts: list[int] = []
    original = _resume.ParseContext

    def recording(**kwargs: Any) -> ParseContext:  # noqa: ANN401
        made = original(**kwargs)
        starts.append(made.isolated_start)
        return made

    monkeypatch.setattr(_resume, "ParseContext", recording)
    plan = _resume.plan_resume(feeder, "disconnected", datetime.now(UTC))
    assert plan.check is not None
    assert starts == [99000]
