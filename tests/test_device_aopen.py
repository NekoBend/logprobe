"""Device.aopen: creating a Device on asyncio, checked against Device(...).

Most tests build the same device both ways, against the fake adb server, and
compare the result or the error. The server start is faked on both sides
(``subprocess.run`` and ``asyncio.create_subprocess_exec``), except in the two
tests marked "real child", which run a small Python script as ``adb`` to see
the real subprocess path end to end.
"""

from __future__ import annotations

import asyncio
import gc
import json
import os
import signal
import subprocess
import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest

from logprobe import Device, LogprobeError, _aadb, _adb
from logprobe._adb import address as adb_address
from logprobe._adb import server as adb_server_module
from tests.fake_adb_server import FakeAdbServer, free_port

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator
    from pathlib import Path

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

START_FAILED = "'adb start-server' failed"
SERVER_VARIABLES = (
    "ADB_SERVER_SOCKET",
    "ANDROID_ADB_SERVER_ADDRESS",
    "ANDROID_ADB_SERVER_PORT",
)


@pytest.fixture(autouse=True)
def clean_event_loops(caplog: pytest.LogCaptureFixture) -> Generator[None]:
    """Fail a test that leaves a pending task or an unclosed transport behind."""
    yield
    gc.collect()
    problems = [r.getMessage() for r in caplog.records if r.name == "asyncio"]
    assert problems == []


# A guard on every wait of these tests: a call that hangs fails the test.
GUARD = 30.0


def aopen(*args: object, **kwargs: object) -> Device:
    async def guarded() -> Device:
        async with asyncio.timeout(GUARD):
            return await Device.aopen(*args, **kwargs)  # ty: ignore[invalid-argument-type]

    return asyncio.run(guarded())


def comparable(details: dict[str, object]) -> dict[str, object]:
    """``details`` with the text of a failed connection attempt left out.

    That text comes from the operating system through two different calls
    (``socket.connect`` and asyncio's ``sock_connect``), so its wording may
    differ; every other detail must be equal. The error of a failed start is
    kept: both sides build it the same way.
    """
    result = dict(details)
    if "error" in result and result.get("reason") != START_FAILED:
        result["error"] = "<connection error>"
    return result


def outcome(make: Callable[[], Device]) -> tuple[object, ...]:
    """What building a device gave: its attributes, or the error."""
    try:
        device = make()
    except LogprobeError as error:
        return ("LogprobeError", error.code, error.message, comparable(error.details))
    except (TypeError, ValueError) as error:
        return (type(error).__name__, str(error))
    assert type(device) is Device
    return ("Device", vars(device))


def both(*args: object, **kwargs: object) -> tuple[object, ...]:
    """Build the device with ``Device(...)`` and ``Device.aopen(...)``; same result."""
    blocking = outcome(lambda: Device(*args, **kwargs))  # ty: ignore[invalid-argument-type]
    asynchronous = outcome(lambda: aopen(*args, **kwargs))
    assert asynchronous == blocking
    return blocking


def both_on(fake: FakeAdbServer, serial: object = None) -> tuple[object, ...]:
    result = both(serial, adb_server=fake.address, start_server=False)
    assert fake.requests == ["host:devices-l"] * 2
    return result


# --- selection ---------------------------------------------------------------


@pytest.mark.parametrize(
    ("devices", "environment_serial", "serial", "expected"),
    [
        ([("a", "device"), ("b", "device")], None, "b", ("Device", "b")),
        ([("a", "device")], None, "zzz", "device_not_found"),
        ([("a", "unauthorized")], None, "a", "device_unauthorized"),
        ([("a", "offline")], None, "a", "device_offline"),
        ([("a", "bootloader")], None, "a", "device_offline"),
        ([("a", "recovery")], None, "a", "device_offline"),
        ([("a", "device"), ("b", "device")], "b", None, ("Device", "b")),
        ([("a", "device"), ("b", "device")], "b", "a", ("Device", "a")),
        ([("a", "device")], "gone", None, "device_not_found"),
        ([("a", "unauthorized"), ("b", "device")], "a", None, "device_unauthorized"),
        ([("a", "offline"), ("b", "device")], "a", None, "device_offline"),
        ([("only", "device")], "", None, ("Device", "only")),
        ([("off", "offline"), ("ok", "device")], None, None, ("Device", "ok")),
        (
            [("a", "device"), ("b", "device"), ("c", "offline")],
            None,
            None,
            "multiple_devices",
        ),
        (
            [("a", "offline"), ("b", "unauthorized")],
            None,
            None,
            "device_unauthorized",
        ),
        ([("a", "offline")], None, None, "device_offline"),
        ([], None, None, "device_not_found"),
    ],
)
def test_selection_matches_device(
    fake: FakeAdbServer,
    monkeypatch: pytest.MonkeyPatch,
    devices: list[tuple[str, str]],
    environment_serial: str | None,
    serial: str | None,
    expected: tuple[str, str] | str,
) -> None:
    for name, state in devices:
        fake.add_device(name, state)
    if environment_serial is not None:
        monkeypatch.setenv("ANDROID_SERIAL", environment_serial)
    result = both_on(fake, serial)
    if isinstance(expected, tuple):
        assert result == (
            "Device",
            {
                "_address": _adb.ServerAddress(
                    "127.0.0.1", fake.port, is_default=False
                ),
                "serial": expected[1],
                "server": ("127.0.0.1", fake.port),
            },
        )
    else:
        assert result[:2] == ("LogprobeError", expected)


def test_result_is_an_ordinary_device(fake: FakeAdbServer) -> None:
    fake.add_device("a")
    fake.features["a"] = ["shell_v2"]
    device = aopen(adb_server=fake.address, start_server=False)
    assert type(device) is Device
    assert (device.serial, device.server) == ("a", ("127.0.0.1", fake.port))
    assert device.features() == frozenset({"shell_v2"})
    assert fake.requests == ["host:devices-l", "host-serial:a:features"]


# --- arguments and the environment -------------------------------------------


@pytest.mark.parametrize(
    "serial", ["a\0", "a\nb", "a\rb", "", 5], ids=["nul", "lf", "cr", "empty", "int"]
)
def test_bad_serial_matches_device(fake: FakeAdbServer, serial: object) -> None:
    fake.add_device("a")
    result = both(serial, adb_server=fake.address, start_server=False)
    assert result[0] == ("TypeError" if serial == 5 else "ValueError")
    assert fake.requests == []


@pytest.mark.parametrize(
    "adb_server",
    [5, "nonsense", "tcp:adb.example.invalid:5037", "tcp:127.0.0.1:0", "tcp:[::1]"],
)
def test_bad_server_argument_matches_device(adb_server: object) -> None:
    result = both(adb_server=adb_server, start_server=False)
    assert result[0] == ("TypeError" if adb_server == 5 else "ValueError")


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("ADB_SERVER_SOCKET", "garbage"),
        ("ADB_SERVER_SOCKET", "tcp:adb.example.invalid:5037"),
        ("ANDROID_ADB_SERVER_ADDRESS", "adb.example.invalid"),
        ("ANDROID_ADB_SERVER_PORT", "70000"),
    ],
)
def test_bad_environment_matches_device(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv(name, value)
    result = both(start_server=False)
    assert result[:2] == ("LogprobeError", "usage_error")


def test_server_socket_variable_is_used(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake.add_device("a")
    monkeypatch.setenv("ADB_SERVER_SOCKET", fake.address)
    assert both(start_server=False)[0] == "Device"


@pytest.fixture
def default_server(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeAdbServer]:
    """A fake server on the default address (its port moved off 5037)."""
    port = free_port()
    monkeypatch.setattr(adb_address, "DEFAULT_PORT", port)
    server = FakeAdbServer(port)
    server.add_device("a")
    server.start()
    try:
        yield server
    finally:
        server.stop()


def test_empty_variables_count_as_unset(
    default_server: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in (*SERVER_VARIABLES, "ANDROID_SERIAL"):
        monkeypatch.setenv(name, "")
    result = both(start_server=False)
    assert result == (
        "Device",
        {
            "_address": _adb.ServerAddress(
                "127.0.0.1", default_server.port, is_default=True
            ),
            "serial": "a",
            "server": ("127.0.0.1", default_server.port),
        },
    )


def test_unreachable_server_matches_device() -> None:
    result = both(adb_server=f"tcp:127.0.0.1:{free_port()}")
    assert result[:2] == ("LogprobeError", "adb_server_unavailable")
    details = result[3]
    assert isinstance(details, dict)
    assert details["auto_start_allowed"] is False
    assert details["error"] == "<connection error>"


# --- the loop keeps running; cancellation --------------------------------------


def test_the_loop_runs_while_the_server_is_slow(fake: FakeAdbServer) -> None:
    """A concurrent task keeps running while the device list does not come."""
    fake.add_device("a")
    fake.silent_prefix = "host:devices-l"

    async def main() -> int:
        ticks = 0

        async def tick() -> None:
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1

        ticker = asyncio.create_task(tick())
        opening = asyncio.create_task(
            Device.aopen(adb_server=fake.address, start_server=False)
        )
        for _ in range(500):
            if fake.silent_started.is_set():
                break
            await asyncio.sleep(0.01)
        assert fake.silent_started.is_set()
        before = ticks
        await asyncio.sleep(0.3)
        progress = ticks - before
        assert not opening.done()
        opening.cancel()
        async with asyncio.timeout(GUARD):
            with pytest.raises(asyncio.CancelledError):
                await opening
        ticker.cancel()
        with pytest.raises(asyncio.CancelledError):
            await ticker
        return progress

    assert asyncio.run(main()) >= 5
    # The cancelled call closed its connection: the server saw the client go.
    assert fake.client_closed.wait(5)
    assert fake.wait_idle(5)


def test_a_timeout_around_aopen_closes_the_connection(fake: FakeAdbServer) -> None:
    fake.silent = True

    async def main() -> None:
        async with asyncio.timeout(0.2):
            await Device.aopen(adb_server=fake.address, start_server=False)

    with pytest.raises(TimeoutError):
        asyncio.run(main())
    assert fake.wait_idle(5)


# --- starting the server: the same rules as Device(...) -------------------------


@dataclass(frozen=True)
class Start:
    """What the faked ``adb start-server`` does."""

    returncode: int = 0
    stdout: bytes = b""
    stderr: bytes = b""
    brings_up: bool = False
    error: OSError | None = None
    hangs: bool = False


class FakeProcess:
    """Stands in for ``asyncio.subprocess.Process``."""

    def __init__(self, start: Start) -> None:
        self.stdout = asyncio.StreamReader()
        self.stderr = asyncio.StreamReader()
        self.stdout.feed_data(start.stdout)
        self.stderr.feed_data(start.stderr)
        self.returncode: int | None = None
        self.killed = False
        self.waited = False
        self._exited = asyncio.Event()
        if not start.hangs:
            self._exit(start.returncode)

    def _exit(self, returncode: int) -> None:
        self.stdout.feed_eof()
        self.stderr.feed_eof()
        self.returncode = returncode
        self._exited.set()

    def kill(self) -> None:
        self.killed = True
        self._exit(-9)

    async def wait(self) -> int:
        await self._exited.wait()
        self.waited = True
        assert self.returncode is not None
        return self.returncode


@dataclass
class Run:
    outcome: tuple[object, ...]
    calls: list[tuple[list[str], dict[str, object]]]
    processes: list[FakeProcess]


def run_with_start(
    monkeypatch: pytest.MonkeyPatch,
    start: Start,
    *,
    asynchronous: bool,
    port: int,
    **kwargs: object,
) -> Run:
    """Build a device on the default address, with ``adb start-server`` faked."""
    server = FakeAdbServer(port) if start.brings_up else None
    if server is not None:
        server.add_device("a")
    calls: list[tuple[list[str], dict[str, object]]] = []
    processes: list[FakeProcess] = []

    def run(argv: list[str], **options: object) -> subprocess.CompletedProcess[bytes]:
        calls.append((argv, options))
        if start.error is not None:
            raise start.error
        if start.hangs:
            raise subprocess.TimeoutExpired(
                argv,
                options["timeout"],  # ty: ignore[invalid-argument-type]
                output=start.stdout,
                stderr=start.stderr,
            )
        if server is not None:
            server.start()
        return subprocess.CompletedProcess(
            argv, start.returncode, start.stdout, start.stderr
        )

    async def create(*argv: str, **options: object) -> FakeProcess:
        calls.append((list(argv), options))
        if start.error is not None:
            raise start.error
        if server is not None and not start.hangs:
            server.start()
        process = FakeProcess(start)
        processes.append(process)
        return process

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", create)
    try:
        if asynchronous:
            result = outcome(lambda: aopen(**kwargs))
        else:
            result = outcome(lambda: Device(**kwargs))  # ty: ignore[invalid-argument-type]
    finally:
        if server is not None:
            server.stop()
    return Run(result, calls, processes)


@pytest.fixture
def adb_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """An executable file that find_adb accepts; it never runs here."""
    path = tmp_path / "bin" / ("adb.exe" if sys.platform == "win32" else "adb")
    path.parent.mkdir()
    path.write_bytes(b"")
    path.chmod(0o755)
    monkeypatch.setenv("LOGPROBE_ADB", str(path))
    return path


@pytest.fixture
def closed_default_port(monkeypatch: pytest.MonkeyPatch) -> int:
    port = free_port()
    monkeypatch.setattr(adb_address, "DEFAULT_PORT", port)
    # Short, so that a hanging start ends soon; the same on both sides.
    monkeypatch.setattr(adb_server_module, "START_SERVER_TIMEOUT", 0.2)
    monkeypatch.setattr(_aadb, "START_SERVER_TIMEOUT", 0.2)
    return port


def compare_starts(
    monkeypatch: pytest.MonkeyPatch, start: Start, port: int, **kwargs: object
) -> tuple[Run, Run]:
    blocking = run_with_start(
        monkeypatch, start, asynchronous=False, port=port, **kwargs
    )
    asynchronous = run_with_start(
        monkeypatch, start, asynchronous=True, port=port, **kwargs
    )
    assert asynchronous.outcome == blocking.outcome
    assert [argv for argv, _ in asynchronous.calls] == [
        argv for argv, _ in blocking.calls
    ]
    for (_, run_options), (_, exec_options) in zip(
        blocking.calls, asynchronous.calls, strict=True
    ):
        assert exec_options["env"] == run_options["env"]
        assert exec_options["stdin"] == run_options["stdin"] == subprocess.DEVNULL
        assert run_options["capture_output"] is True
        assert exec_options["stdout"] == exec_options["stderr"] == subprocess.PIPE
        assert run_options["timeout"] == 0.2
    # Every process the asyncio side started has ended and was waited for.
    assert all(p.returncode is not None and p.waited for p in asynchronous.processes)
    return blocking, asynchronous


@pytest.mark.parametrize(
    ("start", "expected"),
    [
        (Start(brings_up=True), {}),
        (
            Start(returncode=1, stdout=b"out", stderr=b"boom \xff"),
            {"start_server_returncode": 1, "start_server_output": "boom �"},
        ),
        (
            Start(stdout=b"x" * 5000),
            {"start_server_returncode": 0, "start_server_output": "x" * 2000},
        ),
        (
            Start(error=OSError(8, "Exec format error")),
            {"error": "[Errno 8] Exec format error"},
        ),
        (
            Start(hangs=True, stdout=b"o", stderr=b"still starting"),
            {"start_server_output": "still starting"},
        ),
        (Start(hangs=True), {}),
    ],
    ids=["up", "fails", "stdout_capped", "cannot_run", "times_out", "silent_timeout"],
)
@pytest.mark.usefixtures("adb_file")
def test_start_matches_device(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: int,
    start: Start,
    expected: dict[str, object],
) -> None:
    blocking, asynchronous = compare_starts(
        monkeypatch, start, closed_default_port, start_server=True
    )
    assert len(blocking.calls) == 1
    assert blocking.calls[0][0][1] == "start-server"
    if start.brings_up:
        assert blocking.outcome[0] == "Device"
        return
    code, details = blocking.outcome[1], blocking.outcome[3]
    assert code == "adb_server_unavailable"
    assert isinstance(details, dict)
    assert expected.items() <= details.items()
    if start.hangs:
        assert "start_server_returncode" not in details
        assert ("start_server_output" in details) == bool(start.stderr)
        assert details["error"] == (
            f"Command '{blocking.calls[0][0]}' timed out after 0.2 seconds"
        )
        (process,) = asynchronous.processes
        assert process.killed


@pytest.mark.parametrize(
    ("setting", "reason"),
    [
        ({"start_server": False}, "start_server is disabled"),
        ({"adb_server": "explicit"}, "set explicitly"),
        ({"ADB_SERVER_SOCKET": "explicit"}, "set explicitly"),
        ({"ANDROID_ADB_SERVER_PORT": "port"}, "set explicitly"),
        ({"ANDROID_ADB_SERVER_ADDRESS": "127.0.0.1"}, "set explicitly"),
        ({"PATH": "empty"}, "not found"),
    ],
)
@pytest.mark.usefixtures("adb_file")
def test_no_start_matches_device(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    closed_default_port: int,
    setting: dict[str, object],
    reason: str,
) -> None:
    kwargs: dict[str, object] = {"start_server": setting.get("start_server", True)}
    for name, value in setting.items():
        if name == "adb_server":
            kwargs[name] = f"tcp:127.0.0.1:{free_port()}"
        elif name == "ADB_SERVER_SOCKET":
            monkeypatch.setenv(name, f"tcp:127.0.0.1:{free_port()}")
        elif name == "ANDROID_ADB_SERVER_PORT":
            monkeypatch.setenv(name, str(free_port()))
        elif name == "PATH":
            monkeypatch.delenv("LOGPROBE_ADB")
            monkeypatch.setenv("PATH", str(tmp_path / "empty"))
        elif name != "start_server":
            monkeypatch.setenv(name, str(value))
    blocking, _ = compare_starts(
        monkeypatch, Start(brings_up=True), closed_default_port, **kwargs
    )
    assert blocking.calls == []
    details = blocking.outcome[3]
    assert isinstance(details, dict)
    assert reason in str(details["reason"])
    assert details["auto_start_allowed"] is (reason == "not found")


@pytest.mark.usefixtures("adb_file")
def test_start_environment_is_the_blocking_one(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    for name in SERVER_VARIABLES:
        monkeypatch.setenv(name, "")  # empty: the default address still
    monkeypatch.setenv("ADB_MDNS", "1")
    monkeypatch.setenv("LOGPROBE_TEST_MARKER", "kept")
    _, asynchronous = compare_starts(
        monkeypatch, Start(brings_up=True), closed_default_port
    )
    env = asynchronous.calls[0][1]["env"]
    assert isinstance(env, dict)
    assert env == _adb._start_server_environment()
    assert env["ADB_MDNS"] == "0"
    assert env["LOGPROBE_TEST_MARKER"] == "kept"
    assert not set(SERVER_VARIABLES) & set(env)
    assert os.environ["ADB_MDNS"] == "1"


# --- starting the server: real child processes -----------------------------------

# The child is this interpreter (sys.executable as adb), so the test runs the
# same on every platform: "adb start-server" then means running the script
# file named "start-server" in the current directory, which the test sets.
CHILD_SCRIPT = """\
import json, os, sys, time

names = ("ADB_MDNS", "ADB_SERVER_SOCKET", "ANDROID_ADB_SERVER_ADDRESS",
         "ANDROID_ADB_SERVER_PORT", "LOGPROBE_TEST_MARKER")
record = {"argv": sys.argv, "env": {n: os.environ.get(n) for n in names}}
with open("record.json", "w") as file:
    json.dump(record, file)
if os.environ.get("LOGPROBE_TEST_HANG"):
    time.sleep(60)
sys.stderr.write("fake adb: no server here")
sys.exit(3)
"""


@pytest.fixture
def child_adb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> list[asyncio.subprocess.Process]:
    """Run the real child as ``adb``; return the processes asyncio started."""
    assert closed_default_port
    monkeypatch.setattr(_aadb, "START_SERVER_TIMEOUT", 30.0)
    (tmp_path / "start-server").write_text(CHILD_SCRIPT, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    started: list[asyncio.subprocess.Process] = []
    real = asyncio.create_subprocess_exec

    async def spy(*argv: str, **options: object) -> asyncio.subprocess.Process:
        process = await real(*argv, **options)  # ty: ignore[invalid-argument-type]
        started.append(process)
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spy)
    return started


def test_real_child_gets_the_command_and_environment(
    child_adb: list[asyncio.subprocess.Process],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real child: argv, environment, exit status and stderr reach the error."""
    for name in SERVER_VARIABLES:
        monkeypatch.setenv(name, "")
    monkeypatch.setenv("ADB_MDNS", "1")
    monkeypatch.setenv("LOGPROBE_TEST_MARKER", "kept")
    with pytest.raises(LogprobeError) as info:
        aopen()
    details = info.value.details
    assert info.value.code == "adb_server_unavailable"
    assert "still unreachable" in str(details["reason"])
    assert details["start_server_returncode"] == 3
    assert details["start_server_output"] == "fake adb: no server here"
    record = json.loads((tmp_path / "record.json").read_text(encoding="utf-8"))
    assert record["argv"] == ["start-server"]
    assert record["env"] == {
        "ADB_MDNS": "0",
        "ADB_SERVER_SOCKET": None,
        "ANDROID_ADB_SERVER_ADDRESS": None,
        "ANDROID_ADB_SERVER_PORT": None,
        "LOGPROBE_TEST_MARKER": "kept",
    }
    (process,) = child_adb
    assert process.returncode == 3


def test_real_child_is_killed_and_reaped_on_cancel(
    child_adb: list[asyncio.subprocess.Process],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real child: cancelling the task kills the running adb start-server."""
    monkeypatch.setenv("LOGPROBE_TEST_HANG", "1")

    async def main() -> None:
        opening = asyncio.create_task(Device.aopen())
        for _ in range(3000):
            if (tmp_path / "record.json").exists() or opening.done():
                break
            await asyncio.sleep(0.01)
        assert (tmp_path / "record.json").exists()
        assert not opening.done()
        opening.cancel()
        async with asyncio.timeout(GUARD):
            with pytest.raises(asyncio.CancelledError):
                await opening

    asyncio.run(main())
    (process,) = child_adb
    # A return code is set only once the process was waited for.
    assert process.returncode is not None
    if sys.platform != "win32":
        assert process.returncode == -signal.SIGKILL


@pytest.mark.usefixtures("adb_file")
def test_cancel_during_a_hanging_start_kills_it(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    assert closed_default_port
    monkeypatch.setattr(_aadb, "START_SERVER_TIMEOUT", 30.0)
    processes: list[FakeProcess] = []
    started: list[asyncio.Event] = []

    async def create(*_argv: str, **_options: object) -> FakeProcess:
        process = FakeProcess(Start(hangs=True))
        processes.append(process)
        started[0].set()
        return process

    monkeypatch.setattr(asyncio, "create_subprocess_exec", create)

    async def main() -> None:
        started.append(asyncio.Event())
        opening = asyncio.create_task(Device.aopen())
        async with asyncio.timeout(GUARD):
            await started[0].wait()
        await asyncio.sleep(0.05)
        opening.cancel()
        async with asyncio.timeout(GUARD):
            with pytest.raises(asyncio.CancelledError):
                await opening

    asyncio.run(main())
    (process,) = processes
    assert process.killed
    assert process.waited
