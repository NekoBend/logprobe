"""Device.aopen: creating a Device on asyncio, checked against Device(...).

Most tests build the same device both ways, against the fake adb server, and
compare the result or the error. The server start is faked on both sides
(``subprocess.run`` and ``loop.subprocess_exec``), except in the two tests
marked "real child", which run a small Python script as ``adb`` to see the
real subprocess path end to end.
"""

from __future__ import annotations

import asyncio
import gc
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

import pytest

from logprobe import Device, LogprobeError, _aadb, _adb
from logprobe._adb import address as adb_address
from logprobe._adb import server as adb_server_module
from tests.fake_adb_server import FakeAdbServer, free_port

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Generator, Iterator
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


async def wait_until(condition: Callable[[], bool]) -> None:
    """Poll ``condition`` until it holds; fail after ``GUARD`` seconds.

    For conditions that no asyncio event signals: a fake's list, a file the
    child writes.
    """
    async with asyncio.timeout(GUARD):
        while not condition():  # noqa: ASYNC110  (nothing to await instead)
            await asyncio.sleep(0.005)


# The reasons whose ``error`` detail is the text of a failed connection.
CONNECTION_REASONS = frozenset(
    {
        "start_server is disabled",
        "the server address was set explicitly, so it is not started",
        "the adb executable was not found",
        "the server is still unreachable after 'adb start-server'",
    }
)


def comparable(details: dict[str, object]) -> dict[str, object]:
    """``details`` with the text of a failed connection attempt left out.

    That text comes from the operating system through two different calls
    (``socket.connect`` and asyncio's ``sock_connect``), so its wording may
    differ; every other detail must be equal, the error of a failed start
    included.
    """
    result = dict(details)
    if "error" in result and result.get("reason") in CONNECTION_REASONS:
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

    async def main() -> None:
        opening = asyncio.create_task(
            Device.aopen(adb_server=fake.address, start_server=False)
        )
        await wait_until(fake.silent_started.is_set)
        # aopen waits for the reply now; another task runs to its end
        # meanwhile, which a blocked loop would not let it do.
        ran = asyncio.Event()
        other = asyncio.create_task(asyncio.sleep(0.01))
        other.add_done_callback(lambda _task: ran.set())
        async with asyncio.timeout(GUARD):
            await ran.wait()
        assert not opening.done()
        opening.cancel()
        async with asyncio.timeout(GUARD):
            with pytest.raises(asyncio.CancelledError):
                await opening

    asyncio.run(main())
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
    """What the faked ``adb start-server`` does.

    By default it writes its output, closes both pipes and exits. ``hangs``:
    it never exits by itself (its pipes stay open, unless ``closes_pipes``).
    ``closes_pipes=False`` without ``hangs``: it exits, but its pipes stay
    open, as when a process it started holds them. ``pipe_error`` with
    ``hangs``: its stdout pipe fails at once, the rest stays open.
    ``holds_exit``: after a kill it ends only once the test sets
    ``release_exit``; ``exit_delay``: that many seconds after a kill (a timer,
    which nothing cancels). ``creation_delay``: creating the process blocks
    the loop for that many seconds, like a slow ``fork``.
    """

    returncode: int = 0
    stdout: bytes = b""
    stderr: bytes = b""
    brings_up: bool = False
    error: BaseException | None = None
    hangs: bool = False
    closes_pipes: bool | None = None
    pipe_error: OSError | None = None
    holds_exit: bool = False
    exit_delay: float | None = None
    creation_delay: float = 0.0


class FakeTransport(asyncio.SubprocessTransport):
    """Stands in for the transport of ``loop.subprocess_exec``."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        protocol: asyncio.SubprocessProtocol,
        start: Start,
    ) -> None:
        super().__init__()
        self.loop = loop
        self.protocol = protocol
        self.start = start
        self.returncode: int | None = None
        self.open_pipes = {1, 2}
        self.events: list[str] = []
        self.closed = False
        self.reaped = False
        self.killed = asyncio.Event()
        self.release_exit = asyncio.Event()
        self._held: asyncio.Task[None] | None = None

    def begin(self) -> None:
        start = self.start
        self.protocol.connection_made(self)
        if start.stdout:
            self.protocol.pipe_data_received(1, start.stdout)
        if start.stderr:
            self.protocol.pipe_data_received(2, start.stderr)
        closes = start.closes_pipes
        if closes is None:
            closes = not start.hangs
        if closes:
            self._lose_pipe(1, start.pipe_error)
            self._lose_pipe(2, None)
        elif start.pipe_error is not None:
            self._lose_pipe(1, start.pipe_error)
        if not start.hangs:
            self._exit(start.returncode)

    def _lose_pipe(self, fd: int, exc: Exception | None) -> None:
        if fd in self.open_pipes:
            self.open_pipes.discard(fd)
            self.events.append(f"pipe {fd} closed")
            self.loop.call_soon(self.protocol.pipe_connection_lost, fd, exc)

    def _exit(self, returncode: int) -> None:
        if self.returncode is None:
            self.returncode = returncode
            self.events.append("exited")
            self.loop.call_soon(self._reap)

    def _reap(self) -> None:
        self.reaped = True
        self.protocol.process_exited()

    async def _exit_when_released(self) -> None:
        await self.release_exit.wait()
        self._exit(-9)

    def get_pipe_transport(self, fd: int) -> FakePipe:
        return FakePipe(self, fd)

    def get_returncode(self) -> int | None:
        return self.returncode

    def get_pid(self) -> int:
        return 4242

    def kill(self) -> None:
        self.events.append("kill")
        self.killed.set()
        if self.returncode is not None:
            return
        if self.start.holds_exit:
            self._held = self.loop.create_task(self._exit_when_released())
        elif self.start.exit_delay is not None:
            self.loop.call_later(self.start.exit_delay, self._exit, -9)
        else:
            self._exit(-9)

    def close(self) -> None:
        self.events.append("close")
        self.closed = True
        for fd in (1, 2):
            self._lose_pipe(fd, None)
        if self.returncode is None and not self.killed.is_set():
            self.kill()

    def is_closing(self) -> bool:
        return self.closed


class FakePipe(asyncio.BaseTransport):
    def __init__(self, transport: FakeTransport, fd: int) -> None:
        super().__init__()
        self.transport = transport
        self.fd = fd

    def close(self) -> None:
        self.transport._lose_pipe(self.fd, None)


@dataclass
class Run:
    outcome: tuple[object, ...]
    calls: list[tuple[list[str], dict[str, object]]]
    transports: list[FakeTransport]


def blocking_timeout(argv: list[str], timeout: float, start: Start) -> Exception:
    """What CPython's ``subprocess.run`` raises when the time runs out."""
    if start.closes_pipes and sys.platform != "win32":
        # On POSIX the pipes had closed: the wait for the process timed out.
        return subprocess.TimeoutExpired(argv, timeout)
    return subprocess.TimeoutExpired(
        argv, timeout, output=start.stdout, stderr=start.stderr
    )


creation_cancelled: list[bool] = []


def fake_starts(
    monkeypatch: pytest.MonkeyPatch,
    start: Start,
    server: FakeAdbServer | None = None,
    gate: asyncio.Event | None = None,
) -> tuple[list[tuple[list[str], dict[str, object]]], list[FakeTransport]]:
    """Fake ``adb start-server`` for ``Device(...)`` and ``Device.aopen(...)``.

    ``gate``: the asyncio process creation waits until the test sets it;
    ``creation_cancelled`` records a creation cancelled meanwhile.
    """
    calls: list[tuple[list[str], dict[str, object]]] = []
    transports: list[FakeTransport] = []
    creation_cancelled.clear()

    def run(argv: list[str], **options: object) -> subprocess.CompletedProcess[bytes]:
        calls.append((argv, options))
        if start.error is not None:
            raise start.error
        if start.pipe_error is not None:  # a read error ends communicate() at once
            raise start.pipe_error
        if start.hangs:
            timeout = options["timeout"]
            assert isinstance(timeout, float)
            raise blocking_timeout(argv, timeout, start)
        if server is not None:
            server.start()
        return subprocess.CompletedProcess(
            argv, start.returncode, start.stdout, start.stderr
        )

    async def subprocess_exec(
        loop: asyncio.AbstractEventLoop,
        factory: Callable[[], asyncio.SubprocessProtocol],
        *argv: str,
        **options: object,
    ) -> tuple[FakeTransport, asyncio.SubprocessProtocol]:
        calls.append((list(argv), options))
        if gate is not None:
            try:
                await gate.wait()
            except asyncio.CancelledError:
                creation_cancelled.append(True)
                raise
        if start.creation_delay:
            time.sleep(start.creation_delay)  # noqa: ASYNC251  (blocks, as fork() would)
        if start.error is not None:
            raise start.error
        if server is not None and not start.hangs:
            server.start()
        protocol = factory()
        transport = FakeTransport(loop, protocol, start)
        transports.append(transport)
        transport.begin()
        return transport, protocol

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(asyncio.BaseEventLoop, "subprocess_exec", subprocess_exec)
    return calls, transports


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
    calls, transports = fake_starts(monkeypatch, start, server)
    try:
        if asynchronous:
            result = outcome(lambda: aopen(**kwargs))
        else:
            result = outcome(lambda: Device(**kwargs))  # ty: ignore[invalid-argument-type]
    finally:
        if server is not None:
            server.stop()
    return Run(result, calls, transports)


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
    # Every process the asyncio side started has ended, was waited for, and
    # its transport (pipes included) is closed.
    for transport in asynchronous.transports:
        assert transport.reaped
        assert transport.closed
        assert not transport.open_pipes
    return blocking, asynchronous


STILL = "the server is still unreachable after 'adb start-server'"
POSIX = sys.platform != "win32"


@pytest.mark.parametrize(
    ("start", "expected"),
    [
        (Start(brings_up=True), None),
        (
            Start(returncode=1, stdout=b"out", stderr=b"boom \xff"),
            {
                "reason": STILL,
                "error": "<connection error>",
                "start_server_returncode": 1,
                "start_server_output": "boom �",
            },
        ),
        (
            Start(stdout=b"x" * 5000),
            {
                "reason": STILL,
                "error": "<connection error>",
                "start_server_returncode": 0,
                "start_server_output": "x" * 2000,
            },
        ),
        (
            Start(error=OSError(8, "Exec format error")),
            {"reason": START_FAILED, "error": "[Errno 8] Exec format error"},
        ),
        (
            Start(pipe_error=OSError(5, "Input/output error")),
            {"reason": START_FAILED, "error": "[Errno 5] Input/output error"},
        ),
        (
            Start(pipe_error=TimeoutError(110, "Connection timed out")),
            {"reason": START_FAILED, "error": "[Errno 110] Connection timed out"},
        ),
        (
            Start(hangs=True, pipe_error=OSError(5, "Input/output error")),
            {"reason": START_FAILED, "error": "[Errno 5] Input/output error"},
        ),
        (
            Start(hangs=True, stdout=b"o", stderr=b"still starting"),
            {
                "reason": START_FAILED,
                "error": "timed out",
                "start_server_output": "still starting",
            },
        ),
        (Start(hangs=True), {"reason": START_FAILED, "error": "timed out"}),
        (
            Start(hangs=True, closes_pipes=True, stderr=b"written"),
            {"reason": START_FAILED, "error": "timed out"}
            | ({} if POSIX else {"start_server_output": "written"}),
        ),
    ],
    ids=[
        "up",
        "fails",
        "stdout_capped",
        "cannot_run",
        "pipe_fails",
        "pipe_times_out",
        "hanging_pipe_fails",
        "times_out",
        "silent_timeout",
        "pipes_closed_then_timeout",
    ],
)
@pytest.mark.usefixtures("adb_file")
def test_start_matches_device(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: int,
    start: Start,
    expected: dict[str, object] | None,
) -> None:
    blocking, asynchronous = compare_starts(
        monkeypatch, start, closed_default_port, start_server=True
    )
    assert len(blocking.calls) == 1
    argv = blocking.calls[0][0]
    assert argv[1:] == ["start-server"]
    if expected is None:
        assert blocking.outcome[0] == "Device"
        return
    # The expected error, written out, so that a change of the shared helpers
    # cannot pass by changing both sides alike.
    if expected["error"] == "timed out":
        expected = expected | {"error": f"Command '{argv}' timed out after 0.2 seconds"}
    assert blocking.outcome == (
        "LogprobeError",
        "adb_server_unavailable",
        f"cannot reach the adb server at 127.0.0.1:{closed_default_port} "
        f"({expected['reason']})",
        {"host": "127.0.0.1", "port": closed_default_port}
        | {"auto_start_allowed": True}
        | expected,
    )
    if start.hangs:
        (transport,) = asynchronous.transports
        assert transport.killed.is_set()
        # The pipes were closed before the kill.
        assert transport.events.index("kill") > max(
            transport.events.index("pipe 1 closed"),
            transport.events.index("pipe 2 closed"),
        )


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
    threads: list[object] = []
    real_to_thread = asyncio.to_thread

    async def to_thread(
        function: Callable[..., object], /, *args: object, **kw: object
    ) -> object:
        threads.append(function)
        return await real_to_thread(function, *args, **kw)

    monkeypatch.setattr(asyncio, "to_thread", to_thread)
    blocking, _ = compare_starts(
        monkeypatch, Start(brings_up=True), closed_default_port, **kwargs
    )
    assert blocking.calls == []
    details = blocking.outcome[3]
    assert isinstance(details, dict)
    assert reason in str(details["reason"])
    assert details["auto_start_allowed"] is (reason == "not found")
    # Only the search for adb takes a thread; a start refused before it, none.
    assert len(threads) == (reason == "not found")


@pytest.mark.usefixtures("adb_file")
def test_adb_is_looked_for_off_the_event_loop(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    found_on: list[int] = []
    real_find_adb = adb_server_module.find_adb

    def find_adb(explicit: str | None = None) -> str | None:
        found_on.append(threading.get_ident())
        return real_find_adb(explicit)

    monkeypatch.setattr(adb_server_module, "find_adb", find_adb)
    run = run_with_start(
        monkeypatch, Start(brings_up=True), asynchronous=True, port=closed_default_port
    )
    assert run.outcome[0] == "Device"
    assert len(found_on) == 1
    assert found_on[0] != threading.get_ident()  # asyncio.run's loop runs here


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


@pytest.mark.usefixtures("adb_file")
def test_a_loop_that_cannot_start_processes_says_so(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    fake_starts(monkeypatch, Start(error=NotImplementedError()))
    with pytest.raises(LogprobeError) as info:
        aopen()
    error = info.value
    assert error.code == "adb_server_unavailable"
    assert error.details["port"] == closed_default_port
    assert error.details["reason"] == START_FAILED
    assert "proactor event loop (the default)" in str(error.details["error"])
    assert isinstance(error.__cause__, NotImplementedError)


@pytest.mark.usefixtures("adb_file")
def test_a_child_that_leaves_its_pipes_open_still_ends(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    """The command exits, but a process it started holds its pipes."""
    assert closed_default_port
    _, transports = fake_starts(monkeypatch, Start(closes_pipes=False))
    with pytest.raises(LogprobeError) as info:
        aopen()
    assert info.value.details["reason"] == START_FAILED
    (transport,) = transports
    assert transport.events[:1] == ["exited"]
    assert "kill" not in transport.events  # it had ended already
    assert transport.closed
    assert not transport.open_pipes


# --- starting the server: cancellation ------------------------------------------


async def cancel_and_wait(opening: asyncio.Task[Device]) -> None:
    opening.cancel()
    async with asyncio.timeout(GUARD):
        with pytest.raises(asyncio.CancelledError):
            await opening


def assert_ended(transport: FakeTransport) -> None:
    assert transport.reaped
    assert transport.closed
    assert not transport.open_pipes


@pytest.mark.usefixtures("adb_file", "closed_default_port")
def test_cancel_during_process_creation(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unfinished creation is cancelled with the call, and settled first."""

    async def main() -> list[FakeTransport]:
        gate = asyncio.Event()  # never set: the creation would wait forever
        calls, transports = fake_starts(monkeypatch, Start(hangs=True), gate=gate)
        opening = asyncio.create_task(Device.aopen())
        await wait_until(lambda: bool(calls))
        await cancel_and_wait(opening)
        return transports

    assert asyncio.run(main()) == []
    assert creation_cancelled == [True]


@pytest.mark.usefixtures("adb_file")
def test_an_unfinished_creation_is_a_timeout(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    """The deadline covers the creation: it is cancelled and settled then."""
    assert closed_default_port

    async def main() -> LogprobeError:
        gate = asyncio.Event()  # never set
        fake_starts(monkeypatch, Start(), gate=gate)
        with pytest.raises(LogprobeError) as info:
            async with asyncio.timeout(GUARD):
                await Device.aopen()
        return info.value

    error = asyncio.run(main())
    assert error.details["reason"] == START_FAILED
    assert str(error.details["error"]).endswith("timed out after 0.2 seconds")
    assert creation_cancelled == [True]


@pytest.mark.parametrize("factory", ["default", "eager"])
@pytest.mark.usefixtures("adb_file")
def test_a_creation_done_after_the_deadline_is_a_timeout(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int, factory: str
) -> None:
    """The deadline is taken before the creation, which may block the loop.

    With ``asyncio.eager_task_factory`` the creation even runs before the
    call goes on; a process made after the deadline is ended, not used.
    """
    assert closed_default_port
    _, transports = fake_starts(monkeypatch, Start(brings_up=False, creation_delay=0.3))

    async def main() -> LogprobeError:
        if factory == "eager":
            asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
        with pytest.raises(LogprobeError) as info:
            async with asyncio.timeout(GUARD):
                await Device.aopen()
        return info.value

    error = asyncio.run(main())
    assert error.details["reason"] == START_FAILED
    assert str(error.details["error"]).endswith("timed out after 0.2 seconds")
    (transport,) = transports
    assert_ended(transport)


@pytest.mark.usefixtures("adb_file")
def test_asyncio_run_shutdown_does_not_cut_the_cleanup_short(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    """main() returns while aopen is still ending the child.

    ``asyncio.run`` then cancels the remaining tasks, and the cleanup must
    still close the pipes, kill the child and wait for it.
    """
    assert closed_default_port
    monkeypatch.setattr(_aadb, "START_SERVER_TIMEOUT", 30.0)
    _, transports = fake_starts(monkeypatch, Start(hangs=True, exit_delay=0.2))
    left: list[asyncio.Task[Device]] = []

    async def main() -> None:
        opening = asyncio.create_task(Device.aopen())
        left.append(opening)
        await wait_until(lambda: bool(transports))
        opening.cancel()
        async with asyncio.timeout(GUARD):
            await transports[0].killed.wait()
        # Return with the task still in its cleanup.

    asyncio.run(main())
    (transport,) = transports
    assert transport.returncode == -9
    assert transport.events == [
        "pipe 1 closed",
        "pipe 2 closed",
        "kill",
        "exited",
        "close",
    ]
    assert_ended(transport)
    assert left[0].cancelled()


@pytest.mark.parametrize(
    ("start", "events"),
    [
        (
            Start(hangs=True),
            ["pipe 1 closed", "pipe 2 closed", "kill", "exited", "close"],
        ),
        (
            Start(hangs=True, closes_pipes=True),
            ["pipe 1 closed", "pipe 2 closed", "kill", "exited", "close"],
        ),
    ],
    ids=["reading_pipes", "waiting_for_exit"],
)
@pytest.mark.usefixtures("adb_file")
def test_cancel_during_the_start(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: int,
    start: Start,
    events: list[str],
) -> None:
    assert closed_default_port
    monkeypatch.setattr(_aadb, "START_SERVER_TIMEOUT", 30.0)
    _, transports = fake_starts(monkeypatch, start)

    async def main() -> None:
        opening = asyncio.create_task(Device.aopen())
        await wait_until(lambda: bool(transports))
        await asyncio.sleep(0.02)  # the pipe callbacks have run
        await cancel_and_wait(opening)

    asyncio.run(main())
    (transport,) = transports
    assert transport.events == events
    assert_ended(transport)


@pytest.mark.usefixtures("adb_file")
def test_a_second_cancel_does_not_cut_the_cleanup_short(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    assert closed_default_port
    monkeypatch.setattr(_aadb, "START_SERVER_TIMEOUT", 30.0)
    _, transports = fake_starts(monkeypatch, Start(hangs=True, holds_exit=True))

    async def main() -> None:
        opening = asyncio.create_task(Device.aopen())
        await wait_until(lambda: bool(transports))
        (transport,) = transports
        opening.cancel()
        async with asyncio.timeout(GUARD):
            await transport.killed.wait()
        opening.cancel()
        await asyncio.sleep(0.05)
        assert not opening.done()  # still waiting for the killed process
        assert transport.returncode is None
        transport.release_exit.set()
        async with asyncio.timeout(GUARD):
            with pytest.raises(asyncio.CancelledError):
                await opening

    asyncio.run(main())
    (transport,) = transports
    assert transport.returncode == -9
    assert_ended(transport)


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
) -> list[asyncio.SubprocessTransport]:
    """Run the real child as ``adb``; return the transports asyncio made."""
    assert closed_default_port
    monkeypatch.setattr(_aadb, "START_SERVER_TIMEOUT", 30.0)
    monkeypatch.delenv("LOGPROBE_TEST_HANG", raising=False)
    (tmp_path / "start-server").write_text(CHILD_SCRIPT, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    started: list[asyncio.SubprocessTransport] = []
    real = asyncio.BaseEventLoop.subprocess_exec

    async def spy(
        loop: asyncio.BaseEventLoop, *args: object, **options: object
    ) -> tuple[asyncio.SubprocessTransport, asyncio.SubprocessProtocol]:
        transport, protocol = await real(loop, *args, **options)  # ty: ignore[invalid-argument-type]
        started.append(transport)
        return transport, protocol

    monkeypatch.setattr(asyncio.BaseEventLoop, "subprocess_exec", spy)
    return started


def test_real_child_gets_the_command_and_environment(
    child_adb: list[asyncio.SubprocessTransport],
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
    assert details["reason"] == STILL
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
    (transport,) = child_adb
    assert transport.get_returncode() == 3
    assert transport.is_closing()


def test_real_child_is_killed_and_reaped_on_cancel(
    child_adb: list[asyncio.SubprocessTransport],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real child: cancelling the task kills the running adb start-server."""
    monkeypatch.setenv("LOGPROBE_TEST_HANG", "1")

    async def main() -> None:
        opening = asyncio.create_task(Device.aopen())
        # Both: the child runs, and asyncio has handed its transport over.
        await wait_until(
            lambda: (
                opening.done()
                or ((tmp_path / "record.json").exists() and bool(child_adb))
            )
        )
        assert not opening.done()
        await cancel_and_wait(opening)

    asyncio.run(main())
    (transport,) = child_adb
    # A return code is set only once the process was waited for.
    assert transport.get_returncode() is not None
    assert transport.is_closing()
    if sys.platform != "win32":
        assert transport.get_returncode() == -signal.SIGKILL


# --- a failed send of the device list: as Device(...); streams unchanged ---------


@pytest.fixture
def failing_sends(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> FakeAdbServer:
    """Every send from a client socket to the fake fails as a timed-out one.

    Patched at ``socket.socket``, the real write path of asyncio's selector
    transport hits it: ``transport.write`` fails and closes the connection
    with the error, and ``drain`` only says "Connection lost". The fake's own
    sockets and the event loop's self-pipe are not touched.
    """
    real_send = socket.socket.send

    def to_fake(sock: socket.socket) -> bool:
        try:
            peer = sock.getpeername()
        except OSError:
            return False
        return isinstance(peer, tuple) and peer[1:2] == (fake.port,)

    def send(sock: socket.socket, data: bytes, *args: int) -> int:
        if to_fake(sock):
            raise TimeoutError(110, "Connection timed out")
        return real_send(sock, data, *args)

    def sendall(_sock: socket.socket, _data: bytes, *_args: int) -> None:
        raise TimeoutError(110, "Connection timed out")

    monkeypatch.setattr(socket.socket, "send", send)
    monkeypatch.setattr(socket.socket, "sendall", sendall)  # the blocking client
    fake.add_device("a")
    return fake


def run_selector[T](coroutine: Coroutine[object, object, T]) -> T:
    """Run on asyncio's selector loop, whose socket writes call ``sock.send``."""
    return asyncio.run(coroutine, loop_factory=asyncio.SelectorEventLoop)


def test_a_timed_out_send_of_the_device_list_is_a_server_timeout(
    failing_sends: FakeAdbServer,
) -> None:
    fake = failing_sends
    with pytest.raises(LogprobeError) as blocking:
        Device(adb_server=fake.address, start_server=False)
    with pytest.raises(LogprobeError) as asynchronous:
        run_selector(Device.aopen(adb_server=fake.address, start_server=False))
    assert blocking.value.code == asynchronous.value.code == "adb_error"
    assert (
        blocking.value.message
        == asynchronous.value.message
        == "timed out waiting for the adb server"
    )
    assert fake.wait_idle(5)


def test_a_timed_out_send_of_a_stream_query_is_reported_as_before(
    failing_sends: FakeAdbServer,
) -> None:
    """The feature check of the dumps and streams keeps its error."""
    address = _adb.resolve_server_address(failing_sends.address)
    with pytest.raises(LogprobeError) as info:
        run_selector(_aadb.adevice_features(address, "a"))
    assert info.value.code == "adb_error"
    assert info.value.message == (
        "connection to the adb server failed: Connection lost"
    )
    assert failing_sends.wait_idle(5)


@pytest.fixture
def failing_receives(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> FakeAdbServer:
    """Every receive of a client socket from the fake fails as a timed-out one.

    On asyncio's selector loop the transport's read fails, and the connection
    is closed with the error; the blocking client gets it from ``recv``.
    """
    real_recv = socket.socket.recv

    def recv(sock: socket.socket, size: int, *args: int) -> bytes:
        try:
            peer = sock.getpeername()
        except OSError:
            peer = None
        if isinstance(peer, tuple) and peer[1:2] == (fake.port,):
            raise TimeoutError(110, "Connection timed out")
        return real_recv(sock, size, *args)

    monkeypatch.setattr(socket.socket, "recv", recv)
    fake.add_device("a")
    return fake


def test_a_timed_out_receive_of_the_device_list_is_a_server_timeout(
    failing_receives: FakeAdbServer,
) -> None:
    fake = failing_receives
    with pytest.raises(LogprobeError) as blocking:
        Device(adb_server=fake.address, start_server=False)
    with pytest.raises(LogprobeError) as asynchronous:
        run_selector(Device.aopen(adb_server=fake.address, start_server=False))
    assert (
        blocking.value.message
        == asynchronous.value.message
        == "timed out waiting for the adb server"
    )
    assert fake.wait_idle(5)


def test_a_timed_out_receive_of_a_stream_query_is_reported_as_before(
    failing_receives: FakeAdbServer,
) -> None:
    address = _adb.resolve_server_address(failing_receives.address)
    with pytest.raises(LogprobeError) as info:
        run_selector(_aadb.adevice_features(address, "a"))
    assert info.value.message == (
        "connection to the adb server failed: [Errno 110] Connection timed out"
    )
    assert failing_receives.wait_idle(5)


# --- small compatibility points ---------------------------------------------------


@pytest.mark.usefixtures("adb_file")
def test_a_falsy_start_server_of_another_type_is_passed_on(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    """start_server=None, as Device(...) treats it: no auto_start_allowed."""
    blocking, _ = compare_starts(
        monkeypatch, Start(brings_up=True), closed_default_port, start_server=None
    )
    details = blocking.outcome[3]
    assert isinstance(details, dict)
    assert details["reason"] == "start_server is disabled"
    assert "auto_start_allowed" not in details


@pytest.mark.usefixtures("adb_file")
def test_large_output_is_reported_as_device_does(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: int
) -> None:
    """Only the leading bytes are kept, and the report is the same."""
    stderr = "\u00e9\u4e2d\U0001f600".encode() * 1000 + b"\xff" * (1 << 20)
    blocking, _ = compare_starts(
        monkeypatch, Start(returncode=1, stderr=stderr), closed_default_port
    )
    details = blocking.outcome[3]
    assert isinstance(details, dict)
    assert details["start_server_output"] == stderr.decode(errors="replace")[:2000]


def test_the_start_protocol_keeps_only_the_leading_bytes() -> None:
    async def main() -> tuple[int, int]:
        protocol = _aadb._StartProtocol(asyncio.get_running_loop())
        for _ in range(100):
            protocol.pipe_data_received(1, b"o" * 1000)
            protocol.pipe_data_received(2, b"e" * 1000)
        return len(protocol.stdout), len(protocol.stderr)

    assert asyncio.run(main()) == (_adb.OUTPUT_BYTES_KEPT,) * 2


# --- ANDROID_SERIAL is read before the device list, as before --------------------


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_android_serial_is_read_before_listing(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    fake.add_device("a")
    fake.add_device("b")
    monkeypatch.setenv("ANDROID_SERIAL", "a")
    real_text = fake._devices_text

    def devices_text() -> str:
        os.environ["ANDROID_SERIAL"] = "b"  # changed while the list is sent
        return real_text()

    monkeypatch.setattr(fake, "_devices_text", devices_text)
    kwargs: dict[str, object] = {"adb_server": fake.address, "start_server": False}
    device = aopen(**kwargs) if how == "async" else Device(**kwargs)  # ty: ignore[invalid-argument-type]
    assert device.serial == "a"
