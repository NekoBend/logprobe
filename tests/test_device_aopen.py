"""Device.aopen: creating a Device on asyncio, checked against Device(...).

Most tests build the same device both ways, against the fake adb server, and
compare the result or the error. The server start, which
aopen runs with the blocking code on a worker thread, is faked by replacing
``subprocess.run``, except in the two tests marked "real child", which run a
small Python script as ``adb``.
"""

from __future__ import annotations

import asyncio
import errno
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
from typing import TYPE_CHECKING, cast

import pytest

from logprobe import Device, LogprobeError, _aadb, _adb
from logprobe._adb import server as adb_server_module
from tests.default_server import DEFAULT_PORT
from tests.fake_adb_server import FakeAdbServer
from tests.single_connection import BROKEN_SERVERS, count_connections

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine, Generator, Iterator
    from pathlib import Path

    from tests.default_server import DefaultRoute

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


# The reasons whose ``error`` detail is the text of a failed connection that
# aopen made with asyncio; every other failed connection was made by the
# blocking code on the worker thread, as ``Device(...)`` does.
CONNECTION_REASONS = frozenset(
    {
        "start_server is disabled",
        "the server address was set explicitly, so it is not started",
    }
)


def comparable(details: dict[str, object]) -> dict[str, object]:
    """``details`` with the text of a failed connection attempt left out.

    That text comes from the operating system through two different calls
    (``socket.connect`` and asyncio's ``sock_connect``), so its wording may
    differ; this is so only where aopen refuses a start by its arguments.
    Every other detail must be equal, the error of a failed start and of a
    connection tried on the worker thread included.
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
def default_server(
    network_guard: object,  # noqa: ARG001  (5037 must be turned away first)
    default_route: DefaultRoute,
) -> Iterator[FakeAdbServer]:
    """A fake server that answers on the default address."""
    server = FakeAdbServer()
    server.add_device("a")
    server.start()
    default_route.up(server)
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
    assert default_server.requests == ["host:devices-l"] * 2
    assert result == (
        "Device",
        {
            "_address": _adb.ServerAddress("127.0.0.1", DEFAULT_PORT, is_default=True),
            "serial": "a",
            "server": ("127.0.0.1", DEFAULT_PORT),
        },
    )


def test_unreachable_server_matches_device(closed_port: int) -> None:
    result = both(adb_server=f"tcp:127.0.0.1:{closed_port}")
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


# --- one connection --------------------------------------------------------------


def test_aopen_uses_one_connection_and_one_request(server: FakeAdbServer) -> None:
    server.add_device("a")
    accepted = count_connections(server)
    aopen(adb_server=server.address)
    assert server.wait_idle(5)
    assert len(accepted) == 1
    assert server.requests == ["host:devices-l"]


@pytest.mark.parametrize("broken", BROKEN_SERVERS)
def test_a_failed_aopen_closes_its_one_connection(
    broken: Callable[[], FakeAdbServer],
) -> None:
    server = broken()
    accepted = count_connections(server)
    try:
        with pytest.raises(LogprobeError) as info:
            aopen(adb_server=server.address)
        assert info.value.code == "adb_error"
        assert server.wait_idle(5)
    finally:
        server.stop()
    assert len(accepted) == 1


def test_aopen_of_a_server_that_never_answers_ends_at_the_limit(
    server: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_aadb.alist_devices, "__defaults__", (0.2,))
    server.silent = True
    accepted = count_connections(server)
    with pytest.raises(LogprobeError) as info:
        aopen(adb_server=server.address)
    assert info.value.code == "adb_error"
    assert info.value.message == "timed out waiting for the adb server"
    assert server.silent_started.wait(5)  # it may accept late
    assert server.wait_idle(5)
    assert len(accepted) == 1


# --- starting the server: the code of Device(...), on a worker thread -----------


@dataclass(frozen=True)
class Start:
    """What the faked ``subprocess.run`` of ``adb start-server`` does.

    ``delay``: it takes that many seconds (on the thread that runs it).
    ``times_out``: it raises ``TimeoutExpired`` as ``subprocess.run`` does.
    """

    returncode: int = 0
    stdout: bytes = b""
    stderr: bytes = b""
    brings_up: bool = False
    error: OSError | None = None
    times_out: bool = False
    delay: float = 0.0


@dataclass
class Run:
    outcome: tuple[object, ...]
    calls: list[tuple[list[str], dict[str, object]]]
    threads: list[int]


@dataclass
class FakeRun:
    calls: list[tuple[list[str], dict[str, object]]]
    threads: list[int]
    finished: list[float]


def fake_run(
    monkeypatch: pytest.MonkeyPatch,
    start: Start,
    server: FakeAdbServer | None = None,
    route: DefaultRoute | None = None,
) -> FakeRun:
    """Replace ``subprocess.run``, which the blocking start path calls."""
    record = FakeRun([], [], [])

    def run(argv: list[str], **options: object) -> subprocess.CompletedProcess[bytes]:
        record.calls.append((argv, options))
        record.threads.append(threading.get_ident())
        try:
            if start.delay:
                time.sleep(start.delay)
            if start.error is not None:
                raise start.error
            if start.times_out:
                timeout = options["timeout"]
                assert isinstance(timeout, float)
                raise subprocess.TimeoutExpired(argv, timeout, stderr=start.stderr)
            if server is not None:
                assert route is not None
                server.start()
                route.up(server)
            return subprocess.CompletedProcess(
                argv, start.returncode, start.stdout, start.stderr
            )
        finally:
            record.finished.append(time.monotonic())

    monkeypatch.setattr(subprocess, "run", run)
    return record


def run_with_start(
    monkeypatch: pytest.MonkeyPatch,
    start: Start,
    *,
    asynchronous: bool,
    route: DefaultRoute,
    **kwargs: object,
) -> Run:
    """Build a device on the default address, with ``adb start-server`` faked."""
    server = FakeAdbServer() if start.brings_up else None
    if server is not None:
        server.add_device("a")
    record = fake_run(monkeypatch, start, server, route)
    try:
        if asynchronous:
            result = outcome(lambda: aopen(**kwargs))
        else:
            result = outcome(lambda: Device(**kwargs))  # ty: ignore[invalid-argument-type]
    finally:
        route.down()
        if server is not None:
            server.stop()
    return Run(result, record.calls, record.threads)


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
def closed_default_port(
    network_guard: object,  # noqa: ARG001  (turns 5037 to a port that refuses)
    default_route: DefaultRoute,
) -> DefaultRoute:
    """Nothing answers on the default address until the test says so."""
    return default_route


def compare_starts(
    monkeypatch: pytest.MonkeyPatch,
    start: Start,
    route: DefaultRoute,
    **kwargs: object,
) -> tuple[Run, Run]:
    blocking = run_with_start(
        monkeypatch, start, asynchronous=False, route=route, **kwargs
    )
    asynchronous = run_with_start(
        monkeypatch, start, asynchronous=True, route=route, **kwargs
    )
    assert asynchronous.outcome == blocking.outcome
    # The same call: command line, environment, time limit, pipes.
    assert asynchronous.calls == blocking.calls
    # Device(...) runs it here; aopen on a worker thread, never on the loop's.
    assert set(blocking.threads) <= {threading.get_ident()}
    assert threading.get_ident() not in asynchronous.threads
    return blocking, asynchronous


STILL = "the server is still unreachable after 'adb start-server'"


@pytest.mark.parametrize(
    ("start", "expected"),
    [
        (Start(brings_up=True), None),
        (
            Start(returncode=1, stdout=b"out", stderr=b"boom \xff"),
            {
                "reason": STILL,
                "error": "<connection error>",  # the OS's text, read below
                "start_server_returncode": 1,
                "start_server_output": r"boom \ufffd\nout",
            },
        ),
        (
            Start(error=OSError(8, "Exec format error")),
            {"reason": START_FAILED, "error": "[Errno 8] Exec format error"},
        ),
        (
            Start(times_out=True, stderr=b"still starting"),
            {
                "reason": START_FAILED,
                "error": "timed out",
                "start_server_output": "still starting",
            },
        ),
    ],
    ids=["up", "fails", "cannot_run", "times_out"],
)
@pytest.mark.usefixtures("adb_file")
def test_start_matches_device(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    start: Start,
    expected: dict[str, object] | None,
) -> None:
    blocking, _ = compare_starts(
        monkeypatch, start, closed_default_port, start_server=True
    )
    assert len(blocking.calls) == 1
    argv, options = blocking.calls[0]
    assert argv[1:] == ["start-server"]
    assert options["timeout"] == 20.0
    if expected is None:
        assert blocking.outcome[0] == "Device"
        return
    # The expected error, written out, so that a change of the shared code
    # cannot pass by changing both sides alike.
    # Compared with Device(...) by compare_starts. Here: the text is there, and
    # it names the cause where the test chose one.
    outcome_details = blocking.outcome[3]
    assert isinstance(outcome_details, dict)
    error = outcome_details["error"]
    assert isinstance(error, str)
    assert error
    if expected["error"] == "timed out":
        assert f"Command '{argv}' timed out after 20.0 seconds" in error
    elif expected["error"] != "<connection error>":
        assert str(expected["error"]) in error
    expected = expected | {"error": error}
    assert blocking.outcome == (
        "LogprobeError",
        "adb_server_unavailable",
        f"cannot reach the adb server at 127.0.0.1:{DEFAULT_PORT} "
        f"({expected['reason']})",
        {"host": "127.0.0.1", "port": DEFAULT_PORT}
        | {"auto_start_allowed": True}
        | expected,
    )


@pytest.mark.parametrize(
    ("setting", "reason"),
    [
        ({"start_server": False}, "start_server is disabled"),
        ({"adb_server": "explicit"}, "set explicitly"),
        ({"ANDROID_ADB_SERVER_PORT": "port"}, "set explicitly"),
        ({"PATH": "empty"}, "not found"),
    ],
)
@pytest.mark.usefixtures("adb_file")
def test_no_start_matches_device(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    closed_default_port: DefaultRoute,
    closed_port: int,
    setting: dict[str, object],
    reason: str,
) -> None:
    kwargs: dict[str, object] = {"start_server": setting.get("start_server", True)}
    for name in setting:
        if name == "adb_server":
            kwargs[name] = f"tcp:127.0.0.1:{closed_port}"
        elif name == "ANDROID_ADB_SERVER_PORT":
            monkeypatch.setenv(name, str(closed_port))
        elif name == "PATH":
            monkeypatch.delenv("LOGPROBE_ADB")
            monkeypatch.setenv("PATH", str(tmp_path / "empty"))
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
    # A start refused by the arguments takes no thread; looking for adb does.
    assert len(threads) == (reason == "not found")


@pytest.mark.usefixtures("adb_file")
def test_a_falsy_start_server_of_another_type_is_passed_on(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: DefaultRoute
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
def test_start_environment_is_the_blocking_one(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: DefaultRoute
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
    inherited = {k: v for k, v in os.environ.items() if k not in SERVER_VARIABLES}
    assert env == inherited | {"ADB_MDNS": "0"}
    assert env["ADB_MDNS"] == "0"
    assert env["LOGPROBE_TEST_MARKER"] == "kept"
    assert not set(SERVER_VARIABLES) & set(env)


def block_start(
    monkeypatch: pytest.MonkeyPatch,
    server: FakeAdbServer | None = None,
    returncode: int = 0,
    route: DefaultRoute | None = None,
) -> tuple[threading.Event, threading.Event]:
    """Fake ``subprocess.run`` so that it blocks until the test releases it.

    Returns ``(entered, release)``: the fake sets ``entered`` when it runs and
    then waits for ``release`` (at most ``GUARD`` seconds, so that a hang
    fails the test).
    """
    entered = threading.Event()
    release = threading.Event()

    def run(argv: list[str], **_options: object) -> subprocess.CompletedProcess[bytes]:
        entered.set()
        assert release.wait(GUARD), "the test never released the start"
        if server is not None:
            assert route is not None
            server.start()
            route.up(server)
        return subprocess.CompletedProcess(argv, returncode, b"", b"")

    monkeypatch.setattr(subprocess, "run", run)
    return entered, release


@pytest.mark.usefixtures("adb_file")
def test_the_loop_runs_during_a_slow_start(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: DefaultRoute
) -> None:
    server = FakeAdbServer()
    server.add_device("a")
    entered, release = block_start(monkeypatch, server, route=closed_default_port)

    async def main() -> Device:
        opening = asyncio.create_task(Device.aopen())
        try:
            await wait_until(entered.is_set)  # the start runs, and blocks
            # The start is blocked, yet another task runs to completion.
            async with asyncio.timeout(GUARD):
                await asyncio.create_task(asyncio.sleep(0))
            assert not opening.done()
        finally:
            release.set()
        async with asyncio.timeout(GUARD):
            return await opening

    try:
        device = asyncio.run(main())
    finally:
        release.set()
        server.stop()
    assert device.serial == "a"


@pytest.mark.usefixtures("closed_default_port", "adb_file")
def test_cancel_during_a_slow_start(monkeypatch: pytest.MonkeyPatch) -> None:
    """aopen returns at once; asyncio.run waits for the thread at shutdown."""
    entered, release = block_start(monkeypatch, returncode=1)
    seen: list[object] = []

    async def main() -> None:
        opening = asyncio.create_task(Device.aopen())
        try:
            await wait_until(entered.is_set)
            async with asyncio.timeout(GUARD):
                opening.cancel("stop it")
                with pytest.raises(asyncio.CancelledError) as info:
                    await opening
            # Returned while the start on the thread is still blocked.
            assert not release.is_set()
            seen.append(info.value.args)
        finally:
            release.set()

    asyncio.run(main())
    assert seen == [("stop it",)]  # the cancel message is kept


@pytest.mark.usefixtures("adb_file")
def test_a_server_that_came_up_between_the_probes_is_not_started(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: DefaultRoute
) -> None:
    """The asyncio probe fails, the worker's probe succeeds: nothing is run."""
    server = FakeAdbServer()
    server.add_device("a")
    server.start()
    closed_default_port.up(server)
    probed: list[object] = []

    async def failing_probe(address: object, _limit: float) -> OSError:
        probed.append(address)
        return ConnectionRefusedError("refused a moment ago")

    def no_find_adb(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("adb must not be looked for")

    monkeypatch.setattr(_aadb, "_atry_connect", failing_probe)
    monkeypatch.setattr(adb_server_module, "find_adb", no_find_adb)
    record = fake_run(monkeypatch, Start(returncode=1))
    try:
        device = aopen()
    finally:
        server.stop()
    assert len(probed) == 1
    assert record.calls == []
    assert device.serial == "a"


@pytest.mark.usefixtures("adb_file")
def test_adb_is_looked_for_off_the_event_loop(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: DefaultRoute
) -> None:
    found_on: list[int] = []
    real_find_adb = adb_server_module.find_adb

    def find_adb(
        explicit: str | None = None, *, tool_variable: str | None = None
    ) -> Path | None:
        found_on.append(threading.get_ident())
        return real_find_adb(explicit, tool_variable=tool_variable)

    monkeypatch.setattr(adb_server_module, "find_adb", find_adb)
    run = run_with_start(
        monkeypatch, Start(brings_up=True), asynchronous=True, route=closed_default_port
    )
    assert run.outcome[0] == "Device"
    assert len(found_on) == 1
    assert found_on[0] != threading.get_ident()  # asyncio.run's loop runs here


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
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
) -> list[subprocess.Popen[bytes]]:
    """Run the real child as ``adb``; return the processes subprocess made."""
    closed_default_port.down()  # it must be in force; nothing answers there
    monkeypatch.delenv("LOGPROBE_TEST_HANG", raising=False)
    (tmp_path / "start-server").write_text(CHILD_SCRIPT, encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    started: list[subprocess.Popen[bytes]] = []

    real_popen = subprocess.Popen

    def spy(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = cast(
            "subprocess.Popen[bytes]",
            real_popen(*args, **kwargs),  # ty: ignore[no-matching-overload]
        )
        started.append(process)
        return process

    monkeypatch.setattr(subprocess, "Popen", spy)
    return started


def test_real_child_gets_the_command_and_environment(
    child_adb: list[subprocess.Popen[bytes]],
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
    (process,) = child_adb
    assert process.returncode == 3


def test_real_child_is_killed_at_the_time_limit_after_a_cancel(
    child_adb: list[subprocess.Popen[bytes]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Real child: aopen returns at once; the thread kills the child at the limit.

    asyncio.run waits for that thread when it shuts down, so the child has
    been killed and waited for when it returns.
    """
    monkeypatch.setenv("LOGPROBE_TEST_HANG", "1")
    monkeypatch.setattr(adb_server_module, "START_SERVER_TIMEOUT", 3.0)
    seen: list[float] = []

    async def main() -> None:
        opening = asyncio.create_task(Device.aopen())
        await wait_until(
            lambda: (
                opening.done()
                or ((tmp_path / "record.json").exists() and bool(child_adb))
            )
        )
        assert not opening.done()
        cancelled_at = time.monotonic()
        opening.cancel()
        with pytest.raises(asyncio.CancelledError):
            await opening
        seen.append(time.monotonic() - cancelled_at)
        assert child_adb[0].returncode is None  # still running

    asyncio.run(main())
    assert seen[0] < 1.0
    (process,) = child_adb
    assert process.returncode is not None  # killed and waited for
    if sys.platform != "win32":
        assert process.returncode == -signal.SIGKILL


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


def after_connecting(monkeypatch: pytest.MonkeyPatch, act: Callable[[], None]) -> None:
    """Call ``act`` when the connection is open, before anything is sent on it."""
    blocking, asynchronous = _adb.connect_or_start, _aadb.aconnect_or_start

    def connect(*args: object, **kwargs: object) -> object:
        sock = blocking(*args, **kwargs)  # ty: ignore[invalid-argument-type]
        act()
        return sock

    async def aconnect(*args: object, **kwargs: object) -> object:
        connection = await asynchronous(*args, **kwargs)  # ty: ignore[invalid-argument-type]
        act()
        return connection

    monkeypatch.setattr(_adb, "connect_or_start", connect)
    monkeypatch.setattr(_aadb, "aconnect_or_start", aconnect)


def test_android_serial_is_read_after_connecting(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake.add_device("a")
    fake.add_device("b")

    def change() -> None:
        os.environ["ANDROID_SERIAL"] = "b"

    after_connecting(monkeypatch, change)
    for open_device in (Device, aopen):
        monkeypatch.setenv("ANDROID_SERIAL", "a")
        device = open_device(adb_server=fake.address, start_server=False)
        assert device.serial == "b"


def test_an_interrupt_before_the_request_closes_the_connection(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    def interrupted(_serial: str | None) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr("logprobe._device._requested", interrupted)
    for open_device in (Device, aopen):
        accepted = count_connections(fake)
        with pytest.raises(KeyboardInterrupt):
            open_device(adb_server=fake.address, start_server=False)
        limit = time.monotonic() + 5
        while not accepted and time.monotonic() < limit:
            time.sleep(0.001)
        assert fake.wait_idle(5)
        assert len(accepted) == 1
        assert fake.requests == []


def test_no_connection_needs_the_socket_option(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch
) -> None:
    """TCP_NODELAY only saves time. asyncio would set it by itself, too."""
    fake.add_device("a")
    refused: list[int] = []
    real = socket.socket.setsockopt

    client = threading.get_ident()

    def refuse(sock: socket.socket, level: int, option: int, value: int) -> None:
        # The fake server sets options on its own threads. The socket cannot tell:
        # Windows has no address for one that is not connected yet.
        nodelay = (level, option) == (socket.IPPROTO_TCP, socket.TCP_NODELAY)
        if nodelay and threading.get_ident() == client:
            refused.append(option)
            raise PermissionError(errno.EACCES, "refused")
        real(sock, level, option, value)

    monkeypatch.setattr(socket.socket, "setsockopt", refuse)
    kwargs: dict[str, object] = {"adb_server": fake.address, "start_server": False}
    device = Device(**kwargs)  # ty: ignore[invalid-argument-type]
    assert aopen(**kwargs).serial == device.serial == "a"
    assert run_selector(Device.aopen(**kwargs)).serial == "a"  # ty: ignore[invalid-argument-type]
    device.features()  # the blocking client
    assert len(refused) == 4
    assert fake.wait_idle(5)
