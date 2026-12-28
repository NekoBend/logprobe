"""Finding the adb server, starting it and listing devices, as a caller sees it.

The tests use only the public API, so that they do not depend on how it is
built. They act on it from outside: environment variables, files, a fake adb
server, and this Python interpreter playing ``adb``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import select
import shlex
import socket
import sys
import threading
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from logprobe import Device, DeviceInfo, LogprobeError, devices
from tests.fake_adb_server import FakeAdbServer, free_port

if TYPE_CHECKING:
    from collections.abc import Iterator

posix_only = pytest.mark.skipif(
    sys.platform == "win32",
    reason="a script cannot play adb on Windows: adb there must be adb.exe",
)


@pytest.fixture(autouse=True)
def default_port(monkeypatch: pytest.MonkeyPatch) -> int:
    """Move the default port off 5037, so that no real adb server is touched.

    This is the only place in this file that is tied to the implementation.
    As a second guard, a connection to port 5037 fails the test.
    """
    port = free_port()
    monkeypatch.setattr("logprobe._adb.address.DEFAULT_PORT", port)

    for name in ("connect", "connect_ex"):
        real = getattr(socket.socket, name)

        def guarded(sock: socket.socket, address: object, real=real) -> object:
            assert not (isinstance(address, tuple) and address[1] == 5037), (
                "a test tried to connect to the real adb port"
            )
            return real(sock, address)

        monkeypatch.setattr(socket.socket, name, guarded)
    return port


# --- the three ways in -------------------------------------------------------


def aopen(**kwargs: object) -> Device:
    async def guarded() -> Device:
        async with asyncio.timeout(30):
            return await Device.aopen(**kwargs)  # ty: ignore[invalid-argument-type]

    return asyncio.run(guarded())


CALLS = {"devices": devices, "Device": Device, "aopen": aopen}

# Windows takes about two seconds to refuse a connection, so tests that need an
# absent server run through one call where the three have nothing of their own.
one_call = pytest.mark.parametrize("call", ["devices"])


@pytest.fixture(params=list(CALLS))
def call(request: pytest.FixtureRequest) -> str:
    return request.param


def open_with(call: str, **kwargs: object) -> object:
    return CALLS[call](**kwargs)  # ty: ignore[invalid-argument-type]


def assert_answered(result: object, port: int) -> None:
    """The call reached the server on ``port``, which lists the one device "a"."""
    if isinstance(result, list):
        assert [info.serial for info in result] == ["a"], "wrong device list"
    else:
        assert isinstance(result, Device)
        assert (result.serial, result.server) == ("a", ("127.0.0.1", port))


def failure(call: str, **kwargs: object) -> LogprobeError:
    with pytest.raises(LogprobeError) as info:
        open_with(call, **kwargs)
    return info.value


def unavailable(call: str, **kwargs: object) -> dict[str, object]:
    error = failure(call, **kwargs)
    assert error.code == "adb_server_unavailable", error.message
    return error.details


BASE_KEYS = {"host", "port", "auto_start_allowed", "reason", "error"}


@pytest.fixture
def closed_port() -> Iterator[int]:
    """A port that refuses connections: bound, so nobody else gets it, not listening."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        yield sock.getsockname()[1]


@pytest.fixture
def at_default(default_port: int) -> Iterator[FakeAdbServer]:
    """A fake server on the default address; not started yet."""
    server = FakeAdbServer(default_port)
    server.add_device("a")
    try:
        yield server
    finally:
        server.stop()


# --- the address -------------------------------------------------------------

# Where the call must go is "{server}"; every source that must lose points to
# "{closed}" or holds nonsense, so that reading it in its place fails.
ORDER = {
    "argument-first": (
        "tcp:127.0.0.1:{server}",
        {
            "ADB_SERVER_SOCKET": "tcp:127.0.0.1:{closed}",
            "ANDROID_ADB_SERVER_ADDRESS": "127.0.0.1",
            "ANDROID_ADB_SERVER_PORT": "{closed}",
        },
    ),
    "socket-over-address-and-port": (
        None,
        {
            "ADB_SERVER_SOCKET": "tcp:127.0.0.1:{server}",
            "ANDROID_ADB_SERVER_ADDRESS": "127.0.0.1",
            "ANDROID_ADB_SERVER_PORT": "{closed}",
        },
    ),
    "socket-set-others-not-read": (
        None,
        {
            "ADB_SERVER_SOCKET": "tcp:127.0.0.1:{server}",
            "ANDROID_ADB_SERVER_ADDRESS": "adb.example.invalid",
            "ANDROID_ADB_SERVER_PORT": "nonsense",
        },
    ),
    "address-with-port": (
        None,
        {
            "ANDROID_ADB_SERVER_ADDRESS": "127.0.0.1",
            "ANDROID_ADB_SERVER_PORT": "{server}",
        },
    ),
    "port-alone": (None, {"ANDROID_ADB_SERVER_PORT": "{server}"}),
    "empty-socket-and-address": (
        None,
        {
            "ADB_SERVER_SOCKET": "",
            "ANDROID_ADB_SERVER_ADDRESS": "",
            "ANDROID_ADB_SERVER_PORT": "{server}",
        },
    ),
    "localhost-argument": ("tcp:LocalHost:{server}", {}),
    "localhost-socket": (None, {"ADB_SERVER_SOCKET": "tcp:LOCALHOST:{server}"}),
    "localhost-address": (
        None,
        {
            "ANDROID_ADB_SERVER_ADDRESS": "localHost",
            "ANDROID_ADB_SERVER_PORT": "{server}",
        },
    ),
}


@pytest.mark.parametrize(("argument", "variables"), ORDER.values(), ids=ORDER)
def test_address_order(
    fake: FakeAdbServer,
    closed_port: int,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    argument: str | None,
    variables: dict[str, str],
) -> None:
    """Argument, ADB_SERVER_SOCKET, ..._ADDRESS, ..._PORT: the first set wins."""
    fake.add_device("a")
    ports = {"server": fake.port, "closed": closed_port}
    for name, value in variables.items():
        monkeypatch.setenv(name, value.format(**ports))
    if argument is not None:
        argument = argument.format(**ports)
    result = open_with(call, adb_server=argument, start_server=False)
    assert_answered(result, fake.port)


@pytest.mark.parametrize(
    "variables",
    [
        {},
        {
            "ADB_SERVER_SOCKET": "",
            "ANDROID_ADB_SERVER_ADDRESS": "",
            "ANDROID_ADB_SERVER_PORT": "",
        },
        {"ANDROID_ADB_SERVER_ADDRESS": "127.0.0.1"},
    ],
    ids=["nothing-set", "all-empty", "address-without-port"],
)
def test_default_port_is_used(
    at_default: FakeAdbServer,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    variables: dict[str, str],
) -> None:
    """With no port named anywhere, the default port is used."""
    at_default.start()
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    assert_answered(open_with(call, start_server=False), at_default.port)


# --- bad addresses -----------------------------------------------------------


@pytest.fixture
def listener(default_port: int) -> Iterator[socket.socket]:
    """Listens on the default port, to see whether anything connects at all."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", default_port))
        sock.listen()
        yield sock


def assert_no_connection(listener: socket.socket) -> None:
    # A connection, even one already closed again, waits to be accepted.
    assert select.select([listener], [], [], 0)[0] == [], "something connected"


BAD_TCP = [
    "nonsense",
    "127.0.0.1:{port}",
    "tcp:{port}",
    "tcp:adb.example.invalid:{port}",
    "tcp:::1:{port}",
    "tcp:127.0.0.1:0",
    "tcp:127.0.0.1:65536",
    "tcp:127.0.0.1:+{port}",
    "tcp:127.0.0.1: {port}",
]


@pytest.mark.parametrize(
    ("value", "exception"),
    [(text, ValueError) for text in BAD_TCP] + [(5, TypeError), (b"tcp", TypeError)],
)
def test_bad_argument(
    listener: socket.socket, call: str, value: object, exception: type[Exception]
) -> None:
    """A malformed argument is the caller's mistake, found before connecting."""
    if isinstance(value, str):
        value = value.format(port=listener.getsockname()[1])
    with pytest.raises(exception):
        open_with(call, adb_server=value)
    assert_no_connection(listener)


@pytest.mark.parametrize(
    ("name", "value"),
    [("ADB_SERVER_SOCKET", text) for text in BAD_TCP]
    + [
        ("ANDROID_ADB_SERVER_ADDRESS", text)
        for text in ("adb.example.invalid", "::1", "127.0.0.1:{port}")
    ]
    + [
        ("ANDROID_ADB_SERVER_PORT", text)
        for text in ("0", "65536", "+{port}", " {port}", "{port} ", "abc", "{port:06}")
    ],
)
def test_bad_variable(
    listener: socket.socket,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    name: str,
    value: str,
) -> None:
    """A malformed variable gives usage_error naming it, before connecting."""
    monkeypatch.setenv(name, value.format(port=listener.getsockname()[1]))
    error = failure(call)
    assert (error.code, error.details) == ("usage_error", {"variable": name})
    assert_no_connection(listener)


# --- a child process playing adb ---------------------------------------------

# This interpreter is "adb", so "adb start-server" runs the file named
# "start-server" in the current directory. It notes each run, but only the
# variables the tests ask about: a whole environment does not belong in a file.
CHILD_SCRIPT = """\
import json, os, sys, time

names = ("ADB_MDNS", "ADB_SERVER_SOCKET", "ANDROID_ADB_SERVER_ADDRESS",
         "ANDROID_ADB_SERVER_PORT", "LOGPROBE_TEST_MARKER", "LOGPROBE_TEST_WHICH")
record = {{"args": sys.orig_argv[1:],
          "env": {{n: os.environ[n] for n in names if n in os.environ}}}}
with open({log!r}, "a") as file:
    file.write(json.dumps(record) + "\\n")
if {ready!r}:
    limit = time.monotonic() + 10
    while not os.path.exists({ready!r}) and time.monotonic() < limit:
        time.sleep(0.005)
sys.stdout.buffer.write({stdout!r})
sys.stderr.buffer.write({stderr!r})
sys.exit({status})
"""


class ChildAdb:
    """The script that runs when this interpreter is started as ``adb``."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.log = directory / "runs.jsonl"
        self.plan()

    def plan(
        self,
        status: int = 0,
        stdout: str = "",
        stderr: str = "",
        ready: Path | None = None,
    ) -> None:
        script = CHILD_SCRIPT.format(
            log=str(self.log),
            ready="" if ready is None else str(ready),
            stdout=stdout.encode(),
            stderr=stderr.encode(),
            status=status,
        )
        (self.directory / "start-server").write_text(script, encoding="utf-8")

    def runs(self) -> list[dict[str, object]]:
        if not self.log.exists():
            return []
        lines = self.log.read_text(encoding="utf-8").splitlines()
        return [json.loads(line) for line in lines]


@pytest.fixture
def child(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ChildAdb:
    monkeypatch.chdir(tmp_path)
    return ChildAdb(tmp_path)


# --- when the server may not be started ----------------------------------------


@pytest.mark.parametrize(
    ("kwargs", "variables"),
    [
        ({"start_server": False}, {}),
        ({"adb_server": "tcp:127.0.0.1:{port}"}, {}),
        ({}, {"ADB_SERVER_SOCKET": "tcp:127.0.0.1:{port}"}),
        ({}, {"ANDROID_ADB_SERVER_ADDRESS": "127.0.0.1"}),
        ({}, {"ANDROID_ADB_SERVER_PORT": "{port}"}),
    ],
    ids=["start_server-false", "argument", "socket", "address", "port"],
)
def test_no_start(
    child: ChildAdb,
    default_port: int,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    kwargs: dict[str, object],
    variables: dict[str, str],
) -> None:
    """start_server=False or an explicit address, even the default one: no adb."""
    monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    for name, value in variables.items():
        monkeypatch.setenv(name, value.format(port=default_port))
    kwargs = {
        name: value.format(port=default_port) if isinstance(value, str) else value
        for name, value in kwargs.items()
    }
    details = unavailable(call, **kwargs)
    assert set(details) == BASE_KEYS
    assert (details["host"], details["port"]) == ("127.0.0.1", default_port)
    assert details["auto_start_allowed"] is False
    assert child.runs() == [], "adb was run"


# --- starting the server -------------------------------------------------------


def test_command_and_environment(
    child: ChildAdb, monkeypatch: pytest.MonkeyPatch, call: str
) -> None:
    """One "start-server", without address variables, with mDNS off."""
    for name in (
        "ADB_SERVER_SOCKET",
        "ANDROID_ADB_SERVER_ADDRESS",
        "ANDROID_ADB_SERVER_PORT",
    ):
        monkeypatch.setenv(name, "")
    monkeypatch.setenv("ADB_MDNS", "1")
    monkeypatch.setenv("LOGPROBE_TEST_MARKER", "kept")
    unavailable(call, adb=sys.executable)
    assert child.runs() == [
        {
            "args": ["start-server"],
            "env": {"ADB_MDNS": "0", "LOGPROBE_TEST_MARKER": "kept"},
        }
    ]


@pytest.mark.parametrize(
    ("status", "stdout", "stderr", "output"),
    [
        (3, "on stdout", "on stderr", "on stderr"),
        (3, "on stdout", "", "on stdout"),
        (1, "", "x" * 3000, "x" * 2000),
        (1, "y" * 3000, "", "y" * 2000),
        (0, "started", "", "started"),
        (0, "", "", ""),
    ],
    ids=["stderr", "stdout", "long-stderr", "long-stdout", "exit-0", "silent"],
)
@one_call
def test_start_that_does_not_help(
    child: ChildAdb,
    default_port: int,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    status: int,
    stdout: str,
    stderr: str,
    output: str,
) -> None:
    """The server stays away: the error says what adb did and printed."""
    child.plan(status=status, stdout=stdout, stderr=stderr)
    monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    details = unavailable(call)
    assert set(details) == BASE_KEYS | {
        "start_server_returncode",
        "start_server_output",
    }
    assert (details["host"], details["port"]) == ("127.0.0.1", default_port)
    assert details["auto_start_allowed"] is True
    assert details["start_server_returncode"] == status
    assert details["start_server_output"] == output
    assert len(child.runs()) == 1


def test_start_that_helps(
    child: ChildAdb, at_default: FakeAdbServer, tmp_path: Path, call: str
) -> None:
    """When the server answers after "start-server", the call goes through."""
    ready = tmp_path / "ready"
    child.plan(ready=ready)
    finished = threading.Event()

    def serve_once_adb_runs() -> None:
        while not child.log.exists():
            if finished.wait(0.005):
                return
        at_default.start()
        ready.touch()

    thread = threading.Thread(target=serve_once_adb_runs)
    thread.start()
    try:
        result = open_with(call, adb=sys.executable)
    finally:
        finished.set()
        thread.join()
    assert_answered(result, at_default.port)
    assert len(child.runs()) == 1


# --- finding adb -------------------------------------------------------------


def script_adb(directory: Path, which: str) -> None:
    """An executable ``adb`` in ``directory`` that runs the child script."""
    directory.mkdir(parents=True)
    path = directory / "adb"
    path.write_text(
        f"#!/bin/sh\nLOGPROBE_TEST_WHICH={which} exec "
        f'{shlex.quote(sys.executable)} "$@"\n',
        encoding="utf-8",
    )
    path.chmod(0o755)


@pytest.mark.parametrize("source", ["argument", "LOGPROBE_ADB"])
@one_call
def test_named_adb_that_is_missing(
    child: ChildAdb,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    source: str,
) -> None:
    """A named adb that is not there: nothing else is run in its place."""
    for name in ("path", "sdk/platform-tools"):
        script_adb(tmp_path / name, "other")
    monkeypatch.setenv("PATH", str(tmp_path / "path"))
    monkeypatch.setenv("ANDROID_HOME", str(tmp_path / "sdk"))
    missing = str(tmp_path / "missing" / "adb")
    kwargs = {}
    if source == "argument":
        kwargs["adb"] = missing
        monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    else:
        monkeypatch.setenv("LOGPROBE_ADB", missing)
    details = unavailable(call, **kwargs)
    assert set(details) == BASE_KEYS
    assert details["auto_start_allowed"] is True
    reason = str(details["reason"])
    assert "adb" in reason, reason
    assert "not found" in reason, reason
    assert child.runs() == [], "another adb was run"


def test_missing_adb_does_not_matter_while_the_server_answers(
    at_default: FakeAdbServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
) -> None:
    """adb is looked for only when the server has to be started."""
    at_default.start()
    monkeypatch.setenv("LOGPROBE_ADB", str(tmp_path / "missing"))
    assert_answered(open_with(call), at_default.port)
    result = open_with(call, adb=str(tmp_path / "missing"))
    assert_answered(result, at_default.port)


@pytest.mark.parametrize(
    "source", ["argument", "LOGPROBE_ADB", "argument-over-LOGPROBE_ADB"]
)
@one_call
def test_named_adb_is_run(
    child: ChildAdb,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    source: str,
) -> None:
    """The argument, else LOGPROBE_ADB, names the adb that is run."""
    kwargs = {}
    if source == "LOGPROBE_ADB":
        monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    else:
        kwargs["adb"] = sys.executable
        if source == "argument-over-LOGPROBE_ADB":
            monkeypatch.setenv("LOGPROBE_ADB", str(tmp_path / "missing"))
    unavailable(call, **kwargs)
    assert len(child.runs()) == 1


@pytest.mark.parametrize("source", ["argument", "LOGPROBE_ADB"])
@one_call
def test_bare_name_is_searched_on_path(
    child: ChildAdb, monkeypatch: pytest.MonkeyPatch, call: str, source: str
) -> None:
    """A name without a directory is looked up on PATH."""
    interpreter = Path(sys.executable)
    monkeypatch.setenv("PATH", str(interpreter.parent))
    kwargs = {}
    if source == "argument":
        kwargs["adb"] = interpreter.name
    else:
        monkeypatch.setenv("LOGPROBE_ADB", interpreter.name)
    unavailable(call, **kwargs)
    assert len(child.runs()) == 1


@posix_only
@pytest.mark.parametrize(
    ("present", "expected"),
    [
        (["path", "home", "root"], "path"),
        (["home", "root"], "home"),
        (["home"], "home"),
        (["root"], "root"),
    ],
    ids=["path-first", "home-before-sdk-root", "home", "sdk-root"],
)
@one_call
def test_adb_on_path_and_in_the_sdk(
    child: ChildAdb,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    present: list[str],
    expected: str,
) -> None:
    """PATH, then platform-tools under ANDROID_HOME, then ANDROID_SDK_ROOT."""
    places = {
        "path": tmp_path / "path",
        "home": tmp_path / "home" / "platform-tools",
        "root": tmp_path / "root" / "platform-tools",
    }
    for name in present:
        script_adb(places[name], name)
    monkeypatch.setenv("PATH", str(places["path"]))
    monkeypatch.setenv("ANDROID_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("ANDROID_SDK_ROOT", str(tmp_path / "root"))
    unavailable(call)
    (run,) = child.runs()
    assert run["args"] == ["start-server"]
    assert run["env"]["LOGPROBE_TEST_WHICH"] == expected  # ty: ignore[not-subscriptable]


# --- the device list ---------------------------------------------------------


class _RawBytes(str):
    """A reply that may hold bytes that are not UTF-8, written as surrogates."""

    __slots__ = ()

    def encode(self, encoding: str = "utf-8", errors: str = "strict") -> bytes:
        assert errors == "strict"
        return super().encode(encoding, "surrogateescape")


NO_PERMISSIONS = (
    "no permissions (user in plugdev group; are your udev rules wrong?); "
    "see [http://developer.android.com/tools/device.html]"
)
DEVICE_LINES = (
    "zulu-5554          device product:sdk model:Pixel_8 device:husky transport_id:12\n"
    "R58M123ABC         unauthorized transport_id:3\n"
    f"usb1               {NO_PERMISSIONS} transport_id:4\n"
    "bad\udcff          device transport_id:5\n"
    "(no serial number) offline\n"
    "alpha              offline\n"
)
# In the order of the reply, which is not sorted.
LISTED = [
    DeviceInfo("zulu-5554", "device", "Pixel_8", "sdk", "husky", "12"),
    DeviceInfo("R58M123ABC", "unauthorized", None, None, None, "3"),
    DeviceInfo("usb1", NO_PERMISSIONS, None, None, None, "4"),
    DeviceInfo("(no serial number)", "offline", None, None, None, None),
    DeviceInfo("alpha", "offline", None, None, None, None),
]


@pytest.fixture
def listing(fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch) -> str:
    """The address of a fake server that replies with ``DEVICE_LINES``."""
    monkeypatch.setattr(fake, "_devices_text", lambda: _RawBytes(DEVICE_LINES))
    return fake.address


def test_device_list(listing: str) -> None:
    """Fields, types, order; a serial that is not UTF-8 is left out."""
    result = devices(adb_server=listing, start_server=False)
    assert result == LISTED
    assert all(type(info) is DeviceInfo for info in result)
    assert type(result[0].transport_id) is str
    with pytest.raises(dataclasses.FrozenInstanceError):
        result[0].state = "offline"  # ty: ignore[invalid-assignment]


@pytest.mark.parametrize("opener", ["Device", "aopen"])
def test_device_sees_the_same_list(listing: str, opener: str) -> None:
    error = failure(opener, serial="gone", adb_server=listing, start_server=False)
    assert error.code == "device_not_found"
    assert error.details["attached"] == [info.serial for info in LISTED]
