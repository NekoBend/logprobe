"""Finding the adb server, starting it and listing devices, as a caller sees it.

The tests use only the public API, so that they do not depend on how it is
built. They act on it from outside: environment variables, files, a fake adb
server, and this Python interpreter playing ``adb``.

No real adb server is touched: every test here runs behind the guard of
tests/default_server.py.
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
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import Device, DeviceInfo, LogprobeError, devices
from logprobe._adb import server as adb_server_module
from tests.default_server import DEFAULT_PORT
from tests.fake_adb_server import FakeAdbServer, _Handler, _Server

if TYPE_CHECKING:
    from collections.abc import Iterator

posix_only = pytest.mark.skipif(
    sys.platform == "win32",
    reason="a script cannot play adb on Windows: adb there must be adb.exe",
)

pytestmark = pytest.mark.usefixtures("network_guard")


@pytest.fixture(autouse=True)
def no_developer_adb(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Leave no adb to be found; the lookup tests set what they need.

    The variables that could name one are removed for every test already
    (see conftest.py), so PATH is left, and on Windows the extensions tried.
    """
    monkeypatch.setenv("PATH", str(tmp_path_factory.mktemp("empty-path")))
    if sys.platform == "win32":
        monkeypatch.setenv("PATHEXT", ".EXE")


def test_the_default_address_is_turned_to_the_stand_in(
    stand_in: socket.socket,
) -> None:
    """A check of this file's own guard, on which the safety of the rest rests."""
    # Without the guard, the connection below would reach a real adb server.
    assert {"connect", "connect_ex"} <= set(vars(socket.socket)), "guard is missing"
    stand_in.listen()
    for method in ("connect", "connect_ex"):
        with socket.socket() as sock:
            getattr(sock, method)(("127.0.0.1", DEFAULT_PORT))
            assert sock.getpeername() == stand_in.getsockname()
            accepted, peer = stand_in.accept()
            with accepted:
                assert peer == sock.getsockname()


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


def assert_answered(result: object, port: int, host: str = "127.0.0.1") -> None:
    """The call reached the server on ``port``, which lists the one device "a"."""
    if isinstance(result, list):
        assert [info.serial for info in result] == ["a"], "wrong device list"
    else:
        assert isinstance(result, Device)
        assert (result.serial, result.server) == ("a", (host, port))


def failure(call: str, **kwargs: object) -> LogprobeError:
    with pytest.raises(LogprobeError) as info:
        open_with(call, **kwargs)
    return info.value


def unavailable(call: str, **kwargs: object) -> dict[str, object]:
    error = failure(call, **kwargs)
    assert error.code == "adb_server_unavailable", error.message
    for key in ("reason", "error"):
        text = error.details[key]
        assert isinstance(text, str)
        assert text, f"empty {key}"
    return error.details


BASE_KEYS = {"host", "port", "auto_start_allowed", "reason", "error"}


# --- the address -------------------------------------------------------------

# Where the call must go is "{server}"; every source that must lose points to
# "{closed}" or holds nonsense, so that reading it in its place fails.
ORDER = {
    "argument-over-nonsense": (
        "tcp:127.0.0.1:{server}",
        {
            "ADB_SERVER_SOCKET": "nonsense",
            "ANDROID_ADB_SERVER_ADDRESS": "adb.example.invalid",
            "ANDROID_ADB_SERVER_PORT": "nonsense",
        },
    ),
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
    """With no port named anywhere, the port is 5037."""
    at_default.start()
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    assert_answered(open_with(call, start_server=False), DEFAULT_PORT)


# --- IPv6 ----------------------------------------------------------------------


@pytest.fixture
def v6_closed_port() -> Iterator[int]:
    """A port on ::1 that refuses connections; skip where there is no ::1."""
    try:
        sock = socket.socket(socket.AF_INET6)
    except OSError as error:
        pytest.skip(f"no IPv6 on this machine: {error}")
    with sock:
        try:
            sock.bind(("::1", 0))
        except OSError as error:
            pytest.skip(f"no IPv6 loopback on this machine: {error}")
        yield sock.getsockname()[1]


class _Server6(_Server):
    address_family = socket.AF_INET6


class _FakeOnV6(FakeAdbServer):
    """The fake server, listening on ::1 instead of 127.0.0.1."""

    def __init__(self) -> None:
        super().__init__()
        self._server.server_close()  # not bound yet
        self._server = _Server6(("::1", 0), _Handler, bind_and_activate=False)
        self._server.fake = self


@pytest.fixture
def v6_fake(v6_closed_port: int) -> Iterator[FakeAdbServer]:
    assert v6_closed_port  # asked for so that a machine without ::1 is skipped
    server = _FakeOnV6()
    server.add_device("a")
    server.start()
    try:
        yield server
    finally:
        server.stop()


@pytest.mark.parametrize(
    ("argument", "variables"),
    [
        ("tcp:[::1]:{port}", {}),
        (None, {"ADB_SERVER_SOCKET": "tcp:[::1]:{port}"}),
        (
            None,
            {
                "ANDROID_ADB_SERVER_ADDRESS": "[::1]",
                "ANDROID_ADB_SERVER_PORT": "{port}",
            },
        ),
    ],
    ids=["argument", "socket", "address"],
)
def test_ipv6_loopback(
    v6_fake: FakeAdbServer,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    argument: str | None,
    variables: dict[str, str],
) -> None:
    """An IPv6 address is written in brackets; Device.server holds it bare."""
    for name, value in variables.items():
        monkeypatch.setenv(name, value.format(port=v6_fake.port))
    if argument is not None:
        argument = argument.format(port=v6_fake.port)
    result = open_with(call, adb_server=argument, start_server=False)
    assert_answered(result, v6_fake.port, "::1")


@pytest.mark.parametrize(
    ("argument", "variables"),
    [
        ("tcp:[::1%1]:{port}", {}),
        (None, {"ADB_SERVER_SOCKET": "tcp:[::1%1]:{port}"}),
        (
            None,
            {
                "ANDROID_ADB_SERVER_ADDRESS": "[::1%1]",
                "ANDROID_ADB_SERVER_PORT": "{port}",
            },
        ),
    ],
    ids=["argument", "socket", "address"],
)
def test_ipv6_zone_is_accepted(
    network_guard: list[tuple[object, ...]],
    v6_closed_port: int,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    argument: str | None,
    variables: dict[str, str],
) -> None:
    """A zone is part of a good address: it is used to connect and is shown."""
    for name, value in variables.items():
        monkeypatch.setenv(name, value.format(port=v6_closed_port))
    if argument is not None:
        argument = argument.format(port=v6_closed_port)
    details = unavailable(call, adb_server=argument, start_server=False)
    assert (details["host"], details["port"]) == ("::1%1", v6_closed_port)
    # On loopback the zone changes nothing that could be seen from the far end,
    # so look at what the socket was given: interface number 1, as part of the
    # host or as the scope. asyncio's own connections (Windows) go elsewhere.
    ours = [
        address
        for address in network_guard
        if (str(address[0]).partition("%")[0], address[1]) == ("::1", v6_closed_port)
    ]
    assert ours, "nothing connected"
    for address in ours:
        assert str(address[0]).endswith("%1") or address[3:] == (1,), address


# --- bad addresses -----------------------------------------------------------


@pytest.fixture
def listener(stand_in: socket.socket) -> socket.socket:
    """Listens on the stand-in port, to see whether anything connects at all.

    A connection to the default address arrives here too.
    """
    stand_in.listen()
    return stand_in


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
    saw_ready = os.path.exists({ready!r})
    status = {status} if saw_ready else {gave_up}
    with open({end!r}, "w") as file:
        json.dump({{"saw_ready": saw_ready, "status": status}}, file)
    if not saw_ready:
        sys.stderr.write("test fixture: the fake server was not started in 10 s")
        sys.exit(status)
sys.stdout.buffer.write({stdout!r})
sys.stderr.buffer.write({stderr!r})
sys.exit({status})
"""


# The child's exit status when the test never got its fake server ready.
GAVE_UP = 97


class ChildAdb:
    """The script that runs when this interpreter is started as ``adb``."""

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.log = directory / "runs.jsonl"
        self.end = directory / "end.json"
        # Not 0: after a 0 the server is looked for during the whole start
        # limit, which the tests that only ask what was run need not wait for.
        self.plan(status=1)

    def plan(
        self,
        status: int = 0,
        stdout: str = "",
        stderr: str = "",
        ready: Path | None = None,
    ) -> None:
        script = CHILD_SCRIPT.format(
            log=str(self.log),
            end=str(self.end),
            ready="" if ready is None else str(ready),
            stdout=stdout.encode(),
            stderr=stderr.encode(),
            status=status,
            gave_up=GAVE_UP,
        )
        (self.directory / "start-server").write_text(script, encoding="utf-8")

    def runs(self) -> list[dict[str, object]]:
        if not self.log.exists():
            return []
        lines = self.log.read_text(encoding="utf-8").splitlines()
        return [json.loads(line) for line in lines]

    def ending(self) -> object:
        """What a run that waited for ``ready`` noted before it exited."""
        if not self.end.exists():
            return None
        return json.loads(self.end.read_text(encoding="utf-8"))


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
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    kwargs: dict[str, object],
    variables: dict[str, str],
) -> None:
    """start_server=False or an explicit address, even the default one: no adb."""
    monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    for name, value in variables.items():
        monkeypatch.setenv(name, value.format(port=DEFAULT_PORT))
    kwargs = {
        name: value.format(port=DEFAULT_PORT) if isinstance(value, str) else value
        for name, value in kwargs.items()
    }
    details = unavailable(call, **kwargs)
    assert set(details) == BASE_KEYS
    assert (details["host"], details["port"]) == ("127.0.0.1", DEFAULT_PORT)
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
        (3, "on stdout", "on stderr", r"on stderr\non stdout"),
        (3, "on stdout", "", "on stdout"),
        (1, "", "x" * 3000, "x" * 2000),
        (1, "y" * 3000, "", "y" * 2000),
        (0, "started", "", "started"),
        (0, "", "", ""),
        (3, "", "a\x1b[1m\r\nb\n", r"a\x1b[1m\r\nb"),
        # Cut to 2000 characters first, then escaped.
        (3, "", "x" * 1999 + "\x07yz", "x" * 1999 + r"\x07"),
    ],
    ids=[
        "both",
        "stdout",
        "long-stderr",
        "long-stdout",
        "exit-0",
        "silent",
        "controls",
        "cut-then-escaped",
    ],
)
@one_call
def test_start_that_does_not_help(
    child: ChildAdb,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    status: int,
    stdout: str,
    stderr: str,
    output: str,
) -> None:
    """The server stays away: the error says what adb did and printed."""
    child.plan(status=status, stdout=stdout, stderr=stderr)
    # After a status of 0 the server is looked for until this limit, which also
    # has to leave the child Python the time to start and end.
    if status == 0:
        monkeypatch.setattr(adb_server_module, "START_SERVER_TIMEOUT", 5.0)
    monkeypatch.setenv("LOGPROBE_ADB", sys.executable)
    details = unavailable(call)
    assert set(details) == BASE_KEYS | {
        "start_server_returncode",
        "start_server_output",
    }
    assert (details["host"], details["port"]) == ("127.0.0.1", DEFAULT_PORT)
    assert details["auto_start_allowed"] is True
    assert details["start_server_returncode"] == status
    assert details["start_server_output"] == output
    assert len(child.runs()) == 1


@pytest.mark.parametrize("status", [0, 1])
def test_start_that_helps(
    child: ChildAdb,
    at_default: FakeAdbServer,
    tmp_path: Path,
    call: str,
    status: int,
) -> None:
    """When the server answers after "start-server", the call goes through.

    Whatever the command's exit status: what counts is whether the server answers.
    """
    ready = tmp_path / "ready"
    child.plan(status=status, ready=ready)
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
        # Whatever the call did: did the child get what the test set up for it?
        assert child.ending() == {"saw_ready": True, "status": status}, (
            "test fixture: the child did not see the fake server start"
        )
    assert_answered(result, DEFAULT_PORT)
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
    assert child.runs() == [], "another adb was run"


@pytest.mark.parametrize("adb", ["missing", "runnable"])
def test_adb_is_left_alone_while_the_server_answers(
    child: ChildAdb,
    at_default: FakeAdbServer,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    call: str,
    adb: str,
) -> None:
    """A reachable server: a missing adb is no error, a runnable one is not run."""
    path = sys.executable if adb == "runnable" else str(tmp_path / "missing")
    at_default.start()
    monkeypatch.setenv("LOGPROBE_ADB", path)
    assert_answered(open_with(call), DEFAULT_PORT)
    assert_answered(open_with(call, adb=path), DEFAULT_PORT)
    assert child.runs() == [], "adb was run"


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
    """A name without a directory is looked up on PATH; on Windows without .exe too."""
    interpreter = Path(sys.executable)
    name = interpreter.stem if sys.platform == "win32" else interpreter.name
    monkeypatch.setenv("PATH", str(interpreter.parent))
    kwargs = {}
    if source == "argument":
        kwargs["adb"] = name
    else:
        monkeypatch.setenv("LOGPROBE_ADB", name)
    unavailable(call, **kwargs)
    assert len(child.runs()) == 1


@pytest.mark.skipif(
    sys.platform != "win32",
    reason="only Windows would search the current directory and relative entries",
)
@pytest.mark.parametrize("where", ["current-directory", "relative-entry"])
@one_call
def test_bare_name_is_not_searched_in_relative_places(
    monkeypatch: pytest.MonkeyPatch, call: str, where: str
) -> None:
    """On Windows neither the current directory nor a relative PATH entry counts."""
    interpreter = Path(sys.executable)
    if where == "current-directory":
        monkeypatch.chdir(interpreter.parent)  # PATH stays the empty folder
    else:
        monkeypatch.chdir(interpreter.parent.parent)
        monkeypatch.setenv("PATH", interpreter.parent.name)
    monkeypatch.setenv("LOGPROBE_ADB", interpreter.name)
    # Had it been run, the error would hold its exit status.
    details = unavailable(call)
    assert set(details) == BASE_KEYS
    assert details["auto_start_allowed"] is True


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
    """Fields and types; also the order of the list and the line left out.

    The order of the reply is kept, and a device whose serial is not UTF-8 is
    left out. The documentation does not spell the order out: it is present
    behaviour, checked because callers see it.
    """
    result = devices(adb_server=listing, start_server=False)
    assert result == LISTED
    assert type(result) is list
    assert all(type(info) is DeviceInfo for info in result)
    assert type(result[0].transport_id) is str
    with pytest.raises(dataclasses.FrozenInstanceError):
        result[0].state = "offline"  # ty: ignore[invalid-assignment]


@pytest.mark.parametrize("opener", ["Device", "aopen"])
def test_device_sees_the_same_list(listing: str, opener: str) -> None:
    """A serial that is not attached is named, with those that are."""
    error = failure(opener, serial="gone", adb_server=listing, start_server=False)
    assert error.code == "device_not_found"
    assert error.details["serial"] == "gone"
    assert error.details["attached"] == [info.serial for info in LISTED]


@pytest.mark.parametrize("opener", ["Device", "aopen"])
@pytest.mark.parametrize("odd", ["bad\udcff", "nul\0", "cr\rx"], ids=ascii)
def test_a_ready_device_that_cannot_be_named_is_not_overlooked(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch, opener: str, odd: str
) -> None:
    """The other device is not the only one, so it is not chosen by itself."""
    lines = f"good device\n{odd} device product:x\n"
    monkeypatch.setattr(fake, "_devices_text", lambda: _RawBytes(lines))
    error = failure(opener, adb_server=fake.address, start_server=False)
    assert error.code == "multiple_devices"
    assert error.details == {"serials": ["good"]}
    assert "1 with a serial that cannot be used" in error.message
    assert [info.serial for info in devices(adb_server=fake.address)] == ["good"]
    chosen = open_with(opener, serial="good", adb_server=fake.address)
    assert isinstance(chosen, Device)
    assert chosen.serial == "good"


@pytest.mark.parametrize("opener", ["Device", "aopen"])
@pytest.mark.parametrize("state", ["offline", "unauthorized"])
def test_a_device_that_cannot_be_named_and_is_not_ready_changes_nothing(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch, opener: str, state: str
) -> None:
    lines = f"bad\udcff {state}\ngood device\n"
    monkeypatch.setattr(fake, "_devices_text", lambda: _RawBytes(lines))
    chosen = open_with(opener, adb_server=fake.address, start_server=False)
    assert isinstance(chosen, Device)
    assert chosen.serial == "good"


@pytest.mark.parametrize("opener", ["Device", "aopen"])
@pytest.mark.parametrize("other", ["", "a offline\n", "a unauthorized\n"])
def test_two_ready_devices_that_cannot_be_named_are_two_devices(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch, opener: str, other: str
) -> None:
    lines = f"one\udcff device\n{other}two\udcff device\n"
    monkeypatch.setattr(fake, "_devices_text", lambda: _RawBytes(lines))
    error = failure(opener, adb_server=fake.address, start_server=False)
    assert error.code == "multiple_devices"
    assert error.details == {"serials": []}
    assert "2 with a serial that cannot be used" in error.message
    assert "choose one" not in error.message


@pytest.mark.parametrize("opener", ["Device", "aopen"])
@pytest.mark.parametrize("other", ["", "offline", "unauthorized"])
def test_one_ready_device_that_cannot_be_named_is_told(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch, opener: str, other: str
) -> None:
    """The message says it; the code and the details are about the others."""
    line = f"a {other}\n" if other else ""
    monkeypatch.setattr(
        fake, "_devices_text", lambda: _RawBytes(f"{line}one\udcff device\n")
    )
    error = failure(opener, adb_server=fake.address, start_server=False)
    assert error.code == (f"device_{other}" if other else "device_not_found")
    assert error.details == ({"devices": {"a": other}} if other else {})
    assert "a serial that cannot be used" in error.message


@pytest.mark.parametrize("opener", ["Device", "aopen"])
def test_a_device_that_only_looks_like_the_wanted_one_is_not_opened(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch, opener: str
) -> None:
    """U+FFFD stands for bytes that could not be read; a real one is another device."""
    monkeypatch.setattr(
        fake, "_devices_text", lambda: _RawBytes("one\udcff device\ngood device\n")
    )
    options: dict[str, Any] = {"adb_server": fake.address, "start_server": False}
    error = failure(opener, serial="one\ufffd", **options)
    assert error.code == "device_not_found"
    assert error.details == {"serial": "one\ufffd", "attached": ["good"]}
    monkeypatch.setattr(
        fake,
        "_devices_text",
        lambda: _RawBytes("one\udcff offline\none\ufffd device\n"),
    )
    chosen = open_with(opener, serial="one\ufffd", **options)
    assert isinstance(chosen, Device)
    assert chosen.serial == "one\ufffd"


@pytest.mark.parametrize("opener", ["Device", "aopen"])
@pytest.mark.parametrize("state", ["offline", "unauthorized"])
def test_a_device_that_cannot_be_named_and_is_not_ready_is_in_no_error(
    fake: FakeAdbServer, monkeypatch: pytest.MonkeyPatch, opener: str, state: str
) -> None:
    options: dict[str, Any] = {"adb_server": fake.address, "start_server": False}
    odd = f"one\udcff {state}\n"
    monkeypatch.setattr(fake, "_devices_text", lambda: _RawBytes(odd))
    error = failure(opener, **options)
    assert (error.code, error.details) == ("device_not_found", {})
    error = failure(opener, serial="one\ufffd", **options)
    assert error.code == "device_not_found"
    assert error.details == {"serial": "one\ufffd", "attached": []}
    monkeypatch.setattr(
        fake, "_devices_text", lambda: _RawBytes(f"good offline\n{odd}")
    )
    error = failure(opener, **options)
    assert error.code == "device_offline"
    assert error.details == {"devices": {"good": "offline"}}
