"""Server address resolution and the auto-start rule."""

from __future__ import annotations

import ipaddress
import os
import socket
import subprocess
import sys
import threading
from typing import TYPE_CHECKING

import pytest

from logprobe import LogprobeError, _adb
from logprobe._adb import server as adb_server_module
from tests.default_server import DEFAULT_PORT
from tests.fake_adb_server import FakeAdbServer, free_port

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from tests.default_server import DefaultRoute

ADB_NAME = "adb.exe" if sys.platform == "win32" else "adb"


def make_adb(directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / ADB_NAME
    path.write_bytes(b"")
    path.chmod(0o755)
    return path


def assert_same_path(actual: str | None, expected: Path) -> None:
    """Compare paths, not strings: Windows may report ``adb.EXE`` for ``adb.exe``."""
    assert actual is not None
    assert os.path.normcase(actual) == os.path.normcase(str(expected))


def listed(
    address: _adb.ServerAddress, *, adb: str | None = None, start_server: bool = True
) -> list[str]:
    """The serials the server lists, after starting it if that is allowed."""
    sock = _adb.connect_or_start(address, adb=adb, start_server=start_server)
    return [info.serial for info in _adb.list_devices(sock)]


def assert_names(message: str, value: str) -> None:
    """The message quotes the value, or the host or port of it that is wrong."""
    host, _, port = value.removeprefix("tcp:").rpartition(":")
    parts = (value, host, host.removeprefix("[").removesuffix("]"), port)
    assert any(repr(part) in message for part in parts), message


# --- address resolution ----------------------------------------------------


def test_default_address_is_flagged_default() -> None:
    assert _adb.resolve_server_address() == _adb.ServerAddress(
        "127.0.0.1", 5037, is_default=True
    )


def test_explicit_argument_wins_over_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ADB_SERVER_SOCKET", "tcp:10.0.0.1:1111")
    monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", "2222")
    assert _adb.resolve_server_address("tcp:192.0.2.7:3333") == _adb.ServerAddress(
        "192.0.2.7", 3333, is_default=False
    )


def test_socket_variable_wins_over_port_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ADB_SERVER_SOCKET", "tcp:10.0.0.1:1111")
    monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", "2222")
    assert _adb.resolve_server_address() == _adb.ServerAddress(
        "10.0.0.1", 1111, is_default=False
    )


def test_port_variable_uses_loopback_host(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", "2222")
    assert _adb.resolve_server_address() == _adb.ServerAddress(
        "127.0.0.1", 2222, is_default=False
    )


def test_bracketed_ipv6_host_is_unwrapped() -> None:
    assert _adb.resolve_server_address("tcp:[::1]:5037").host == "::1"


@pytest.mark.parametrize(
    "value",
    [
        "",
        "127.0.0.1:5037",
        "tcp:127.0.0.1",
        "tcp::5037",
        "tcp:127.0.0.1:0",
        "tcp:127.0.0.1:65536",
        "tcp:127.0.0.1:port",
        "local:abc",
    ],
)
def test_malformed_argument_raises_value_error(value: str) -> None:
    with pytest.raises(ValueError, match="adb server argument") as info:
        _adb.resolve_server_address(value)
    assert_names(str(info.value), value)


def test_non_string_argument_raises_type_error() -> None:
    with pytest.raises(TypeError):
        _adb.resolve_server_address(5037)  # ty: ignore[invalid-argument-type]


def test_malformed_socket_variable_is_usage_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ADB_SERVER_SOCKET", "nonsense")
    with pytest.raises(LogprobeError) as info:
        _adb.resolve_server_address()
    assert info.value.code == "usage_error"
    assert info.value.details == {"variable": "ADB_SERVER_SOCKET"}
    assert "ADB_SERVER_SOCKET" in str(info.value)


# 5,000 digits: past int()'s default digit limit, within Windows' limit on the
# length of an environment variable.
@pytest.mark.parametrize("value", ["abc", "0", "65536", "-1", "12 34", "1" * 5_000])
def test_malformed_port_variable_is_usage_error(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", value)
    with pytest.raises(LogprobeError) as info:
        _adb.resolve_server_address()
    assert info.value.code == "usage_error"
    assert info.value.details == {"variable": "ANDROID_ADB_SERVER_PORT"}


ACCEPTED_HOSTS = [
    ("tcp:127.0.0.1:5037", "127.0.0.1"),
    ("tcp:10.1.2.3:1", "10.1.2.3"),
    ("tcp:[::1]:5037", "::1"),
    ("tcp:[2001:0DB8:0:0:0:0:0:1]:5037", "2001:db8::1"),
    ("tcp:[0:0:0:0:0:0:0:1]:5037", "::1"),
    ("tcp:LOCALHOST:5037", "127.0.0.1"),
    ("tcp:LocalHost:5037", "127.0.0.1"),
    ("tcp:[fe80::1%eth0]:5037", "fe80::1%eth0"),
    ("tcp:[fe80::1%12]:5037", "fe80::1%12"),
    ("tcp:[fe80::1%br-1.5_x]:5037", "fe80::1%br-1.5_x"),
    (f"tcp:[fe80::1%{'a' * 63}]:5037", f"fe80::1%{'a' * 63}"),
]


@pytest.mark.parametrize(("text", "host"), ACCEPTED_HOSTS)
def test_accepted_hosts_become_canonical_numeric(text: str, host: str) -> None:
    assert _adb.resolve_server_address(text).host == host


@pytest.mark.parametrize(("text", "host"), ACCEPTED_HOSTS)
def test_accepted_hosts_in_environment(
    monkeypatch: pytest.MonkeyPatch, text: str, host: str
) -> None:
    monkeypatch.setenv("ADB_SERVER_SOCKET", text)
    port = int(text.rsplit(":", 1)[1])
    assert _adb.resolve_server_address() == _adb.ServerAddress(
        host, port, is_default=False
    )


REJECTED_HOSTS = [
    "tcp:adb.example.invalid:5037",
    "tcp::5037",
    "tcp:bad host:5037",
    "tcp:[not-an-ip]:5037",
    "tcp:1.2.3:5037",
    "tcp:256.1.1.1:5037",
    "tcp:[127.0.0.1]:5037",
    "tcp:::1:5037",
    "tcp:[]:5037",
    "tcp:localhost.:5037",
    "tcp:[fe80::1%]:5037",
    "tcp:[fe80::1%a b]:5037",
    "tcp:[fe80::1%a..b]:5037",
    "tcp:[fe80::1%.a]:5037",
    "tcp:[fe80::1%a.]:5037",
    "tcp:[fe80::1%a%b]:5037",
    "tcp:[fe80::1%a/b]:5037",
    "tcp:[fe80::1%e\u00e9]:5037",
    "tcp:[fe80::1%a\n]:5037",
    f"tcp:[fe80::1%{'a' * 64}]:5037",
]


@pytest.mark.parametrize("value", REJECTED_HOSTS)
def test_non_ip_host_argument_is_value_error(value: str) -> None:
    with pytest.raises(ValueError, match="adb server argument") as info:
        _adb.resolve_server_address(value)
    assert_names(str(info.value), value)


def test_scope_id_with_nul_is_rejected() -> None:
    # NUL cannot be stored in an environment variable, so only the argument.
    with pytest.raises(ValueError, match="adb server argument"):
        _adb.resolve_server_address("tcp:[fe80::1%a\x00b]:5037")


@pytest.mark.parametrize("value", REJECTED_HOSTS)
def test_non_ip_host_variable_is_usage_error(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("ADB_SERVER_SOCKET", value)
    with pytest.raises(LogprobeError) as info:
        _adb.resolve_server_address()
    assert info.value.code == "usage_error"
    assert info.value.details == {"variable": "ADB_SERVER_SOCKET"}
    assert "ADB_SERVER_SOCKET" in str(info.value)
    assert_names(str(info.value), value)


def test_resolve_and_connect_never_look_up_a_name(
    monkeypatch: pytest.MonkeyPatch, fake: FakeAdbServer
) -> None:
    real_getaddrinfo = socket.getaddrinfo
    lookups: list[object] = []

    def guarded_getaddrinfo(host: object, *args: object, **kwargs: object) -> object:
        if isinstance(host, bytes):
            host = host.decode("ascii")
        lookups.append(host)
        flags = kwargs.get("flags", 0)
        assert isinstance(flags, int)
        if not flags & socket.AI_NUMERICHOST:
            msg = f"getaddrinfo without AI_NUMERICHOST for {host!r}"
            raise AssertionError(msg)
        try:
            ipaddress.ip_address(str(host))
        except ValueError:
            msg = f"name lookup attempted: {host!r}"
            raise AssertionError(msg) from None
        return real_getaddrinfo(host, *args, **kwargs)  # ty: ignore[invalid-argument-type]

    def forbidden_gethostbyname(host: str) -> str:
        msg = f"gethostbyname called: {host!r}"
        raise AssertionError(msg)

    monkeypatch.setattr(socket, "getaddrinfo", guarded_getaddrinfo)
    monkeypatch.setattr(socket, "gethostbyname", forbidden_gethostbyname)

    for spelling in ("LOCALHOST", "localhost", "127.0.0.1"):
        address = _adb.resolve_server_address(f"tcp:{spelling}:{fake.port}")
        assert address.host == "127.0.0.1"
        assert listed(address, start_server=False) == []
        assert _adb.server_version(address) > 0
    # Only numeric hosts ever reached getaddrinfo.
    assert lookups
    assert set(lookups) == {"127.0.0.1"}

    with pytest.raises(ValueError, match="adb\\.example\\.invalid"):
        _adb.resolve_server_address(f"tcp:adb.example.invalid:{fake.port}")
    assert set(lookups) == {"127.0.0.1"}


def test_connecting_refuses_a_non_numeric_host_without_a_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real_getaddrinfo = socket.getaddrinfo
    calls: list[object] = []

    def guarded_getaddrinfo(host: object, *args: object, **kwargs: object) -> object:
        calls.append(host)
        flags = kwargs.get("flags", 0)
        assert isinstance(flags, int)
        if not flags & socket.AI_NUMERICHOST:
            msg = f"getaddrinfo without AI_NUMERICHOST for {host!r}"
            raise AssertionError(msg)
        return real_getaddrinfo(host, *args, **kwargs)  # ty: ignore[invalid-argument-type]

    monkeypatch.setattr(socket, "getaddrinfo", guarded_getaddrinfo)
    # No such address can be made, so nothing can connect to it.
    with pytest.raises(ValueError, match="adb\\.example\\.invalid"):
        _adb.ServerAddress("adb.example.invalid", 5037, is_default=False)
    assert calls == []


def test_long_scope_id_fails_as_a_connection_error_not_a_unicode_error() -> None:
    address = _adb.resolve_server_address(f"tcp:[fe80::1%{'a' * 63}]:{free_port()}")
    with pytest.raises(LogprobeError) as info:
        _adb.connect(address, 1.0)
    assert info.value.code == "adb_server_unavailable"
    with pytest.raises(LogprobeError) as info:
        listed(address)
    assert info.value.code == "adb_server_unavailable"


def test_scope_id_rejection_states_the_zone_rule() -> None:
    with pytest.raises(ValueError, match="zone"):
        _adb.resolve_server_address("tcp:[fe80::1%a b]:5037")
    with pytest.raises(ValueError, match="not-an-ip") as other:
        _adb.resolve_server_address("tcp:[not-an-ip]:5037")
    assert "zone" not in str(other.value)


# --- auto-start rule -------------------------------------------------------


class StartRecorder:
    """Stands in for subprocess.run; optionally brings a fake server up."""

    def __init__(
        self,
        bring_up: tuple[FakeAdbServer, DefaultRoute] | None = None,
        *,
        returncode: int = 0,
        stdout: bytes = b"",
        stderr: bytes = b"",
    ) -> None:
        self.calls: list[tuple[list[str], dict[str, object]]] = []
        self.bring_up = bring_up
        self.result = (returncode, stdout, stderr)

    def __call__(
        self, argv: list[str], **kwargs: object
    ) -> subprocess.CompletedProcess[bytes]:
        self.calls.append((argv, kwargs))
        if self.bring_up is not None:
            server, route = self.bring_up
            server.start()
            route.up(server)
        return subprocess.CompletedProcess(argv, *self.result)


@pytest.fixture
def closed_default_port(
    network_guard: object,  # noqa: ARG001  (turns 5037 to a port that refuses)
    default_route: DefaultRoute,
) -> DefaultRoute:
    """Nothing answers on the default address until the test says so."""
    return default_route


@pytest.fixture
def quick_look(monkeypatch: pytest.MonkeyPatch) -> None:
    """Shorten the wait for a server after a start that ended with 0."""
    monkeypatch.setattr(adb_server_module, "START_SERVER_TIMEOUT", 0.3)


@pytest.fixture
def coming_server(closed_default_port: DefaultRoute) -> Iterator[FakeAdbServer]:
    """A fake server that "adb start-server" brings up on the default address."""
    server = FakeAdbServer()
    server.add_device("a")
    try:
        yield server
    finally:
        closed_default_port.down()
        server.stop()


@pytest.fixture
def adb_on_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = make_adb(tmp_path / "bin")
    monkeypatch.setenv("LOGPROBE_ADB", str(path))
    return path


def recorder(
    monkeypatch: pytest.MonkeyPatch,
    bring_up: tuple[FakeAdbServer, DefaultRoute] | None = None,
    **result: object,
) -> StartRecorder:
    rec = StartRecorder(bring_up, **result)  # ty: ignore[invalid-argument-type]
    monkeypatch.setattr(subprocess, "run", rec)
    return rec


def unavailable(**kwargs: object) -> LogprobeError:
    address = _adb.resolve_server_address(kwargs.pop("explicit", None))  # ty: ignore[invalid-argument-type]
    with pytest.raises(LogprobeError) as info:
        listed(address, start_server=bool(kwargs.pop("start_server", True)))
    assert info.value.code == "adb_server_unavailable"
    return info.value


def test_running_server_needs_no_start(
    monkeypatch: pytest.MonkeyPatch, fake: FakeAdbServer
) -> None:
    rec = recorder(monkeypatch)
    listed(_adb.resolve_server_address(fake.address))
    assert rec.calls == []


@pytest.mark.usefixtures("closed_default_port", "adb_on_path")
def test_start_server_disabled_runs_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    rec = recorder(monkeypatch)
    error = unavailable(start_server=False)
    assert rec.calls == []
    assert error.details["host"] == "127.0.0.1"
    assert error.details["port"] == DEFAULT_PORT
    assert error.details["auto_start_allowed"] is False
    assert "start_server is disabled" in str(error.details["reason"])


@pytest.mark.usefixtures("adb_on_path")
def test_explicit_address_runs_nothing(
    monkeypatch: pytest.MonkeyPatch, closed_port: int
) -> None:
    rec = recorder(monkeypatch)
    error = unavailable(explicit=f"tcp:127.0.0.1:{closed_port}")
    assert rec.calls == []
    assert error.details["port"] == closed_port
    assert error.details["auto_start_allowed"] is False


@pytest.mark.usefixtures("adb_on_path")
def test_socket_variable_runs_nothing(
    monkeypatch: pytest.MonkeyPatch, closed_port: int
) -> None:
    rec = recorder(monkeypatch)
    monkeypatch.setenv("ADB_SERVER_SOCKET", f"tcp:127.0.0.1:{closed_port}")
    error = unavailable()
    assert rec.calls == []
    assert error.details["auto_start_allowed"] is False


@pytest.mark.usefixtures("adb_on_path")
def test_port_variable_runs_nothing(
    monkeypatch: pytest.MonkeyPatch, closed_port: int
) -> None:
    rec = recorder(monkeypatch)
    monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", str(closed_port))
    error = unavailable()
    assert rec.calls == []
    assert error.details["auto_start_allowed"] is False


@pytest.mark.usefixtures("closed_default_port")
def test_missing_adb_runs_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rec = recorder(monkeypatch)
    monkeypatch.setenv("PATH", str(tmp_path))
    error = unavailable()
    assert rec.calls == []
    assert error.details["port"] == DEFAULT_PORT
    assert error.details["auto_start_allowed"] is True
    assert "not found" in str(error.details["reason"])


def test_all_conditions_true_starts_server_exactly_once(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    coming_server: FakeAdbServer,
    adb_on_path: Path,
) -> None:
    rec = recorder(monkeypatch, bring_up=(coming_server, closed_default_port))
    assert listed(_adb.resolve_server_address()) == ["a"]
    assert len(rec.calls) == 1
    argv, kwargs = rec.calls[0]
    assert len(argv) == 2
    assert_same_path(argv[0], adb_on_path)
    assert argv[1] == "start-server"
    assert kwargs["timeout"] == 20
    assert kwargs["stdin"] == subprocess.DEVNULL
    assert kwargs["capture_output"] is True


@pytest.mark.usefixtures("adb_on_path")
def test_start_server_gets_mdns_disabled_in_a_copy_of_the_environment(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    coming_server: FakeAdbServer,
) -> None:
    monkeypatch.delenv("ADB_MDNS", raising=False)
    monkeypatch.setenv("LOGPROBE_TEST_MARKER", "kept")
    rec = recorder(monkeypatch, bring_up=(coming_server, closed_default_port))
    listed(_adb.resolve_server_address())
    env = rec.calls[0][1]["env"]
    assert isinstance(env, dict)
    assert env["ADB_MDNS"] == "0"
    assert env["LOGPROBE_TEST_MARKER"] == "kept"
    assert "ADB_MDNS" not in os.environ


@pytest.mark.usefixtures("adb_on_path")
def test_start_server_overrides_an_existing_mdns_setting(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    coming_server: FakeAdbServer,
) -> None:
    monkeypatch.setenv("ADB_MDNS", "1")
    rec = recorder(monkeypatch, bring_up=(coming_server, closed_default_port))
    listed(_adb.resolve_server_address())
    assert rec.calls[0][1]["env"]["ADB_MDNS"] == "0"  # ty: ignore[not-subscriptable]
    assert os.environ["ADB_MDNS"] == "1"


@pytest.mark.usefixtures("closed_default_port", "adb_on_path")
def test_failed_start_reports_returncode_and_stderr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder(monkeypatch, returncode=1, stdout=b"out", stderr=b"boom \xff")
    error = unavailable()
    assert error.details["start_server_returncode"] == 1
    assert error.details["start_server_output"] == r"boom \ufffd\nout"


@pytest.mark.usefixtures("closed_default_port", "adb_on_path", "quick_look")
def test_failed_start_reports_stdout_and_caps_the_output(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder(monkeypatch, returncode=0, stdout=b"x" * 5000)
    error = unavailable()
    assert error.details["start_server_returncode"] == 0
    assert error.details["start_server_output"] == "x" * 2000


@pytest.mark.usefixtures("closed_default_port", "adb_on_path", "quick_look")
def test_failed_start_is_reported_after_one_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rec = recorder(monkeypatch)
    error = unavailable()
    assert len(rec.calls) == 1
    assert error.details["port"] == DEFAULT_PORT
    assert error.details["auto_start_allowed"] is True
    assert "still unreachable" in str(error.details["reason"])


@pytest.mark.usefixtures("closed_default_port", "adb_on_path")
def test_start_timeout_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    def hang(argv: list[str], **_kwargs: object) -> None:
        raise subprocess.TimeoutExpired(argv, 20, stderr=b"still starting")

    monkeypatch.setattr(subprocess, "run", hang)
    error = unavailable()
    assert error.details["port"] == DEFAULT_PORT
    assert "failed" in str(error.details["reason"])
    assert error.details["start_server_output"] == "still starting"
    assert "start_server_returncode" not in error.details


@pytest.mark.usefixtures("closed_default_port", "adb_on_path")
def test_start_timeout_without_output_has_no_output_detail(
    monkeypatch: pytest.MonkeyPatch,
) -> None:

    def hang(argv: list[str], **_kwargs: object) -> None:
        raise subprocess.TimeoutExpired(argv, 20)

    monkeypatch.setattr(subprocess, "run", hang)
    assert "start_server_output" not in unavailable().details


@pytest.mark.usefixtures("adb_on_path")
def test_start_server_environment_is_cleaned_of_server_addresses(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    coming_server: FakeAdbServer,
) -> None:
    monkeypatch.setenv("ANDROID_ADB_SERVER_ADDRESS", "")
    monkeypatch.setenv("ADB_SERVER_SOCKET", "")
    monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", "")
    monkeypatch.setenv("LOGPROBE_TEST_MARKER", "kept")
    rec = recorder(monkeypatch, bring_up=(coming_server, closed_default_port))
    listed(_adb.resolve_server_address())
    env = rec.calls[0][1]["env"]
    assert isinstance(env, dict)
    for name in (
        "ADB_SERVER_SOCKET",
        "ANDROID_ADB_SERVER_ADDRESS",
        "ANDROID_ADB_SERVER_PORT",
    ):
        assert name not in env
        assert name in os.environ
    assert env["ADB_MDNS"] == "0"
    assert env["LOGPROBE_TEST_MARKER"] == "kept"


@pytest.mark.usefixtures("closed_default_port", "adb_on_path")
def test_adb_server_address_variable_prevents_auto_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An address taken from ANDROID_ADB_SERVER_ADDRESS is never started."""
    rec = recorder(monkeypatch)
    monkeypatch.setenv("ANDROID_ADB_SERVER_ADDRESS", "127.0.0.1")
    error = unavailable()
    assert rec.calls == []
    assert error.details["port"] == DEFAULT_PORT
    assert error.details["auto_start_allowed"] is False
    assert "set explicitly" in str(error.details["reason"])


@pytest.mark.parametrize(
    ("environment", "expected"),
    [
        ({"ANDROID_ADB_SERVER_ADDRESS": "192.0.2.9"}, ("192.0.2.9", 5037)),
        (
            {
                "ANDROID_ADB_SERVER_ADDRESS": "192.0.2.9",
                "ANDROID_ADB_SERVER_PORT": "5555",
            },
            ("192.0.2.9", 5555),
        ),
        ({"ANDROID_ADB_SERVER_ADDRESS": "LocalHost"}, ("127.0.0.1", 5037)),
        ({"ANDROID_ADB_SERVER_ADDRESS": "[::1]"}, ("::1", 5037)),
        ({"ANDROID_ADB_SERVER_ADDRESS": "[fe80::1%12]"}, ("fe80::1%12", 5037)),
        (
            {
                "ADB_SERVER_SOCKET": "tcp:192.0.2.1:6000",
                "ANDROID_ADB_SERVER_ADDRESS": "192.0.2.9",
                "ANDROID_ADB_SERVER_PORT": "5555",
            },
            ("192.0.2.1", 6000),
        ),
        ({"ANDROID_ADB_SERVER_PORT": "5555"}, ("127.0.0.1", 5555)),
    ],
    ids=[
        "host",
        "host_and_port",
        "localhost",
        "bracketed_ipv6",
        "ipv6_with_zone",
        "socket_wins",
        "port_only",
    ],
)
def test_adb_server_address_variable_sets_the_host_as_adb_does(
    monkeypatch: pytest.MonkeyPatch,
    environment: dict[str, str],
    expected: tuple[str, int],
) -> None:
    for name, value in environment.items():
        monkeypatch.setenv(name, value)
    address = _adb.resolve_server_address()
    assert (address.host, address.port) == expected
    assert address.is_default is False


def test_an_explicit_argument_beats_the_adb_server_address_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ANDROID_ADB_SERVER_ADDRESS", "adb.example.invalid")
    address = _adb.resolve_server_address("tcp:192.0.2.3:7000")
    assert (address.host, address.port) == ("192.0.2.3", 7000)


@pytest.mark.parametrize(
    "value", ["adb.example.invalid", "999.1.1.1", "[127.0.0.1]", "::1", "fe80::1%12"]
)
def test_adb_server_address_variable_refuses_a_host_name(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    """No name is resolved: a host name is a usage error, before any connection."""
    monkeypatch.setenv("ANDROID_ADB_SERVER_ADDRESS", value)
    with pytest.raises(LogprobeError) as info:
        _adb.resolve_server_address()
    error = info.value
    assert error.code == "usage_error"
    assert error.details == {"variable": "ANDROID_ADB_SERVER_ADDRESS"}
    assert "ANDROID_ADB_SERVER_ADDRESS" in error.message
    assert repr(value) in error.message


def test_a_bad_port_with_the_adb_server_address_variable_is_a_usage_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ANDROID_ADB_SERVER_ADDRESS", "192.0.2.9")
    monkeypatch.setenv("ANDROID_ADB_SERVER_PORT", "70000")
    with pytest.raises(LogprobeError) as info:
        _adb.resolve_server_address()
    assert info.value.details == {"variable": "ANDROID_ADB_SERVER_PORT"}


@pytest.mark.usefixtures("adb_on_path")
def test_empty_adb_server_address_variable_still_allows_auto_start(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    coming_server: FakeAdbServer,
) -> None:
    monkeypatch.setenv("ANDROID_ADB_SERVER_ADDRESS", "")
    rec = recorder(monkeypatch, bring_up=(coming_server, closed_default_port))
    listed(_adb.resolve_server_address())
    assert len(rec.calls) == 1


# --- which adb is started --------------------------------------------------


@pytest.fixture
def adbs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Path]:
    """An adb for each way of naming one; the one in ``path`` is on PATH."""
    found = {
        name: make_adb(tmp_path / name)
        for name in ("argument", "logprobe", "adbwire", "path")
    }
    monkeypatch.setenv("PATH", str(found["path"].parent))
    return found


@pytest.mark.usefixtures("closed_default_port", "quick_look")
@pytest.mark.parametrize(
    ("logprobe_adb", "adbwire_adb", "expected"),
    [
        (None, "adbwire", "adbwire"),
        ("", "adbwire", "adbwire"),
        ("logprobe", "adbwire", "logprobe"),
        ("logprobe", "missing", "logprobe"),
        (None, None, "path"),
    ],
    ids=["adbwire", "logprobe-empty", "logprobe-wins", "adbwire-unread", "path"],
)
def test_the_variables_that_name_adb(
    monkeypatch: pytest.MonkeyPatch,
    adbs: dict[str, Path],
    tmp_path: Path,
    logprobe_adb: str | None,
    adbwire_adb: str | None,
    expected: str,
) -> None:
    """LOGPROBE_ADB, then ADBWIRE_ADB, then PATH."""
    for name, value in (
        ("LOGPROBE_ADB", logprobe_adb),
        ("ADBWIRE_ADB", adbwire_adb),
    ):
        if value is not None:
            path = adbs.get(value, tmp_path / value)
            monkeypatch.setenv(name, str(path) if value else "")
    rec = recorder(monkeypatch)
    unavailable()
    assert len(rec.calls) == 1
    assert_same_path(rec.calls[0][0][0], adbs[expected])


@pytest.mark.usefixtures("closed_default_port")
@pytest.mark.parametrize("source", ["argument", "LOGPROBE_ADB", "ADBWIRE_ADB"])
def test_a_wrongly_named_adb_starts_nothing_and_has_no_fallback(
    monkeypatch: pytest.MonkeyPatch,
    adbs: dict[str, Path],
    tmp_path: Path,
    source: str,
) -> None:
    missing = str(tmp_path / "missing" / ADB_NAME)
    argument = None
    if source == "argument":
        argument = missing
        monkeypatch.setenv("LOGPROBE_ADB", str(adbs["logprobe"]))
        monkeypatch.setenv("ADBWIRE_ADB", str(adbs["adbwire"]))
    else:
        monkeypatch.setenv(source, missing)
        if source == "LOGPROBE_ADB":
            monkeypatch.setenv("ADBWIRE_ADB", str(adbs["adbwire"]))
    rec = recorder(monkeypatch)
    with pytest.raises(LogprobeError) as info:
        listed(_adb.resolve_server_address(), adb=argument)
    assert rec.calls == []
    assert info.value.code == "adb_server_unavailable"
    assert "not found" in str(info.value.details["reason"])


@pytest.mark.usefixtures("closed_default_port", "quick_look")
def test_only_full_paths_are_searched_for_adb(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """An adb in or below the current directory is never run by accident."""
    make_adb(tmp_path)
    make_adb(tmp_path / "bin")
    make_adb(tmp_path / "sdk" / "platform-tools")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("PATH", os.pathsep.join(["", ".", "bin"]))
    monkeypatch.setenv("ANDROID_HOME", "sdk")
    rec = recorder(monkeypatch)
    assert "not found" in str(unavailable().details["reason"])
    assert rec.calls == []
    full = make_adb(tmp_path / "full" / "platform-tools")
    monkeypatch.setenv("ANDROID_SDK_ROOT", str(full.parent.parent))
    unavailable()
    assert_same_path(rec.calls[0][0][0], full)


@pytest.mark.skipif(sys.platform != "win32", reason="the rule is for Windows")
@pytest.mark.usefixtures("closed_default_port")
@pytest.mark.parametrize("name", ["adb.bat", "adb.cmd"])
def test_a_batch_file_is_not_run_as_adb(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, name: str
) -> None:
    batch = tmp_path / name
    batch.write_bytes(b"")
    rec = recorder(monkeypatch)
    monkeypatch.setenv("PATH", str(tmp_path))
    assert "not found" in str(unavailable().details["reason"])
    (tmp_path / f"{name}.exe").write_bytes(b"")  # another file, not the one named
    monkeypatch.setenv("LOGPROBE_ADB", str(batch))
    assert "not found" in str(unavailable().details["reason"])
    assert rec.calls == []


@pytest.mark.usefixtures("adb_on_path")
def test_a_server_that_comes_up_late_is_found(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    coming_server: FakeAdbServer,
) -> None:
    """adb has ended, and the server answers a moment later."""

    def come_up() -> None:
        coming_server.start()
        closed_default_port.up(coming_server)

    late = threading.Timer(0.3, come_up)
    starts: list[object] = []

    def run(argv: list[str], **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
        # Counted from the start, however long the connections before it took.
        starts.append(argv)
        late.start()
        return subprocess.CompletedProcess(argv, 0, b"", b"")

    monkeypatch.setattr(subprocess, "run", run)
    try:
        assert listed(_adb.resolve_server_address()) == ["a"]
    finally:
        if starts:
            late.cancel()
            late.join()
    assert len(starts) == 1


@pytest.mark.usefixtures("adb_on_path")
def test_a_variable_set_during_the_start_prevents_it(
    monkeypatch: pytest.MonkeyPatch, closed_default_port: DefaultRoute
) -> None:
    """The address was the default one at first; the error does not say both."""
    closed_default_port.down()
    rec = recorder(monkeypatch)
    real = adb_server_module.find_adb

    def find_adb(*args: object, **kwargs: object) -> object:
        monkeypatch.setenv("ANDROID_ADB_SERVER_ADDRESS", "192.0.2.9")
        return real(*args, **kwargs)  # ty: ignore[invalid-argument-type]

    monkeypatch.setattr(adb_server_module, "find_adb", find_adb)
    details = unavailable().details
    assert rec.calls == []
    assert details["auto_start_allowed"] is False
    assert "set explicitly" in str(details["reason"])


@pytest.mark.usefixtures("adb_on_path")
def test_a_bad_answer_after_the_start_is_left_to_the_device_list(
    monkeypatch: pytest.MonkeyPatch,
    closed_default_port: DefaultRoute,
    coming_server: FakeAdbServer,
) -> None:
    """The version is asked for only to see that the server is there."""
    coming_server.fail["host:version"] = "not today"
    rec = recorder(monkeypatch, bring_up=(coming_server, closed_default_port))
    assert listed(_adb.resolve_server_address()) == ["a"]
    assert len(rec.calls) == 1
    assert coming_server.requests == ["host:version", "host:devices-l"]


@pytest.mark.usefixtures("adb_on_path", "closed_default_port")
def test_a_server_that_is_gone_again_after_the_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """adbwire saw it, and the connection for the device list is refused."""
    monkeypatch.setattr(adb_server_module, "_start", lambda *_args: None)
    details = unavailable().details
    assert details["reason"] == "the adb server stopped accepting connections"
    assert details["auto_start_allowed"] is True
    assert details["error"]
    assert "start_server_returncode" not in details


# --- Windows paths ---------------------------------------------------------

windows_only = pytest.mark.skipif(
    sys.platform != "win32", reason="the rule is for Windows paths"
)


@pytest.mark.parametrize("platform", ["win32", "linux"])
def test_the_ending_is_added_to_a_path_on_windows_only(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, platform: str
) -> None:
    for name in ("adb.exe", "adb.exe.exe", "adb.cmd.exe", "adb.35.exe"):
        (tmp_path / name).write_bytes(b"")
    monkeypatch.setattr(sys, "platform", platform)
    path = str(tmp_path / "adb")
    complete = path + ".exe"
    assert adb_server_module._with_exe(path) == (
        complete if platform == "win32" else path
    )
    # An ending is there, no such file, and a name that is looked for on PATH.
    monkeypatch.chdir(tmp_path)
    for name in (
        *(path + ending for ending in (".exe", ".EXE", ".cmd", ".35")),
        str(tmp_path / "other"),
        "adb",
        "",
    ):
        assert adb_server_module._with_exe(name) == name


@windows_only
@pytest.mark.usefixtures("closed_default_port", "quick_look")
@pytest.mark.parametrize("source", ["argument", "LOGPROBE_ADB"])
def test_the_ending_may_be_left_out_of_a_path(
    monkeypatch: pytest.MonkeyPatch, adbs: dict[str, Path], source: str
) -> None:
    """``adb=r"C:\\sdk\\platform-tools\\adb"`` runs the adb.exe there."""
    adb = adbs["logprobe"]
    without = str(adb.with_suffix(""))
    argument = without if source == "argument" else None
    monkeypatch.setenv(
        "LOGPROBE_ADB", without if argument is None else str(adbs["path"])
    )
    rec = recorder(monkeypatch)
    with pytest.raises(LogprobeError):
        listed(_adb.resolve_server_address(), adb=argument)
    assert len(rec.calls) == 1
    assert_same_path(rec.calls[0][0][0], adb)


@windows_only
def test_only_full_windows_paths_are_searched_for_adb(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Not those that Windows completes with the current directory or drive."""
    make_adb(tmp_path)
    make_adb(tmp_path / "bin")
    in_sdk = make_adb(tmp_path / "sdk" / "platform-tools")
    monkeypatch.chdir(tmp_path)
    entries = [".\\", ".\\bin"]
    roots = ["sdk", ".\\sdk"]
    # The next forms need a drive letter, not a share.
    if len(tmp_path.drive) == 2 and tmp_path.drive.endswith(":"):
        rooted = str(tmp_path)[len(tmp_path.drive) :]
        entries += [rooted + "\\bin", tmp_path.drive + "bin"]
        roots += [rooted + "\\sdk", tmp_path.drive + "sdk"]
    for entry in entries:
        for text in (entry, f'"{entry}"'):
            monkeypatch.setenv("PATH", text)
            assert adb_server_module._find_adb(None) is None, text
    monkeypatch.setenv("PATH", str(tmp_path / "nowhere"))
    for variable in ("ANDROID_HOME", "ANDROID_SDK_ROOT"):
        for root in roots:
            monkeypatch.setenv(variable, root)
            assert adb_server_module._find_adb(None) is None, root
        monkeypatch.setenv(variable, str(tmp_path / "sdk"))
        assert_same_path(str(adb_server_module._find_adb(None)), in_sdk)
        monkeypatch.delenv(variable)


@windows_only
def test_a_quoted_path_entry_is_searched_on_windows(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    adb = make_adb(tmp_path / "with space")
    monkeypatch.setenv("PATH", f'"{adb.parent}"')
    assert_same_path(str(adb_server_module._find_adb(None)), adb)


@pytest.mark.skipif(sys.platform == "win32", reason="Windows removes the quotes")
def test_quotes_in_a_path_entry_belong_to_the_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The adb that runs is the one that the shell would run."""
    quoted = make_adb(tmp_path / "quoted")
    plain = make_adb(tmp_path / "plain")
    entries = (f'"{quoted.parent}"', str(plain.parent))
    monkeypatch.setenv("PATH", os.pathsep.join(entries))
    assert_same_path(str(adb_server_module._find_adb(None)), plain)


@pytest.mark.parametrize("end", ["/", "/."])
def test_a_path_to_a_directory_names_no_adb(tmp_path: Path, end: str) -> None:
    assert adb_server_module._find_adb(str(make_adb(tmp_path)) + end) is None
