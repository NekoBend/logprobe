"""The default adb server address, made safe for tests.

No real adb server is touched: a connection to 127.0.0.1:5037 is turned to a
port that the test holds, as it is made through Python's sockets. So the code
under test still sees 5037 wherever it shows.

conftest.py makes the fixtures known; a test module asks for ``network_guard``
for the tests that use the default address.
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from typing import TYPE_CHECKING

import pytest

from tests.fake_adb_server import FakeAdbServer

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

# Where the adb server is when nothing says otherwise.
DEFAULT_PORT = 5037


def _is_numeric(host: str) -> bool:
    try:
        ipaddress.ip_address(host.partition("%")[0])
    except ValueError:
        return False
    return True


def _is_loopback(host: str) -> bool:
    return (
        _is_numeric(host) and ipaddress.ip_address(host.partition("%")[0]).is_loopback
    )


@pytest.fixture
def stand_in() -> Iterator[socket.socket]:
    """Holds the port that connections to the default address are turned to.

    Bound but not listening: nobody else gets it, and connections are refused.
    """
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        yield sock


@pytest.fixture
def closed_port() -> Iterator[int]:
    """A port that refuses connections: bound, so nobody else gets it, not listening."""
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        yield sock.getsockname()[1]


class DefaultRoute:
    """Where a connection to 127.0.0.1:5037 goes instead.

    At first to the stand-in port, which refuses; ``up`` turns it to a fake
    server, for the tests that bring the default server up on a port of its own.
    """

    def __init__(self, stand_in: tuple[str, int]) -> None:
        self._stand_in = stand_in
        self.target = stand_in

    def up(self, server: FakeAdbServer) -> None:
        assert server.port != DEFAULT_PORT, "a fake server must not be on 5037"
        self.target = ("127.0.0.1", server.port)

    def down(self) -> None:
        self.target = self._stand_in


@pytest.fixture
def default_route(stand_in: socket.socket) -> DefaultRoute:
    return DefaultRoute(stand_in.getsockname())


@pytest.fixture
def network_guard(
    default_route: DefaultRoute, monkeypatch: pytest.MonkeyPatch
) -> Iterator[list[tuple[object, ...]]]:
    """Keep every connection on this machine and away from a real adb server.

    127.0.0.1:5037 is turned to where ``default_route`` says. Port 5037 anywhere else,
    anything outside loopback and any name lookup fail the test. Yields the
    addresses that were asked for, as they were asked for.
    """
    asked: list[tuple[object, ...]] = []
    refused: list[str] = []

    def check(allowed: bool, what: str) -> None:  # noqa: FBT001
        if not allowed:
            refused.append(what)
            pytest.fail(what)

    def route(address: object) -> object:
        """The address to hand to the real function."""
        if not isinstance(address, tuple):
            return address  # not a network address
        asked.append(address)
        if address[:2] == ("127.0.0.1", DEFAULT_PORT):
            return default_route.target
        allowed = address[1] != DEFAULT_PORT and _is_loopback(address[0])
        check(allowed, f"connection to {address!r}")
        return address

    def guard(owner: type, name: str) -> None:
        real = getattr(owner, name)

        def guarded(sock: socket.socket, address: object) -> object:
            return real(sock, route(address))

        monkeypatch.setattr(owner, name, guarded)

    guard(socket.socket, "connect")
    guard(socket.socket, "connect_ex")

    # asyncio on Windows connects without calling socket.connect.
    events = getattr(asyncio, "windows_events", None)
    if events is not None:
        real_proactor = events.IocpProactor.connect

        def proactor_connect(self: object, conn: object, address: object) -> object:
            return real_proactor(self, conn, route(address))

        monkeypatch.setattr(events.IocpProactor, "connect", proactor_connect)

    guard_lookups(monkeypatch, check)
    yield asked
    # Also when the code under test caught the failure.
    assert refused == []


def guard_lookups(
    monkeypatch: pytest.MonkeyPatch, check: Callable[[bool, str], None]
) -> None:
    """Fail the test on any lookup that could ask a name server."""
    real_getaddrinfo = socket.getaddrinfo
    real_getnameinfo = socket.getnameinfo

    def getaddrinfo(
        host: str | bytes | None,
        port: object,
        family: int = 0,
        type: int = 0,  # noqa: A002  (the real function's name for it)
        proto: int = 0,
        flags: int = 0,
    ) -> object:
        text = host.decode() if isinstance(host, bytes) else host
        check(
            text is None or bool(flags & socket.AI_NUMERICHOST) or _is_numeric(text),
            f"name lookup of {host!r}",
        )
        return real_getaddrinfo(host, port, family, type, proto, flags)  # ty: ignore[invalid-argument-type]

    def by_name(real: Callable[[str], object]) -> Callable[[str], object]:
        def guarded(host: str) -> object:
            check(_is_numeric(host), f"name lookup of {host!r}")
            return real(host)

        return guarded

    def gethostbyaddr(host: str) -> object:
        check(False, f"reverse lookup of {host!r}")  # noqa: FBT003

    def getnameinfo(address: tuple[str, int], flags: int) -> object:
        check(bool(flags & socket.NI_NUMERICHOST), f"reverse lookup of {address!r}")
        return real_getnameinfo(address, flags)

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)
    for name in ("gethostbyname", "gethostbyname_ex"):
        monkeypatch.setattr(socket, name, by_name(getattr(socket, name)))
    monkeypatch.setattr(socket, "gethostbyaddr", gethostbyaddr)
    monkeypatch.setattr(socket, "getnameinfo", getnameinfo)


class _OnStandIn(FakeAdbServer):
    """The fake server on the held socket itself, so the port is never free."""

    def __init__(self, held: socket.socket) -> None:
        super().__init__(held.getsockname()[1])
        self._server.socket.close()  # its own, not bound
        self._server.socket = held

    def start(self) -> FakeAdbServer:
        self._server.server_activate()  # listen(); it is bound already
        self._thread.start()
        return self


@pytest.fixture
def at_default(stand_in: socket.socket) -> Iterator[FakeAdbServer]:
    """A fake server that answers on the default address; not started yet."""
    server = _OnStandIn(stand_in)
    server.add_device("a")
    try:
        yield server
    finally:
        server.stop()
