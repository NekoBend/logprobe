"""Fake adb servers for the tests of how many connections a device list takes."""

from __future__ import annotations

import contextlib
import socket

from tests.fake_adb_server import FakeAdbServer


def count_connections(server: FakeAdbServer) -> list[socket.socket]:
    """Return a list that gets every connection ``server`` accepts from now on.

    A connection then counts as closed (`FakeAdbServer.wait_idle`) only when
    the client has closed its end, not when the server is done with it.
    """
    accepted: list[socket.socket] = []
    opened = server._connection_opened
    end = server._server.shutdown_request

    def record(request: socket.socket) -> None:
        opened(request)
        accepted.append(request)

    def after_the_client(request: socket.socket) -> None:
        try:
            with contextlib.suppress(OSError):  # the client may be gone already
                request.shutdown(socket.SHUT_WR)
            # A client that keeps its end open holds this up for longer than
            # any test waits, but not for ever.
            request.settimeout(20)
            with contextlib.suppress(OSError):
                while request.recv(1024):
                    pass
        finally:
            end(request)

    server._connection_opened = record
    server._server.shutdown_request = after_the_client
    return accepted


def _refusing() -> FakeAdbServer:
    """Answer the device list request with FAIL."""
    server = FakeAdbServer()
    server.fail["host:devices-l"] = "not today"
    return server.start()


class _Garbage(FakeAdbServer):
    def _record(self, request: str) -> None:
        super()._record(request)
        for sock in list(self._open):
            sock.sendall(b"nonsense")


def _garbage() -> FakeAdbServer:
    """Send bytes that are not a status before the real answer."""
    return _Garbage().start()


class _Closing(FakeAdbServer):
    def _connection_opened(self, request: socket.socket) -> None:
        super()._connection_opened(request)
        request.shutdown(socket.SHUT_WR)


def _closing() -> FakeAdbServer:
    """End every answer before it begins: the client reads the end at once."""
    server = _Closing()
    server.silent = True  # read the request, send nothing
    return server.start()


BROKEN_SERVERS = [_refusing, _garbage, _closing]
