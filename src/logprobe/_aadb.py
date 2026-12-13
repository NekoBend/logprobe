"""The adb smart-socket client on asyncio.

This is the counterpart of the blocking client in :mod:`logprobe._adb` for
code that runs on an event loop. It shares the blocking client's protocol
functions (request texts, status and length parsing, the FAIL message to
error mapping, the shell protocol decoder), so the two cannot disagree about
what goes on the wire; only the reading and writing differ.

Everything here uses asyncio streams only. No thread, no executor and no
process is ever started, and no adb server is started, with one exception:
`aensure_server`, the counterpart of the blocking `ensure_server`, may look
for the adb executable on a worker thread and run ``adb start-server`` as an
asyncio subprocess under the same rules. Only `Device.aopen` calls it; the
dumps and the streams never do. The connections do not depend on a
particular event loop, so they work on Windows' default proactor loop as well
as on the selector loop (starting a process needs the proactor loop there).

Time limits are ``asyncio.timeout`` blocks. Cancelling a task closes the
connection the call has open and lets ``CancelledError`` pass unchanged. A
cancelled :meth:`AsyncShellStream.read` is the exception: it leaves the stream
open for the next read, and the stream's owner closes it with ``close()`` or
``async with``.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import subprocess
import sys
from collections import deque
from time import perf_counter
from typing import TYPE_CHECKING, Any

from logprobe._adb import (
    CLOSE_STDIN,
    DEFAULT_TIMEOUT,
    DEVICES_REQUEST,
    OUTPUT_BYTES_KEPT,
    RECV_SIZE,
    START_SERVER_TIMEOUT,
    Cancelled,
    CommandTimeoutError,
    DeviceInfo,
    ServerAddress,
    ShellEvent,
    ShellResult,
    ShellV2Decoder,
    check_output,
    check_shell_v2,
    check_start_allowed,
    check_token,
    collect_events,
    collect_parts,
    connect_failed,
    connection_failed,
    decode_devices,
    decode_length,
    device_command,
    encode_request,
    failure,
    features_request,
    numeric_addrinfo,
    parse_features,
    server_closed,
    server_timeout,
    shell_request,
    start_server_command,
    start_server_failed,
    status_is_okay,
    still_unreachable,
    transport_request,
)
from logprobe._adb import _start_server_environment as start_server_environment

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from types import TracebackType

    from logprobe._errors import LogprobeError


class _Reader(asyncio.StreamReader):
    """A stream reader that remembers why its connection was lost."""

    lost: Exception | None = None


class _Protocol(asyncio.StreamReaderProtocol):
    """Report a lost connection to the reader as end of stream.

    ``StreamReader.read`` raises a stored connection error before it returns
    the data already received, so a reset would swallow output that arrived
    before it. Handing the reader a plain end of stream keeps that data
    readable; the error is kept in ``reader.lost`` for the callers that need
    to tell a reset from an orderly close.
    """

    def __init__(self, reader: _Reader, loop: asyncio.AbstractEventLoop) -> None:
        super().__init__(reader, loop=loop)
        self._lost_reader = reader

    def connection_lost(self, exc: Exception | None) -> None:
        self._lost_reader.lost = exc
        super().connection_lost(None)


type _Connection = tuple[_Reader, asyncio.StreamWriter]


def _timed_out() -> TimeoutError:
    return TimeoutError("timed out")


async def _within[T](
    step: Awaitable[T], limit: float | None, on_timeout: Callable[[], Exception]
) -> T:
    """Await ``step`` for at most ``limit`` seconds (None: no limit).

    Raises ``on_timeout()`` when this limit ran out. A ``TimeoutError`` that
    comes from elsewhere (an enclosing limit, the operating system) is not
    this one and passes on unchanged.
    """
    scope = asyncio.timeout(limit)
    try:
        async with scope:
            return await step
    except TimeoutError:
        if scope.expired():
            raise on_timeout() from None
        raise


def _drop(writer: asyncio.StreamWriter) -> None:
    """Close the connection at once, without waiting for unsent data."""
    writer.transport.abort()


async def _attempt(
    loop: asyncio.AbstractEventLoop,
    info: tuple[socket.AddressFamily, socket.SocketKind, int, str, tuple[object, ...]],
) -> _Connection:
    family, kind, proto, _name, sockaddr = info
    sock = socket.socket(family, kind, proto)
    try:
        sock.settimeout(0)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        await loop.sock_connect(sock, sockaddr)
        reader = _Reader(loop=loop)
        transport, protocol = await loop.create_connection(
            lambda: _Protocol(reader, loop), sock=sock
        )
        return reader, asyncio.StreamWriter(transport, protocol, reader, loop)
    except BaseException:
        sock.close()
        raise


async def _connect(address: ServerAddress, limit: float | None) -> _Connection:
    """Connect to the adb server; every attempt is limited to ``limit`` seconds.

    Raises:
        LogprobeError: ``adb_server_unavailable`` if no attempt succeeded.
    """
    loop = asyncio.get_running_loop()
    last_error: OSError | None = None
    try:
        infos = numeric_addrinfo(address)
    except OSError as error:
        raise connect_failed(address, error) from error
    for info in infos:
        try:
            return await _within(_attempt(loop, info), limit, _timed_out)
        except OSError as error:
            last_error = error
    raise connect_failed(
        address, last_error or OSError("getaddrinfo returned no address")
    ) from last_error


type _ErrorMap = Callable[[BaseException], LogprobeError]


def _host_timeout(_error: BaseException) -> LogprobeError:
    """A timed-out step of a host query, as the blocking `host_query` reports it."""
    return server_timeout()


def _failed(error: OSError, timed_out: _ErrorMap) -> LogprobeError:
    """The error for a send or receive that failed with ``error``.

    A ``TimeoutError`` goes to ``timed_out``; every other error is
    `connection_failed`.
    """
    if isinstance(error, TimeoutError):
        return timed_out(error)
    return connection_failed(error)


async def _send(
    writer: asyncio.StreamWriter,
    data: bytes,
    limit: float | None,
    timed_out: _ErrorMap | None = None,
    reader: _Reader | None = None,
) -> None:
    """Send ``data``; a failure is `connection_failed`.

    With ``timed_out``, a ``TimeoutError`` goes there instead, and the error
    that ended the connection (``reader.lost``) is preferred to the one
    ``drain`` reports: when the transport's write fails, the connection is
    closed with the real error, and ``drain`` only says "Connection lost".
    """
    try:
        writer.write(data)
        await _within(writer.drain(), limit, _timed_out)
    except OSError as error:
        if timed_out is None:
            raise connection_failed(error) from error
        cause = error
        if reader is not None and isinstance(reader.lost, OSError):
            cause = reader.lost
        raise _failed(cause, timed_out) from cause


async def _receive(
    reader: _Reader,
    size: int,
    limit: float | None,
    timed_out: _ErrorMap | None = None,
) -> bytes:
    """Read exactly ``size`` bytes; ``limit`` applies to each receive.

    Like the blocking client, this is an idle limit: a reply that trickles in
    keeps going as long as no single wait outlasts ``limit``. (`ahost_query`
    puts one limit around the whole exchange as well.) With ``timed_out``, a
    connection lost with a ``TimeoutError`` from the system goes there.
    """
    buffer = bytearray()
    while len(buffer) < size:
        chunk = await _within(reader.read(size - len(buffer)), limit, server_timeout)
        if not chunk:
            lost = reader.lost
            if lost is not None:
                if timed_out is not None and isinstance(lost, OSError):
                    raise _failed(lost, timed_out) from lost
                raise connection_failed(lost) from lost
            raise server_closed()
        buffer.extend(chunk)
    return bytes(buffer)


async def _request(
    connection: _Connection,
    payload: str,
    serial: str | None,
    limit: float | None,
    timed_out: _ErrorMap | None = None,
) -> None:
    """Send a request and consume the OKAY/FAIL status.

    ``timed_out``: see `_send` and `_receive`.
    """
    reader, writer = connection
    await _send(writer, encode_request(payload), limit, timed_out, reader)
    if status_is_okay(await _receive(reader, 4, limit, timed_out)):
        return
    size = decode_length(await _receive(reader, 4, limit, timed_out))
    message = await _receive(reader, size, limit, timed_out)
    raise failure(message.decode(errors="replace"), serial)


async def ahost_query(
    address: ServerAddress,
    payload: str,
    *,
    serial: str | None = None,
    timeout: float = DEFAULT_TIMEOUT,
    blocking_errors: bool = False,
) -> bytes:
    """Send one ``host:`` request and return its length-prefixed reply.

    ``timeout`` limits the connection attempt, and then once more the whole
    exchange after it; each step here is also limited by it on its own.
    (`host_query` gives every step the time left of the one exchange limit.)

    With ``blocking_errors``, a failed step is reported as `host_query`
    reports it: a ``TimeoutError`` from the system, also one that ended the
    connection during a send, is ``timed out waiting for the adb server``,
    and a failed send names the error that ended the connection. Only the
    device list of `Device.aopen` uses this; the dumps and the streams keep
    their errors.

    Raises:
        LogprobeError: ``adb_error`` when the exchange does not finish within
            ``timeout`` seconds after connecting.
    """
    connection = await _connect(address, timeout)
    reader = connection[0]
    timed_out = _host_timeout if blocking_errors else None
    scope = asyncio.timeout(timeout)
    try:
        async with scope:
            await _request(connection, payload, serial, timeout, timed_out)
            size = decode_length(await _receive(reader, 4, timeout, timed_out))
            return await _receive(reader, size, timeout, timed_out)
    except TimeoutError as error:
        # A limit of an enclosing scope arrives here as CancelledError, so
        # with blocking_errors every TimeoutError is this exchange's.
        if not (blocking_errors or scope.expired()):
            raise
        raise server_timeout() from error
    finally:
        _drop(connection[1])


async def alist_devices(
    address: ServerAddress, timeout: float = DEFAULT_TIMEOUT
) -> list[DeviceInfo]:
    """Return every device the server knows, in any state (``host:devices-l``).

    Errors are those of the blocking `list_devices` (see ``blocking_errors``
    of `ahost_query`).
    """
    reply = await ahost_query(
        address, DEVICES_REQUEST, timeout=timeout, blocking_errors=True
    )
    return decode_devices(reply)


async def _acan_connect(address: ServerAddress, limit: float) -> OSError | None:
    """Try a plain TCP connection; return the error, or None on success.

    The counterpart of the blocking `_can_connect`: the same attempts, each
    limited to ``limit`` seconds, and the connection closed at once.
    """
    loop = asyncio.get_running_loop()
    try:
        infos = numeric_addrinfo(address)
    except OSError as error:
        return error
    last_error: OSError | None = None
    for info in infos:
        try:
            _reader, writer = await _within(_attempt(loop, info), limit, _timed_out)
        except OSError as error:
            last_error = error
        else:
            _drop(writer)
            return None
    return last_error or OSError("getaddrinfo returned no address")


_NO_PROCESSES = (
    "this event loop cannot start processes; on Windows, asyncio's proactor "
    "event loop (the default) can, the selector event loop cannot"
)


class _StartProtocol(asyncio.SubprocessProtocol):
    """Collects the output of ``adb start-server`` and notes how it ends.

    Of each pipe it keeps only the leading ``OUTPUT_BYTES_KEPT`` bytes, which
    decide everything that is reported, and drops the rest as it arrives.
    ``finished`` is set as soon as a pipe fails, or else once both pipes have
    closed and the process has ended.
    """

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.stdout = bytearray()
        self.stderr = bytearray()
        # The first error a pipe ended with, if any.
        self.pipe_error: Exception | None = None
        self.returncode: int | None = None
        self.exited: asyncio.Future[None] = loop.create_future()
        self.finished: asyncio.Future[None] = loop.create_future()
        self._open = {1, 2}
        self._transport: asyncio.BaseTransport | None = None

    @property
    def pipes_closed(self) -> bool:
        return not self._open

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        self._transport = transport

    def pipe_data_received(self, fd: int, data: bytes | bytearray) -> None:
        kept = self.stdout if fd == 1 else self.stderr
        room = OUTPUT_BYTES_KEPT - len(kept)
        if room > 0:
            kept.extend(data[:room])

    def pipe_connection_lost(self, fd: int, exc: Exception | None) -> None:
        if exc is not None and self.pipe_error is None:
            self.pipe_error = exc
        self._open.discard(fd)
        self._check()

    def process_exited(self) -> None:
        transport = self._transport
        if isinstance(transport, asyncio.SubprocessTransport):
            self.returncode = transport.get_returncode()
        if not self.exited.done():
            self.exited.set_result(None)
        self._check()

    def _check(self) -> None:
        if self.finished.done():
            return
        if self.pipe_error is not None or (self.pipes_closed and self.exited.done()):
            self.finished.set_result(None)

    def timed_out(self, command: list[str]) -> subprocess.TimeoutExpired:
        """The error ``subprocess.run`` raises when the start runs out of time.

        It carries the output received by then, except where CPython's
        ``subprocess.run`` on POSIX has none: when both pipes had closed and
        only the process was still running.
        """
        if self.pipes_closed and sys.platform != "win32":
            return subprocess.TimeoutExpired(command, START_SERVER_TIMEOUT)
        return subprocess.TimeoutExpired(
            command,
            START_SERVER_TIMEOUT,
            output=bytes(self.stdout),
            stderr=bytes(self.stderr),
        )


async def _settle(future: asyncio.Future[Any]) -> bool:
    """Wait until ``future`` is done, through any cancellation of this task.

    ``future`` itself is never cancelled here, and its result or error is
    left to the caller. Return whether this task was cancelled meanwhile; the
    caller raises ``CancelledError`` once its cleanup is complete.
    """
    interrupted = False
    while not future.done():
        try:
            await asyncio.wait((future,))
        except asyncio.CancelledError:
            interrupted = True
    return interrupted


async def _in_time(future: asyncio.Future[Any], deadline: float) -> bool:
    """Wait for ``future`` until ``deadline`` (loop time); True if it is done.

    Cancelling this task does not cancel ``future``.
    """
    loop = asyncio.get_running_loop()
    if not future.done():
        await asyncio.wait((future,), timeout=max(0.0, deadline - loop.time()))
    return future.done()


async def _end_start(
    creating: asyncio.Future[tuple[asyncio.SubprocessTransport, _StartProtocol]],
    protocol: _StartProtocol,
) -> bool:
    """Leave no ``adb start-server`` process or pipe behind.

    A creation that has not finished is cancelled (asyncio then ends the
    process it may have made) and waited for. If it made a process that has
    not finished on its own: both pipes are closed first (a process the
    command started may hold them open, or a full pipe may hold the command
    up), then the command is killed if it still runs, and waited for. The
    transport is closed in every case. Every wait goes on through
    cancellations of this task; return whether there was one.
    """
    if not creating.done():
        creating.cancel()
    interrupted = await _settle(creating)
    if creating.cancelled() or creating.exception() is not None:
        return interrupted  # no process to end; the caller reports the error
    transport = creating.result()[0]
    try:
        if not protocol.finished.done() or not protocol.exited.done():
            for fd in (1, 2):
                pipe = transport.get_pipe_transport(fd)
                if pipe is not None:
                    pipe.close()
            if transport.get_returncode() is None:
                with contextlib.suppress(ProcessLookupError):  # it just ended
                    transport.kill()
            interrupted = await _settle(protocol.exited) or interrupted
    finally:
        transport.close()
    return interrupted


async def _astart_server(
    address: ServerAddress, command: list[str]
) -> tuple[int | None, bytes, bytes]:
    """Run ``adb start-server`` as the blocking `ensure_server` does.

    The same command line, environment and time limit, which here counts
    from before the process is created: a creation that is not done by then,
    or is done only after it, is a timeout too. Return the exit status,
    stdout and stderr. A timeout reports the stderr received by then, as
    ``subprocess.run`` does (see `_StartProtocol.timed_out`); a failed pipe
    is reported at once.

    However the call ends (a timeout, an error, a cancelled task), the
    cleanup runs in this task before it returns: an unfinished creation is
    cancelled, the pipes are closed, and the ``adb start-server`` process is
    killed if it still runs and waited for. A cancellation that arrives
    meanwhile, also from ``asyncio.run`` shutting down, is held until the
    cleanup is complete and then raised. A server the command started
    already keeps running.

    Raises:
        LogprobeError: ``adb_server_unavailable`` if the command could not run
            (also on an event loop that cannot start processes), a pipe
            failed, or it did not finish within ``START_SERVER_TIMEOUT``
            seconds.
    """
    loop = asyncio.get_running_loop()
    protocol = _StartProtocol(loop)
    deadline = loop.time() + START_SERVER_TIMEOUT
    # A task of its own, so that a cancelled caller still learns whether a
    # process was made, and ends it (see _end_start).
    creating = asyncio.ensure_future(
        loop.subprocess_exec(
            lambda: protocol,
            *command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=start_server_environment(),
        )
    )
    try:
        # Done in time, also when the creation ran before this point (an
        # eager task factory) or finished only after the deadline.
        in_time = await _in_time(creating, deadline) and loop.time() < deadline
        if in_time:
            error = creating.exception()
            if isinstance(error, NotImplementedError):
                failed = NotImplementedError(_NO_PROCESSES)
                raise start_server_failed(address, failed) from error
            if isinstance(error, (OSError, subprocess.SubprocessError)):
                raise start_server_failed(address, error) from error
            creating.result()  # any other error, as subprocess.run raises it
            in_time = await _in_time(protocol.finished, deadline)
        if not in_time:
            expired = protocol.timed_out(command)
            raise start_server_failed(address, expired) from expired
        if protocol.pipe_error is not None:
            failed_pipe = protocol.pipe_error
            raise start_server_failed(address, failed_pipe) from failed_pipe
    finally:
        if await _end_start(creating, protocol):
            raise asyncio.CancelledError  # held during the cleanup
    return protocol.returncode, bytes(protocol.stdout), bytes(protocol.stderr)


async def aensure_server(
    address: ServerAddress,
    *,
    adb: str | None,
    start_server: bool,
    timeout: float = DEFAULT_TIMEOUT,
) -> None:
    """Make sure the adb server accepts connections, starting it if allowed.

    The counterpart of the blocking `ensure_server`, with the same conditions,
    command line, environment, time limits and errors: ``adb start-server``
    runs at most once, and the server is tried once more after it returned.
    The connection attempts use asyncio; the adb executable is looked for on
    a worker thread (``asyncio.to_thread``: ``PATH`` may name slow network
    folders), and the command is an asyncio subprocess (see `_astart_server`),
    so the event loop keeps running.

    Raises:
        LogprobeError: ``adb_server_unavailable``, as `ensure_server`.
    """
    error = await _acan_connect(address, timeout)
    if error is None:
        return
    # The checks that need no file system first, so a refused start never
    # takes a thread.
    check_start_allowed(address, start_server=start_server, error=error)
    command = await asyncio.to_thread(
        start_server_command, address, adb=adb, start_server=start_server, error=error
    )
    returncode, stdout, stderr = await _astart_server(address, command)
    error = await _acan_connect(address, timeout)
    if error is not None:
        raise still_unreachable(
            address, error, returncode=returncode, stdout=stdout, stderr=stderr
        )


async def adevice_features(
    address: ServerAddress, serial: str, timeout: float = DEFAULT_TIMEOUT
) -> frozenset[str]:
    """Return the device's feature names (``host-serial:<serial>:features``)."""
    check_token(serial, "serial")
    reply = await ahost_query(
        address, features_request(serial), serial=serial, timeout=timeout
    )
    return parse_features(reply)


async def arequire_shell_v2(
    address: ServerAddress, serial: str, timeout: float = DEFAULT_TIMEOUT
) -> None:
    """Check that the device supports the shell protocol v2.

    Raises:
        LogprobeError: ``adb_error`` if the device does not list the
            ``shell_v2`` feature; ``details["missing_feature"]`` names it.
    """
    check_shell_v2(await adevice_features(address, serial, timeout), serial)


class AsyncShellStream:
    """Decoder for a shell protocol v2 connection to a device command.

    Await :meth:`read` repeatedly until it returns None. ``exit_status`` holds
    the command's exit status once :meth:`read` has returned None; it is None
    before that, and stays None when the connection closed without an exit
    packet.

    :meth:`read` may be cancelled (by ``asyncio.timeout`` or by its task)
    without harm: it only waits for bytes, and what it has already decoded
    stays in the stream, so the next call carries on without losing or
    repeating anything. Cancelling does not close the stream; the owner does,
    with :meth:`close` or ``async with``.

    Attributes:
        exit_status: The command's exit status (see above).
        received_at: When the latest network read that brought bytes returned
            (``time.perf_counter``); 0.0 before the first one.
    """

    def __init__(self, reader: _Reader, writer: asyncio.StreamWriter) -> None:
        self._reader = reader
        self._writer = writer
        self._decoder = ShellV2Decoder()
        self._pending: deque[ShellEvent] = deque()
        self._partial = bytearray()
        self._error: LogprobeError | None = None
        self._status: int | None = None
        self._finished = False
        self._closed = False
        self._timeout: float | None = None
        self._cancelled: Callable[[], bool] | None = None
        self.exit_status: int | None = None
        self.received_at = 0.0

    async def __aenter__(self) -> AsyncShellStream:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def set_timeout(self, timeout: float | None) -> None:
        """Set how long one network read may wait for bytes (None: forever).

        A read that waits longer raises ``TimeoutError``. Like any cut read it
        loses nothing: the stream stays open, and the next call carries on.
        Each read that brings bytes starts the time again, even when the bytes
        complete no event (part of a packet header, for example).
        """
        self._timeout = timeout

    def set_cancelled(self, cancelled: Callable[[], bool] | None) -> None:
        """Set a callback asked before each network read (None: none).

        Once it returns true no network read starts any more: the stream
        closes and raises `Cancelled` instead. What it decoded already, events
        and a protocol error alike, comes back first: only a read that needs a
        new network read raises `Cancelled`, and later reads return None.
        """
        self._cancelled = cancelled

    async def read(self) -> ShellEvent | None:
        """Return the next stdout or stderr event, or None at the end.

        An event is the output of one whole packet: a connection that drops in
        the middle of a packet delivers none of it.

        Only output events come back: ``("stdout", bytes)`` or
        ``("stderr", bytes)``. The exit status is not an event; read it from
        :attr:`exit_status` after the end.

        Raises:
            LogprobeError: ``adb_error`` if the device sent an empty exit
                packet or a packet that declares more than
                ``MAX_SHELL_PACKET`` bytes. Output received before it is
                returned first, the stream is closed, and later reads return
                None.
            Cancelled: The callback set with :meth:`set_cancelled` returned
                true before a network read; the stream is closed.
        """
        return await self._next(parts=False)

    async def read_part(self) -> ShellEvent | None:
        """Like :meth:`read`, but returns output as it arrives.

        Each event is the part of one packet that one network read brought: it
        is returned at once, without waiting for the rest of the packet, so a
        connection that drops in the middle of a packet still delivers what
        arrived. Use either this or :meth:`read` on one stream, not both.
        Cancelling is as harmless as for :meth:`read`.
        """
        return await self._next(parts=True)

    async def _next(self, *, parts: bool) -> ShellEvent | None:
        while True:
            if self._pending:
                return self._pending.popleft()
            if self._error is not None:
                error, self._error = self._error, None
                self.close()
                raise error
            if self._finished:
                self.exit_status = self._status
                self.close()
                return None
            await self._fill(parts=parts)

    async def _fill(self, *, parts: bool) -> None:
        if self._closed:
            self._finished = True
            return
        if self._cancelled is not None and self._cancelled():
            self.close()
            raise Cancelled
        # A reset after output arrived reads as the end of the stream, as in
        # the blocking stream: the output stays readable, there is no status.
        if self._timeout is None:
            chunk = await self._reader.read(RECV_SIZE)
        else:
            async with asyncio.timeout(self._timeout):
                chunk = await self._reader.read(RECV_SIZE)
        if not chunk:
            self._finished = True
            return
        self.received_at = perf_counter()
        if parts:
            status, error = collect_parts(self._decoder, chunk, self._pending)
        else:
            status, error = collect_events(
                self._decoder, chunk, self._partial, self._pending
            )
        if status is not None:
            # Whatever follows the exit packet in the same read is ignored.
            self._status = status
            self._finished = True
        elif error is not None:
            self._error = error
            self._finished = True

    def needs_read(self) -> bool:
        """Whether the next event needs a new network read.

        False while decoded events are left, and once the end or an error is
        known: the next call then returns without waiting for the device.
        """
        return not (self._pending or self._error or self._finished or self._closed)

    def decoded(self) -> int:
        """The number of events decoded already and not returned yet.

        They came with an earlier network read: returning them needs no new
        one. Closing the stream keeps them readable.
        """
        return len(self._pending)

    def held_stderr(self) -> bytes:
        """The received part of a stderr packet that is not complete yet.

        `read` returns a packet only once it is complete; this is for an error
        report when the command did not get that far.
        """
        if self._decoder.receiving != "stderr":
            return b""
        return bytes(self._partial)

    def close(self) -> None:
        """Close the connection at once. Safe to call more than once."""
        if self._closed:
            return
        self._closed = True
        _drop(self._writer)


async def _open(
    address: ServerAddress, serial: str, args: Sequence[str], limit: float | None
) -> AsyncShellStream:
    check_token(serial, "serial")
    command = device_command(args)
    connection = await _connect(address, limit)
    try:
        await _request(connection, transport_request(serial), serial, limit)
        await _request(connection, shell_request(command), serial, limit)
        # Close the command's stdin at once, so a command that reads it gets
        # EOF instead of waiting until the connection closes.
        await _send(connection[1], CLOSE_STDIN, limit)
    except BaseException:
        _drop(connection[1])
        raise
    return AsyncShellStream(*connection)


async def aopen_shell(
    address: ServerAddress,
    serial: str,
    args: Sequence[str],
    *,
    timeout: float | None = DEFAULT_TIMEOUT,
) -> AsyncShellStream:
    """Start ``args`` on a device and return its output stream.

    ``timeout`` limits each step of connecting and the handshake on its own
    (None: no limit per step, for a caller that limits the whole call itself,
    with ``asyncio.timeout`` or by cancelling the task);
    afterwards reads wait until data arrives, so a caller that needs a limit
    wraps :meth:`AsyncShellStream.read` in ``asyncio.timeout`` or calls
    :meth:`AsyncShellStream.set_timeout`. If the task is
    cancelled during the handshake the connection is closed and
    ``CancelledError`` propagates.
    """
    return await _open(address, serial, args, timeout)


async def arun_shell(
    address: ServerAddress,
    serial: str,
    args: Sequence[str],
    timeout: float | None = 30.0,
    max_output: int | None = None,
) -> ShellResult:
    """Run a command on a device to completion and collect its output.

    ``timeout`` is one overall limit in seconds for connecting, the handshake
    and the whole command, however slowly its output trickles in. None means
    no limit on the command; connecting and the handshake then use
    ``DEFAULT_TIMEOUT`` for each step.

    When the connection ends without an exit status, the stderr of the result
    ends with the received part of a stderr packet that was cut off; its
    stdout holds only the packets that arrived whole. ``max_output`` limits
    stdout and stderr together, in bytes (None: no limit).

    Raises:
        TimeoutError: If everything did not finish within ``timeout`` seconds
            (a `CommandTimeoutError`, with the stderr received by then, the
            received part of an unfinished stderr packet included).
        LogprobeError: As :func:`aopen_shell`, or ``adb_error`` on a protocol
            violation or when the output exceeds ``max_output``.
    """
    out = bytearray()
    err = bytearray()
    opened: AsyncShellStream | None = None
    scope = asyncio.timeout(timeout)
    try:
        async with scope:
            step = DEFAULT_TIMEOUT if timeout is None else None
            async with await _open(address, serial, args, step) as stream:
                opened = stream
                while (event := await stream.read()) is not None:
                    (out if event[0] == "stdout" else err).extend(event[1])
                    check_output(args, out, err, max_output)
    except TimeoutError:
        if not scope.expired():
            raise
        if opened is not None:
            err += opened.held_stderr()
        check_output(args, out, err, max_output)
        msg = f"command did not finish within {timeout} seconds"
        raise CommandTimeoutError(msg, bytes(err)) from None
    if stream.exit_status is None:  # the connection ended inside a packet
        err += stream.held_stderr()
        check_output(args, out, err, max_output)
    return ShellResult(stream.exit_status, bytes(out), bytes(err))
