"""Shared helpers of the tests of skipped lines, stalls and network reads.

The constants, the fake device scripts, the helpers that make and observe a
stall or a network read, and the fixtures that `tests/test_stream_skips*.py`
share; some of the read helpers are used by other stream tests too. It holds
no tests."""

from __future__ import annotations

import asyncio
import socket
import time
from typing import TYPE_CHECKING, Any, NamedTuple

import pytest

from logprobe import (
    _aadb,
    _aoutbox,
    _astream,
    _outbox,
    _resume,
    _stream,
)
from tests.fake_adb_server import (
    FakeAdbServer,
    ShellScript,
    Wait,
    packet,
    program_of,
)
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_support import (
    GUARD,
    attach,
    stream_threads,
    wait_until,
)
from tests.test_stream_resume import at

if TYPE_CHECKING:
    from collections.abc import Iterator

    from tests.fake_adb_server import ConnectionRecord
    from tests.stream_modes import Mode, StreamLike


STALL = 0.2  # the stall limit of these tests, in seconds
SDK = "getprop ro.build.version.sdk"
NEWER = "cuts slow readers off itself"
UNREADABLE = "could not read the API level"
CLOSED = "closed its logcat connection"

# One scenario: A fills the queue (4 lines), B is read while it is full, E is
# what logd skips meanwhile, C comes after. The cursor after B is 5 s, so a
# resume starts at 4 s.
A = [at(n, f"m{n}") for n in range(4)]
B = [at(4, "m4"), at(5, "m5")]
E = [at(5 + k / 10, f"s{k}") for k in range(1, 4)]
C = [at(6, "m6"), at(7, "m7")]


def messages(lines: list[bytes]) -> list[str]:
    return [line.decode().rsplit(": ", 1)[1].rstrip("\n") for line in lines]


@pytest.fixture(autouse=True)
def no_threads_left() -> Iterator[None]:
    before = stream_threads()
    yield
    wait_until(lambda: stream_threads() == before, GUARD)


@pytest.fixture(autouse=True)
def fast_tick(monkeypatch: pytest.MonkeyPatch) -> None:
    patch_stream(monkeypatch, "TICK", 0.02)
    patch_astream(monkeypatch, "TICK", 0.02)


@pytest.fixture(autouse=True)
def short_stall(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_resume, "STALL_AFTER", STALL)


def api_level(
    server: FakeAdbServer, serial: str, stdout: bytes, exit_status: int | None = 0
) -> None:
    """Make ``getprop ro.build.version.sdk`` on ``serial`` print ``stdout``."""
    steps: list = [("stdout", stdout)] if stdout else []
    server.add_sequence(
        SDK, ShellScript(steps=steps, exit_status=exit_status), serial=serial
    )


def first_connection() -> ShellScript:
    """A fills the queue; B is read once the test releases ``full``; it stays open."""
    return ShellScript(
        steps=[
            ("stdout", b"".join(A)),
            Wait("full"),
            ("stdout", b"".join(B)),
            Wait("blocked", live=True),
        ]
    )


def records(
    server: FakeAdbServer, program: str, serial: str = "a"
) -> list[ConnectionRecord]:
    """The shell connections to ``serial`` whose command starts with ``program``."""
    return [
        record
        for record in list(server.records)
        if record.serial == serial and program_of(record.command).startswith(program)
    ]


def begin(
    server: FakeAdbServer,
    mode: Mode,
    *serials: str,
    detect_skips: bool = True,
    buffer_lines: int = 4,
    reconnect: float = 60.0,
) -> StreamLike:
    """A started stream over ``serials`` (default one device)."""
    return mode.stream(
        attach(server, *(serials or ("a",))),
        detect_skips=detect_skips,
        buffer_lines=buffer_lines,
        reconnect=reconnect,
    ).start()


def closed_by_the_reader(server: FakeAdbServer, number: int, serial: str = "a") -> None:
    """Wait until the reader closed logcat connection ``number`` of ``serial``.

    The connections the tests use for this end only when the client closes.
    """
    wait_until(lambda: len(records(server, "logcat", serial)) > number)
    assert records(server, "logcat", serial)[number].done.wait(GUARD)


def stall(server: FakeAdbServer, s: StreamLike) -> None:
    """Let the first connection's reader find the queue full until it gives up."""
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == outbox.max_lines)
    server.release("full")
    closed_by_the_reader(server, 0)


def _start_steps(server: FakeAdbServer) -> list[tuple[str, str]]:
    """The features checks and shell commands, in order: (what, serial)."""
    steps: list[tuple[str, str]] = []
    serial = ""
    for request in list(server.requests):
        if request.startswith("host-serial:") and request.endswith(":features"):
            steps.append(("features", request.split(":")[1]))
        elif request.startswith("host:transport:"):
            serial = request.removeprefix("host:transport:")
        elif request.startswith("shell,v2,raw:"):
            program = program_of(request.removeprefix("shell,v2,raw:"))
            steps.append((program.split()[0], serial))
    return steps


def unread_bytes(mode: Mode, s: StreamLike) -> int:
    """Bytes that reached the only device's reader and that it has not read yet.

    The asyncio reader's transport moves what arrives into its stream reader's
    buffer at once; the blocking reader leaves it in the socket, where a peek
    from this thread sees it while the reader waits for room in the queue.
    """
    unit = s._core.units[0]
    if mode.is_async:
        assert isinstance(unit, _astream._AUnit)
        assert unit.stream is not None
        reader = unit.stream._reader
        # A private attribute of asyncio.StreamReader: fail plainly if it goes.
        assert hasattr(reader, "_buffer"), "asyncio.StreamReader has no _buffer"
        return len(getattr(reader, "_buffer"))  # noqa: B009
    assert isinstance(unit, _stream._Unit)
    assert unit.conn is not None
    try:
        return len(unit.conn.sock.recv(1 << 17, socket.MSG_PEEK))
    except TimeoutError:  # the socket keeps the reader's short timeout
        return 0


def identity_taken() -> bool:
    """Whether the reader has taken the identity (see `conftest`)."""
    assert FakeAdbServer.gate is not None
    return FakeAdbServer.gate.through()


def received_sizes(
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    *,
    whole: int | None = None,
    start: int = 0,
) -> list[int]:
    """The sizes of the network reads of logcat output that bring bytes, in order.
    The read of the identity before that output is not among them.

    With ``whole``, `whole_read` first makes the blocking reader receive the
    ``whole`` bytes that follow ``start`` bytes of output in one network read.
    """
    if whole is not None:
        whole_read(mode, monkeypatch, whole, start)
    sizes: list[int] = []
    if mode.is_async:
        collect = _aadb.collect_parts

        def counted_parts(decoder: Any, chunk: bytes, pending: Any) -> Any:  # noqa: ANN401
            if identity_taken():
                sizes.append(len(chunk))
            return collect(decoder, chunk, pending)

        monkeypatch.setattr(_aadb, "collect_parts", counted_parts)
    else:
        receive = _stream._receive

        def counted_receive(sock: socket.socket) -> bytes | None:
            behind = identity_taken()
            data = receive(sock)
            if data and behind:
                sizes.append(len(data))
            return data

        patch_stream(monkeypatch, "_receive", counted_receive)
    return sizes


def whole_read(
    mode: Mode, monkeypatch: pytest.MonkeyPatch, size: int, start: int = 0
) -> None:
    """Make the blocking reader receive ``size`` bytes in one network read.

    ``start`` and ``size`` count the output behind the identity, which the
    reader receives first, on its own.

    For a test whose packets go out in one coalesced write and must arrive in
    one network read. TCP keeps no write boundaries, so the reader may receive
    such a write in several pieces (seen on Windows). The receive that begins
    after ``start`` bytes of output then goes on receiving until it has
    ``size`` bytes (for about ``GUARD`` seconds at most) and returns them as
    one read. A receive that crosses ``start``, or a read that does not come to
    exactly ``size`` bytes, fails the reader with an AssertionError. Call it
    before `received_sizes`, so that the sizes show the whole read. The asyncio
    reader is left as it is.
    """
    if mode.is_async:
        return
    receive = _stream._receive
    seen = 0

    def whole_receive(sock: socket.socket) -> bytes | None:
        nonlocal seen
        behind = identity_taken()
        data = receive(sock)
        if not data or not behind:
            return data
        if seen < start < seen + len(data):
            msg = f"a receive crossed the start of the write at byte {start}"
            raise AssertionError(msg)
        if seen == start:
            deadline = time.monotonic() + GUARD
            while len(data) < size and time.monotonic() < deadline:
                more = receive(sock)
                if more == b"":
                    break
                if more:
                    data += more
            if len(data) != size:
                msg = f"the write of {size} bytes came as a read of {len(data)}"
                raise AssertionError(msg)
        seen += len(data)
        return data

    patch_stream(monkeypatch, "_receive", whole_receive)


class Put(NamedTuple):
    """One put of a chunk of lines into the queue, by either reader."""

    lines: list[str]  # the messages of the chunk's lines
    limit: float | None  # the limit the reader gave the put; None: no limit
    result: object  # the seconds waited, STALLED, or None (interrupted)


def recorded_puts(monkeypatch: pytest.MonkeyPatch) -> list[Put]:
    """Every put into a queue from now on, with its limit and result, in order."""
    puts: list[Put] = []

    def lines(segments: list[object]) -> list[str]:
        return [
            entry.message
            for segment in segments
            if isinstance(segment, list)
            for entry in segment
        ]

    put = _outbox.Outbox.put
    aput = _aoutbox.AsyncOutbox.put

    def recording(self: Any, segments: Any, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        result = put(self, segments, *args, **kwargs)
        puts.append(Put(lines(segments), kwargs.get("limit"), result))
        return result

    async def arecording(self: Any, segments: Any, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        result = await aput(self, segments, *args, **kwargs)
        puts.append(Put(lines(segments), kwargs.get("limit"), result))
        return result

    monkeypatch.setattr(_outbox.Outbox, "put", recording)
    monkeypatch.setattr(_aoutbox.AsyncOutbox, "put", arecording)
    return puts


# The read of `long_read_with_an_exit_status`: one line a packet, about 2.9 KB
# each (a long tag), so three fill one asyncio batch; and what a resumed
# connection sends after it.
LONG = [at(4 + n / 10, f"b{n}", tag="T" * 2800) for n in range(9)]


_PACKET_IDS = {"stdout": 1, "stderr": 2, "exit": 3}


def held_long_read(
    server: FakeAdbServer,
    mode: Mode,
    end: list[Any] | None = None,
    *,
    detect_skips: bool = False,
) -> tuple[StreamLike, int]:
    """A stream whose next network read is `LONG` (and ``end``), not taken yet.

    x fills the queue of one line and w waits for room; the read goes out in
    one write and reaches the reader before the consumer takes x, so the
    reader takes it in one network read once w is in; for the blocking reader
    the caller makes sure of that with `received_sizes` (``whole=``
    `long_read_size`, ``start=LONG_READ_START``). Without ``end`` the
    connection then stays open (a live waiting point, ``blocked``); with it,
    ``end`` is written with the read and the connection is dropped. With
    ``detect_skips`` the device has an older logd. Returns the stream and the
    size of the read.
    """
    x = at(3, "x0")
    w = at(3.5, "w")
    one_read = sum(len(packet(1, line)) for line in LONG)
    steps: list = [
        ("stdout", x),
        Wait("full"),
        ("stdout", w),
        Wait("w"),
        *[("stdout", line) for line in LONG],
    ]
    if end is None:
        steps.append(Wait("blocked", live=True))
        script = ShellScript(steps=steps, coalesce=True)
    else:
        steps += end
        one_read += sum(len(packet(_PACKET_IDS[kind], data)) for kind, data in end)
        script = ShellScript(steps=steps, exit_status=None, coalesce=True)
    server.add_sequence("logcat", script)
    if detect_skips:
        api_level(server, "a", b"24\n")
    s = begin(server, mode, detect_skips=detect_skips, buffer_lines=1, reconnect=0.0)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 1)  # x fills the queue
    server.release("full")
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 0)  # w waits
    server.release("w")
    if end is None:
        assert server.wait_reached("blocked")  # the read was written
    else:
        closed_by_the_reader(server, 0)  # the fake wrote the read and dropped
    wait_until(lambda: unread_bytes(mode, s) >= one_read)
    return s, one_read


# The bytes of output before the read of `held_long_read`: x0 and w.
LONG_READ_START = len(packet(1, at(3, "x0"))) + len(packet(1, at(3.5, "w")))


def long_read_size(end: list[Any] | None = None) -> int:
    """The size of the read of `held_long_read` with ``end``."""
    size = sum(len(packet(1, line)) for line in LONG)
    return size + sum(len(packet(_PACKET_IDS[kind], data)) for kind, data in end or [])


def first_read_waits_for(
    monkeypatch: pytest.MonkeyPatch,
    mode: Mode,
    size: int,
    *,
    received: list[int] | None = None,
    after: int = 0,
) -> None:
    """Make the reader's first read of logcat output wait for ``size`` bytes.

    The bytes must have reached the reader first. That alone does not make the
    blocking reader take them in one receive, so its callers also pass them to
    `received_sizes` as ``whole``. With ``after``, the read that waits is the
    first one that starts once the reads in ``received`` (from
    `received_sizes`) brought ``after`` bytes.
    """
    sizes = [] if received is None else received
    if mode.is_async:
        gather = _astream.gather
        first = [True]

        async def gated(stream: Any, limit: float | None) -> Any:  # noqa: ANN401
            if first and identity_taken() and sum(sizes) >= after:
                first.clear()
                reader = stream._reader
                deadline = time.monotonic() + GUARD
                while len(getattr(reader, "_buffer")) < size:  # noqa: B009
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)
            return await gather(stream, limit)

        patch_astream(monkeypatch, "gather", gated)
        return
    receive = _stream._receive
    waiting = [True]

    def held(sock: socket.socket) -> bytes | None:
        if waiting and identity_taken() and sum(sizes) >= after:
            waiting.clear()
            wait_until(lambda: peeked(sock) >= size)
        return receive(sock)

    patch_stream(monkeypatch, "_receive", held)


def peeked(sock: socket.socket) -> int:
    """The bytes waiting in a blocking reader's socket, without taking them."""
    try:
        return len(sock.recv(1 << 17, socket.MSG_PEEK))
    except TimeoutError:  # the socket keeps the reader's short timeout
        return 0
