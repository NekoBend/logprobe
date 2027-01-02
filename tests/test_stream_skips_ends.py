"""Skipped lines on an older logd: leaving early, the first read, a late start
marker, a flush during a stall, repeated stalls and two devices.

See `tests/test_stream_skips.py` for how these tests are set up."""

from __future__ import annotations

import asyncio
import logging
import math
import select
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    DeviceFailed,
    Gap,
    LogEntry,
    LogprobeError,
    _astream,
    _marks,
    _outbox,
    _resume,
    _stream,
)
from tests.fake_adb_server import (
    FakeAdbServer,
    Omit,
    ShellScript,
    Wait,
    packet,
)
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_skips_support import (
    CLOSED,
    LONG,
    LONG_READ_START,
    NEWER,
    STALL,
    A,
    B,
    C,
    E,
    api_level,
    begin,
    closed_by_the_reader,
    first_connection,
    first_read_waits_for,
    held_long_read,
    identity_taken,
    long_read_size,
    messages,
    peeked,
    received_sizes,
    recorded_puts,
    records,
    stall,
    whole_read,
)
from tests.stream_skips_support import fast_tick as fast_tick
from tests.stream_skips_support import no_threads_left as no_threads_left
from tests.stream_skips_support import short_stall as short_stall
from tests.stream_support import (
    GUARD,
    attach,
    kill_if_hung,
    wait_until,
)
from tests.test_stream_resume import BASE, at, expect_t, shape, staying

if TYPE_CHECKING:
    import socket
    from collections.abc import Callable

    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


@pytest.mark.parametrize("where", ["behind", "batch"])
def test_leaving_the_with_block_early_keeps_a_protocol_error_the_reader_decoded(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    """Leaving the with block before the stream is drained kills it, but an
    empty exit packet that the reader has decoded already, behind output that
    waits for room, still ends the stream with ``adb_error``: leaving raises
    it, and so does a later ``join``.

    ``behind``: the read is `LONG` and the exit packet; the asyncio reader
    has the packet behind the batches it has not fed. ``batch``: the read is
    one line and the exit packet, so the packet is in the batch that waits.
    """
    if where == "behind":
        whole, start = long_read_size([("exit", b"")]), LONG_READ_START
    else:  # y and the exit packet, after x
        whole = len(packet(1, at(3.5, "y"))) + len(packet(3, b""))
        start = len(packet(1, at(3, "x0")))
    received = received_sizes(mode, monkeypatch, whole=whole, start=start)
    if where == "behind":
        s, one_read = held_long_read(server, mode, end=[("exit", b"")])
        outbox = s._core.outbox
        items = iter(s.items())
        assert shape([next(items)]) == ["x0"]  # w goes in, the read's first part waits
    else:
        x = at(3, "x0")
        y = at(3.5, "y")
        one_read = len(packet(1, y)) + len(packet(3, b""))
        steps: list = [("stdout", x), Wait("full"), ("stdout", y), ("exit", b"")]
        server.add_sequence(
            "logcat", ShellScript(steps=steps, exit_status=None, coalesce=True)
        )
        # The read after x waits until y and the exit packet are both there.
        after = len(packet(1, x))
        first_read_waits_for(
            monkeypatch, mode, one_read, received=received, after=after
        )
        s = begin(server, mode, detect_skips=False, buffer_lines=1)
        outbox = s._core.outbox
        wait_until(lambda: outbox.pending_lines == 1)  # x fills the queue
        server.release("full")
    with kill_if_hung(s):
        wait_until(lambda: outbox.pending_lines == 1 and outbox.waiting == 1)
        with pytest.raises(LogprobeError) as info:
            s.__exit__(None, None, None)
        with pytest.raises(LogprobeError) as joined:
            s.join(GUARD)
    assert one_read in received  # the read and the exit packet came in one read
    assert info.value.code == "adb_error"
    assert "empty exit packet" in str(info.value)
    assert joined.value is info.value
    assert s.summary.devices[0].error is info.value
    assert outbox.pending_lines == 0  # the kill dropped what was queued


def test_a_stop_while_a_read_brings_only_a_packet_header_reads_nothing_more(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop that comes while a read is under way, when that read brings only
    the header of a packet: the reader starts no further read, so the line of
    that packet, which has reached the reader already, is not delivered.

    The connection's first read waits until the whole packet has arrived,
    takes only its five header bytes, and the stop comes during that read.
    """
    late = at(3, "late")
    size = len(packet(1, late))
    server.add_sequence(
        "logcat", ShellScript(steps=[("stdout", late), Wait("blocked", live=True)])
    )
    s = mode.stream(attach(server, "a"), reconnect=60.0)
    reads: list[int] = []

    class HeaderFirst:
        """A stream reader whose first read takes only the packet header."""

        def __init__(self, reader: asyncio.StreamReader) -> None:
            self._reader = reader

        async def read(self, n: int) -> bytes:
            if not identity_taken():  # it comes on its own, before the line
                return await self._reader.read(n)
            if not reads:
                buffer = getattr(self._reader, "_buffer")  # noqa: B009
                deadline = time.monotonic() + GUARD
                while len(buffer) < size:
                    assert time.monotonic() < deadline
                    await asyncio.sleep(0.005)
                s.stop()
                n = 5
            data = await self._reader.read(n)
            reads.append(len(data))
            return data

    class AsyncHeaderFirstRun(_astream._ARun):
        def __init__(self, stream: Any, serial: str, check: Any) -> None:  # noqa: ANN401
            super().__init__(stream, serial, check)
            stream._reader = HeaderFirst(stream._reader)

    receive = _stream._receive

    def header_first(sock: socket.socket) -> bytes | None:
        if reads or not identity_taken():
            data = receive(sock)
        else:
            wait_until(lambda: peeked(sock) >= size)
            data = sock.recv(5)
            s.stop()
        if data is not None and identity_taken():
            reads.append(len(data))
        return data

    patch_astream(monkeypatch, "_ARun", AsyncHeaderFirstRun)
    patch_stream(monkeypatch, "_receive", header_first)
    s.start()
    with kill_if_hung(s):
        got = list(s.items())
        s.join(GUARD)
    assert reads == [5]  # nothing was read after the stop
    assert got == []
    summary = s.summary.devices[0]
    assert (summary.entries, summary.reconnects) == (0, 0)
    assert len(records(server, "logcat")) == 1


def test_a_stop_before_the_first_read_reads_nothing(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop that comes once the connection is open but before the reader's
    first read: the reader starts no read, so a line that has already reached
    it is not delivered.

    The stop comes from the reader itself, as it begins the connection, once
    the line is there to be read. The fake sends the line right behind the
    identity: nothing of the connection is to be read.
    """
    monkeypatch.setattr(FakeAdbServer, "gate", None)
    server.add_sequence(
        "logcat",
        ShellScript(steps=[("stdout", at(3, "early")), Wait("blocked", live=True)]),
    )
    s = mode.stream(attach(server, "a"), reconnect=60.0)
    # Every socket read a reader starts after the stop; there must be none.
    late_reads: list[object] = []
    stopped = False
    receive = _stream._receive

    def counting_receive(sock: Any) -> bytes | None:  # noqa: ANN401
        if stopped:
            late_reads.append(sock)
        return receive(sock)

    patch_stream(monkeypatch, "_receive", counting_receive)

    def stop() -> None:
        nonlocal stopped
        stopped = True
        s.stop()

    def arrived(sock: Any) -> None:  # noqa: ANN401
        assert server.wait_reached("blocked")  # the fake wrote the line
        assert select.select([sock], [], [], GUARD)[0]  # it reached the reader

    class StoppingRun(_stream._Run):
        def __init__(self, conn: Any, serial: str, check: Any) -> None:  # noqa: ANN401
            super().__init__(conn, serial, check)
            arrived(conn.sock)
            stop()

    class AsyncStoppingRun(_astream._ARun):
        def __init__(self, stream: Any, serial: str, check: Any) -> None:  # noqa: ANN401
            super().__init__(stream, serial, check)
            # The loop is held here, so the bytes stay where they are now. A
            # proactor loop (Windows) has its socket read under way already, so
            # the bytes cannot be seen in the socket; there the test only knows
            # that the fake wrote them.
            proactor = getattr(asyncio, "ProactorEventLoop", None)
            if len(getattr(stream._reader, "_buffer")):  # noqa: B009
                pass  # the line has reached the reader already
            elif proactor is not None and isinstance(
                asyncio.get_running_loop(), proactor
            ):
                assert server.wait_reached("blocked")
            else:
                arrived(stream._writer.get_extra_info("socket"))
            read = stream._reader.read

            async def counting_read(n: int = -1) -> bytes:
                late_reads.append(n)
                return await read(n)

            stream._reader.read = counting_read
            stop()

    patch_stream(monkeypatch, "_Run", StoppingRun)
    patch_astream(monkeypatch, "_ARun", AsyncStoppingRun)
    s.start()
    with kill_if_hung(s):
        got = list(s.items())
        s.join(GUARD)
    assert got == []
    summary = s.summary.devices[0]
    assert (summary.entries, summary.reconnects) == (0, 0)
    assert len(records(server, "logcat")) == 1
    assert late_reads == []


@pytest.mark.parametrize("rest", ["marker", "broken", "exit"])
def test_a_start_marker_late_between_batches_of_one_read_waits_for_the_rest(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch, rest: str
) -> None:
    """The time for the start marker runs out while the asyncio reader feeds
    the first batch of a network read. The rest of that read still counts, as
    on the blocking reader, which looks at the time only after the whole
    receive.

    ``marker``: a later batch holds the marker; the lines after it are
    delivered, and the stream does not fail. ``broken``: an empty exit packet
    follows the first batch; the stream fails with ``adb_error``, not with the
    late marker. ``exit``: logcat's exit status 2 follows the first batch; the
    stream fails with ``logcat_failed``, not with the late marker.

    The first read waits until the whole read has reached the reader
    (`first_read_waits_for`), and `whole_read` makes the blocking reader take
    it in one receive, so that it is one network read; the time runs out once
    the reader fed the part with b0.
    """
    token = "start-" + "c" * 32
    patch_stream(monkeypatch, "new_marker", lambda _kind: token)
    if rest == "marker":
        read = [*LONG[:3], at(4.25, token, tag=_marks.MARKER_TAG), *LONG[3:]]
        tail: list = [Wait("blocked", live=True)]
        one_read = sum(len(packet(1, line)) for line in read)
    else:
        read = LONG[:3]
        end = b"" if rest == "broken" else b"\x02"
        tail = [("exit", end)]
        one_read = sum(len(packet(1, line)) for line in read) + len(packet(3, end))
    received = received_sizes(mode, monkeypatch, whole=one_read)
    puts = recorded_puts(monkeypatch)
    server.answer("date +%s", f"{int(BASE.timestamp())}\n".encode())
    steps: list = [("stdout", line) for line in read]
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=steps + tail,
            exit_status=0 if rest == "marker" else None,
            coalesce=True,
        ),
    )
    first_read_waits_for(monkeypatch, mode, one_read)
    made_late = when_fed(monkeypatch, LONG[0], lambda unit: unit.marks.arm(0.0))
    reconnect = 0.0 if rest == "exit" else 60.0
    s = mode.stream(attach(server, "a"), since="now", reconnect=reconnect).start()
    got: list[LogEntry | Gap | DeviceFailed] = []
    error: LogprobeError | None = None
    with kill_if_hung(s):
        try:
            for item in s.items():
                got.append(item)
                if len(got) == len(LONG[3:]):
                    s.stop()
            s.join(GUARD)
        except LogprobeError as raised:
            error = raised
    assert (one_read in received, made_late) == (True, [True])  # one network read
    summary = s.summary.devices[0]
    if rest == "marker":
        assert shape(got) == messages(LONG[3:])
        assert puts[0].lines == messages(LONG[3:6] if mode.is_async else LONG[3:])
        assert error is None
    elif rest == "broken":
        assert got == []
        assert error is not None
        assert error.code == "adb_error"
        assert "empty exit packet" in str(error)
        assert summary.error is error
    else:
        assert got == []
        assert error is not None
        assert error.code == "logcat_failed"
        assert error.details["exit_status"] == 2
        assert summary.error is error
    assert len(records(server, "logcat")) == 1


def when_fed(
    monkeypatch: pytest.MonkeyPatch, line: bytes, action: Callable[[Any], object]
) -> list[bool]:
    """Run ``action(unit)`` once the reader took the stdout that holds ``line``:
    the blocking reader once it fed it, the asyncio reader once it accepted it.

    The list that is returned is empty until then.
    """
    done: list[bool] = []

    def hook(take: Callable[..., Any]) -> Callable[..., Any]:
        def hooked(unit: Any, run: Any, stderr: bytes, stdout: bytes) -> Any:  # noqa: ANN401
            taken = take(unit, run, stderr, stdout)
            if not done and line in stdout:
                done.append(True)
                action(unit)
            return taken

        return hooked

    patch_stream(monkeypatch, "_feed_output", hook(_stream._feed_output))
    patch_astream(monkeypatch, "_accept", hook(_stream._accept))
    return done


def test_a_stall_during_a_slow_flush_delivers_every_line_and_one_gap(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    budget = 0.5
    held = [at(4, "m4"), at(4.5, "m4.5"), at(5, "m5")]  # more than half the queue
    whole_read(
        mode, monkeypatch, len(packet(1, b"".join(held))), len(packet(1, b"".join(A)))
    )
    more = [at(6 + n / 100, f"c{n}") for n in range(20)]
    api_level(server, "a", b"24\n")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[
                ("stdout", b"".join(A)),
                Wait("full"),
                ("stdout", b"".join(held)),
                Wait("blocked", live=True),
            ]
        ),
        staying(Omit(b"".join(held + E)), name="c1", t=expect_t(5)),
    )
    s = begin(server, mode)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 4)
    s.stop(flush=budget)
    wait_until(lambda: server.logged)  # the marker is written at once
    token = server.logged[0][1]
    stall(server, s)
    # The consumer takes nothing for longer than the budget, before and after
    # the reader gave up, and then again while the reader waits for the queue
    # to be half empty: none of it uses up the budget.
    wait_until(lambda: outbox.backpressure()["a"] > budget)
    got: list[LogEntry | Gap | DeviceFailed] = []
    with kill_if_hung(s):
        for number, item in enumerate(s.items()):
            got.append(item)
            if number == 0:  # A was taken, the held lines went in
                wait_until(lambda: outbox._draining == 1)
                mark = outbox.backpressure()["a"]
                wait_until(lambda mark=mark: outbox.backpressure()["a"] > mark + budget)
            elif number == len(A):  # the held lines were taken: half empty
                assert server.wait_reached("c1")  # the resumed connection
                server.inject(
                    b"".join(more) + at(8, token, tag="logprobe") + at(9, "after")
                )
            time.sleep(0.004)  # a slow consumer
    written, omitted = A + held + E + more, E
    delivered = [m for m in messages(written) if m not in messages(omitted)]
    assert [m for m in shape(got) if "/" not in m] == delivered
    gaps = [item for item in got if isinstance(item, Gap)]
    assert len(gaps) == 1
    assert shape(got).index("ring_rotated/stalled") == 7  # where it resumed
    assert gaps[0].start_at == BASE + timedelta(seconds=4)
    assert s.summary.devices[0].flush == "done"
    assert outbox.backpressure()["a"] > 2 * budget


def test_a_flush_during_a_wait_for_room_keeps_the_time_already_waited(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A flush request lets the reader write its marker in the middle of a wait;
    the time waited before it still counts towards the limit of that read.

    The flush must reach the reader while it waits and before its limit. So
    that no slow test thread can miss that window, the queue holds a deadline
    back until a flush has interrupted its waiters: until then the reader waits
    as long as it takes, however long it already waited.
    """
    limit = 0.6
    monkeypatch.setattr(_resume, "STALL_AFTER", limit)
    unheld = _outbox._Ledger._slice

    def held_until_interrupted(
        self: _outbox._Ledger, deadline: float | None
    ) -> float | None:
        return unheld(self, deadline if self._interrupted else None)

    monkeypatch.setattr(_outbox._Ledger, "_slice", held_until_interrupted)
    api_level(server, "a", b"24\n")
    server.add_sequence(
        "logcat",
        first_connection(),
        staying(Omit(b"".join(B + E)), name="c1", t=expect_t(5)),
    )
    # The reader's wait in all, and whether the marker was written, when it gives up.
    seen: list[tuple[float, bool]] = []

    def recording(stall: Callable[[Any], None]) -> Callable[[Any], None]:
        def record(run: object) -> None:
            seen.append((s._core.outbox.backpressure()["a"], bool(server.logged)))
            stall(run)

        return record

    monkeypatch.setattr(_stream._Run, "stall", recording(_stream._Run.stall))
    monkeypatch.setattr(_astream._ARun, "stall", recording(_astream._ARun.stall))
    s = begin(server, mode)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 4)
    server.release("full")
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 0.4)
    s.stop(flush=GUARD)
    wait_until(lambda: s._core.flush is not None)  # the async loop makes it real
    flush = s._core.flush
    assert flush is not None
    before = flush.waited["a"]  # the reader's wait when the flush was requested
    closed_by_the_reader(server, 0)
    token = server.logged[0][1]
    got: list[LogEntry | Gap | DeviceFailed] = []
    with kill_if_hung(s):
        for number, item in enumerate(s.items()):
            got.append(item)
            if number == len(A):  # B is being taken: the queue is half empty
                assert server.wait_reached("c1")  # the resumed connection
                server.inject(b"".join(C) + at(8, token, tag="logprobe"))
    (waited, marked), *more = seen
    assert more == []
    assert marked  # the flush interrupted the wait before the reader gave up
    # The rest of the limit after the marker, if any is left: had the wait before
    # the flush not counted, the limit in full would have come on top of it.
    # `waited` is the queue's count, which covers only the time each put spent in
    # the queue's line. The reader charges the interrupted put in full, from
    # before the call to after its return, so it can give up while the queue's
    # count is still a little below the limit (1 microsecond short was seen once
    # on Windows; a busy runner can stretch that time to milliseconds). With
    # `slack`, the check fails when the queue's count is more than 50 ms below
    # the limit.
    slack = 0.05
    assert limit - slack <= waited < max(limit, before) + 0.25 < before + limit
    assert shape(got) == [*messages(A + B), "ring_rotated/stalled", *messages(C)]
    assert len([item for item in got if isinstance(item, Gap)]) == 1
    assert s.summary.devices[0].flush == "done"


def three_stalls_with_reconnect_0(server: FakeAdbServer, mode: Mode) -> None:
    """Make the reader stall three times in a row, with ``reconnect=0``; check that
    the stream reads on to the end without an error.

    `QUICK_LIMIT` quick ends in a row would end the device with an error.
    """
    lines = [at(n, f"m{n}") for n in range(8)]
    api_level(server, "a", b"24\n")
    # Each later connection replays from one second before the cursor: the two
    # lines read last, then one new line, which fills the queue again.
    connections = [
        ShellScript(
            steps=[
                ("stdout", b"".join(lines[max(0, 2 * k - 1) : 2 * k + 2])),
                Wait(f"f{k}"),
                ("stdout", lines[2 * k + 2]),
                Wait(f"s{k}", live=True),
            ],
            expect_t=None if k == 0 else expect_t(2 * k),
        )
        for k in range(3)
    ]
    server.add_sequence(
        "logcat", *connections, staying(("stdout", b"".join(lines[5:])), t=expect_t(6))
    )
    s = begin(server, mode, buffer_lines=2, reconnect=0.0)
    outbox = s._core.outbox
    items = iter(s)
    got: list[str] = []
    with kill_if_hung(s):
        # What the consumer takes after each stall until the queue is half empty
        # and the reader is back: the queue holds two chunks again by then.
        for k, takes in enumerate((1, 3, 2)):
            assert server.wait_reached(f"f{k}")
            wait_until(lambda: outbox.pending_lines == 2)
            server.release(f"f{k}")
            closed_by_the_reader(server, k)
            got += [next(items).message for _ in range(takes)]
        got += [next(items).message for _ in range(2)]
        s.stop()
        summary = s.join(GUARD)
    assert got == [f"m{n}" for n in range(8)]
    assert summary.devices[0].error is None
    assert (summary.devices[0].reconnects, summary.devices[0].gaps) == (3, 0)
    assert len(records(server, "getprop")) == 1


def test_repeated_stalls_are_no_failure_even_with_reconnect_0(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A stalled connection is older than the STALL seconds it waited, so it is no
    # quick end even when the two limits are equal, as they are by default.
    monkeypatch.setattr(_resume, "QUICK_END", STALL)
    three_stalls_with_reconnect_0(server, mode)


def test_a_stall_is_no_quick_end_even_on_a_coarse_slow_monotonic_clock(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The age of a stalled connection does not depend on ``time.monotonic``.

    ``monotonic`` can advance in steps of about 16 ms (Windows), so a connection
    can look up to one step shorter than the waits for room that ended it, and a
    stall of `QUICK_END` seconds would then count as a quick end. Where the steps
    fall decides whether that happens; this clock also runs at half speed, so
    that every stall here would look like a quick end if its age came from
    ``monotonic`` alone.
    """
    monkeypatch.setattr(_resume, "QUICK_END", STALL)
    step = 1 / 64

    def coarse_and_slow() -> float:
        return math.floor(time.monotonic() / 2 / step) * step

    patch_stream(monkeypatch, "monotonic", coarse_and_slow)
    patch_astream(monkeypatch, "monotonic", coarse_and_slow)
    three_stalls_with_reconnect_0(server, mode)


def test_only_the_older_device_closes_itself_when_two_devices_share_a_full_queue(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    api_level(server, "a", b"24\n")
    api_level(server, "b", b"36\n")
    for serial in ("a", "b"):
        server.add_sequence(
            "logcat",
            ShellScript(
                steps=[
                    ("stdout", at(0, f"{serial}0")),
                    Wait(f"full-{serial}"),
                    ("stdout", at(1, f"{serial}1")),
                    Wait(f"end-{serial}", live=True),
                ]
            ),
            serial=serial,
        )
    server.add_sequence(
        "logcat",
        staying(("stdout", at(1, "a1") + at(2, "a2")), name="again-a", t=expect_t(1)),
        serial="a",
    )
    with caplog.at_level(logging.INFO, logger="logprobe"):
        s = begin(server, mode, "a", "b", buffer_lines=2)
        outbox = s._core.outbox
        wait_until(lambda: outbox.pending_lines == 2)
        server.release("full-a")
        server.release("full-b")
        closed_by_the_reader(server, 0, "a")
        # b has waited past the limit as well, and still holds its connection
        wait_until(lambda: outbox.backpressure().get("b", 0.0) > 2 * STALL)
        assert not records(server, "logcat", "b")[0].done.is_set()
        got: list[tuple[str | None, str]] = []
        with kill_if_hung(s):
            for entry in s:
                got.append((entry.serial, entry.message))
                if len(got) == 5:
                    s.stop()
    assert [m for who, m in got if who == "a"] == ["a0", "a1", "a2"]
    assert [m for who, m in got if who == "b"] == ["b0", "b1"]
    by_serial = {d.serial: d for d in s.summary.devices}
    assert (by_serial["a"].reconnects, by_serial["b"].reconnects) == (1, 0)
    assert len(records(server, "logcat", "b")) == 1
    assert [len(records(server, "getprop", serial)) for serial in "ab"] == [1, 1]
    said = [r.getMessage() for r in caplog.records]
    assert [m for m in said if NEWER in m] == [
        "logd on b (API level 36) cuts slow readers off itself; "
        "detect_skips is not needed there and is ignored"
    ]
    assert [m for m in said if CLOSED in m and "reader of a " in m] != []
    assert [m for m in said if CLOSED in m and "reader of b " in m] == []
