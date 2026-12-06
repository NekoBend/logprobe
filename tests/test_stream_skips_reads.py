"""Skipped lines on an older logd: the batches of one network read, the exit status,
and a stop, flush or kill between batches.

See `tests/test_stream_skips.py` for how these tests are set up."""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any, NamedTuple

import pytest

from logprobe import (
    DeviceFailed,
    Gap,
    LogEntry,
    LogprobeError,
    _aoutbox,
    _astream,
    _outbox,
    _resume,
    _stream,
)
from logprobe import _feed as feed_module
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
    STALL,
    B,
    Put,
    api_level,
    begin,
    closed_by_the_reader,
    first_read_waits_for,
    held_long_read,
    long_read_size,
    messages,
    received_sizes,
    recorded_puts,
    records,
    unread_bytes,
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
    from collections.abc import Callable

    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


def check_one_limit(
    puts: list[Put], batches: list[list[str]], limit: float, waited: float
) -> None:
    """The limited puts of one read's ``batches`` shared one limit.

    The first batch got the whole limit, each later one what the batches
    before it had left; the last gave up with less than ``limit - waited / 2``
    left (the batch before it waited at least ``waited``), and no other put
    gave up.
    """
    firsts = {batch[0] for batch in batches}
    read = [
        put
        for put in puts
        if put.limit is not None and put.lines and put.lines[0] in firsts
    ]
    assert [put.lines for put in read] == batches
    left = limit  # a new read: the whole limit
    for put in read[:-1]:
        assert put.limit == pytest.approx(left)
        assert isinstance(put.result, float)  # this batch alone did not give up
        left -= put.result
    gave_up = read[-1].limit
    assert gave_up == pytest.approx(left)
    assert gave_up is not None
    assert gave_up < limit - waited / 2
    assert [put.lines for put in puts if put.result is _outbox.STALLED] == [batches[-1]]


def test_the_limit_counts_every_batch_of_one_network_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Waits for room add up over everything one read from the device brought,
    however the reader cuts it: the asyncio reader feeds a read in batches of
    about 8 KiB, the blocking reader in chunks (here three lines each, the
    size of one batch). Each batch here waits less than the limit, the waits
    of the read in all reach it: the reader closes the connection, still
    queues the whole read (the resumed connection no longer has it) and
    resumes from its last line.

    The read is one network read: its twelve packets go out in one write while
    the reader waits for room for an earlier line, and the test lets that line
    in only once the whole write has reached the reader; `whole_read` keeps
    the write in one blocking receive where TCP splits it. The sizes the reader
    received are checked too.

    The checks do not depend on when the stall happens: the limit each put of
    the read was given shows that the batches shared one limit. The setup
    takes no part of it: w waits under a long limit, and the device gets the
    limit under test only once w waits, for the reads after w's. The limit is
    long next to the 0.3 s the test watches the second batch wait: a consumer
    descheduled for a moment after that still lets the second batch in long
    before it could give up, so it is the third batch that gives up.
    """
    limit = 3.0
    second = 0.3  # the second batch waits at least this long
    monkeypatch.setattr(_resume, "STALL_AFTER", 60.0)  # for x and w
    monkeypatch.setattr(feed_module, "CHUNK_ENTRIES", 3)
    x = [at(0, "x0"), at(1, "x1")]
    w = [at(1.5, "w")]
    # One line a packet, about 2.9 KB each (a long tag): three fill one batch.
    r = [at(2 + n / 10, f"r{n}", tag="T" * 2800) for n in range(12)]
    c = [at(4, "c0"), at(5, "c1")]
    last = 2 + 11 / 10  # the time of r11, the last line read
    one_read = sum(len(packet(1, line)) for line in r)
    start = len(packet(1, b"".join(x))) + len(packet(1, w[0]))
    received = received_sizes(mode, monkeypatch, whole=one_read, start=start)
    puts = recorded_puts(monkeypatch)
    steps: list = [
        ("stdout", b"".join(x)),
        Wait("full"),
        ("stdout", w[0]),
        Wait("w"),
        *[("stdout", line) for line in r],
        Wait("blocked", live=True),
    ]
    api_level(server, "a", b"24\n")
    server.add_sequence(
        "logcat",
        # coalesce: the packets between two waiting points go out in one write
        ShellScript(steps=steps, coalesce=True),
        # The device no longer has the read: it reaches the client only through
        # the first connection. The -T value shows that r11 counted as read.
        staying(Omit(b"".join(r)), ("stdout", b"".join(c)), t=expect_t(last)),
    )
    s = begin(server, mode, buffer_lines=2)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 2)  # x fills the queue
    server.release("full")
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 0)  # w waits
    s._core.units[0].stall_after = limit  # for the read under test
    server.release("w")
    assert server.wait_reached("blocked")  # the read was written
    wait_until(lambda: unread_bytes(mode, s) >= one_read)
    items = iter(s.items())
    got: list[LogEntry | Gap | DeviceFailed] = []
    with kill_if_hung(s):
        # Taking x lets w in; the reader receives the read, its first batch
        # goes in at once (the queue was below its cap), the second waits.
        got.append(next(items))
        wait_until(lambda: outbox.pending_lines == 1 + 3)
        mark = outbox.backpressure()["a"]
        wait_until(lambda: outbox.backpressure()["a"] > mark + second)
        # Taking w and the first batch lets the second in; nothing more is
        # taken until the third batch gives up with what the read had left.
        got += [next(items) for _ in range(3)]
        wait_until(lambda: any(put.result is _outbox.STALLED for put in puts))
        for item in items:  # the rest of the read, the gap and c
            got.append(item)
            if isinstance(item, LogEntry) and item.message == "c1":
                break
        s.stop()
        s.join(GUARD)
    check_one_limit(puts, [messages(r[n : n + 3]) for n in (0, 3, 6)], limit, second)
    assert [put.limit for put in puts if put.lines == ["w"]] == [60.0]
    assert one_read in received  # the twelve packets came in one read
    assert shape(got) == [*messages(x + w + r), "ring_rotated/stalled", *messages(c)]
    gap = got[len(x + w + r)]
    assert isinstance(gap, Gap)
    assert gap.start_at == BASE + timedelta(seconds=last) - feed_module.OVERLAP
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps) == (1, 1)


def test_an_exit_status_in_the_read_the_reader_gave_up_on_ends_the_device(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """logcat failed in the very read whose lines found the queue full: the
    reader still closes the connection and queues the read, but the end is the
    command's failure, which ``reconnect=0`` does not retry, not a stall.

    The read is one network read: B and the exit packet go out in one write
    while the reader waits for room for w, and w gets in only once both
    reached the reader (`whole_read` keeps them in one blocking receive). w's
    wait has a long limit, so the setup takes no part
    of the one under test; B's read gets the short one.
    """
    monkeypatch.setattr(_resume, "STALL_AFTER", 60.0)
    x = [at(3, "x0")]  # fills the queue of one line
    w = [at(3.5, "w")]
    one_read = len(packet(1, b"".join(B))) + len(packet(3, b"\x02"))
    start = len(packet(1, x[0])) + len(packet(1, w[0]))
    received = received_sizes(mode, monkeypatch, whole=one_read, start=start)
    puts = recorded_puts(monkeypatch)
    api_level(server, "a", b"24\n")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[
                ("stdout", x[0]),
                Wait("full"),
                ("stdout", w[0]),
                Wait("w"),
                ("stdout", b"".join(B)),
            ],
            exit_status=2,
            coalesce=True,  # B and the exit packet in one write
        ),
    )
    s = begin(server, mode, buffer_lines=1, reconnect=0.0)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 1)  # x fills the queue
    server.release("full")
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 0)  # w waits
    server.release("w")
    closed_by_the_reader(server, 0)  # the fake wrote B and the exit packet
    wait_until(lambda: unread_bytes(mode, s) >= one_read)
    s._core.units[0].stall_after = STALL  # for B's read
    items = iter(s.items())
    got: list[LogEntry | Gap | DeviceFailed] = []
    error: LogprobeError | None = None
    with kill_if_hung(s):
        got.append(next(items))  # x: lets w in; B then waits past the limit
        wait_until(lambda: any(put.result is _outbox.STALLED for put in puts))
        try:
            got.extend(items)
        except LogprobeError as raised:
            error = raised
    assert one_read in received  # B and the exit packet came in one read
    assert [put.lines for put in puts if put.result is _outbox.STALLED] == [messages(B)]
    assert shape(got) == messages(x + w + B)  # the read was still queued
    assert error is not None
    assert error.code == "logcat_failed"
    summary = s.summary.devices[0]
    assert summary.error is error
    assert (summary.reconnects, summary.gaps) == (0, 0)
    assert len(records(server, "logcat")) == 1


def half_empty_waits(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Count every wait for a half-empty queue from now on, by either reader."""
    calls: list[int] = []
    wait = _outbox.Outbox.wait_half_empty
    await_ = _aoutbox.AsyncOutbox.wait_half_empty

    def counted(self: Any, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        calls.append(1)
        return wait(self, *args, **kwargs)

    async def acounted(self: Any, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        calls.append(1)
        return await await_(self, *args, **kwargs)

    monkeypatch.setattr(_outbox.Outbox, "wait_half_empty", counted)
    monkeypatch.setattr(_aoutbox.AsyncOutbox, "wait_half_empty", acounted)
    return calls


class LongRead(NamedTuple):
    """What `long_read_with_an_exit_status` saw."""

    s: StreamLike
    got: list[LogEntry | Gap | DeviceFailed]
    error: LogprobeError | None
    stalled: list[list[str]]  # the lines of the puts that gave up
    halves: list[int]  # one entry per wait for a half-empty queue
    in_one_read: bool  # the whole read reached the reader in one network read


AFTER_LONG = [at(6, "c0"), at(7, "c1")]


def long_read_with_an_exit_status(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    status: int,
    stderr: bytes,
) -> LongRead:
    """Let the reader give up on a read of `LONG`, ``stderr`` and ``status``.

    The read is one network read: the lines, stderr and the exit packet go out
    in one write while the reader waits for room for w, and w gets in only
    once all of it reached the reader (`whole_read` keeps it in one blocking
    receive). w's wait has a long limit; the read
    gets the short one. With exit status 1 a resumed connection sends
    `AFTER_LONG`; the device no longer has the read. The consumer takes x,
    waits until a put gave up, then takes the rest and stops after c1.
    """
    monkeypatch.setattr(_resume, "STALL_AFTER", 60.0)
    x = [at(3, "x0")]  # fills the queue of one line
    w = [at(3.5, "w")]
    one_read = sum(len(packet(1, line)) for line in LONG) + len(packet(3, b"\x02"))
    if stderr:
        one_read += len(packet(2, stderr))
    start = len(packet(1, x[0])) + len(packet(1, w[0]))
    received = received_sizes(mode, monkeypatch, whole=one_read, start=start)
    puts = recorded_puts(monkeypatch)
    halves = half_empty_waits(monkeypatch)
    steps: list = [
        ("stdout", x[0]),
        Wait("full"),
        ("stdout", w[0]),
        Wait("w"),
        *[("stdout", line) for line in LONG],
    ]
    if stderr:
        steps.append(("stderr", stderr))
    # coalesce: the lines, stderr and the exit packet go out in one write
    scripts = [ShellScript(steps=steps, exit_status=status, coalesce=True)]
    if status == 1:
        last = 4 + 8 / 10  # the time of b8, the last line read
        scripts.append(
            staying(
                Omit(b"".join(LONG)),
                ("stdout", b"".join(AFTER_LONG)),
                t=expect_t(last),
            )
        )
    api_level(server, "a", b"24\n")
    server.add_sequence("logcat", *scripts)
    s = begin(server, mode, buffer_lines=1, reconnect=0.0)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 1)  # x fills the queue
    server.release("full")
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 0)  # w waits
    server.release("w")
    closed_by_the_reader(server, 0)  # the fake wrote the whole read
    wait_until(lambda: unread_bytes(mode, s) >= one_read)
    unit = s._core.units[0]
    long_limit = unit.stall_after  # the setup's long limit
    unit.stall_after = STALL  # for the read under test
    items = iter(s.items())
    got: list[LogEntry | Gap | DeviceFailed] = []
    error: LogprobeError | None = None
    with kill_if_hung(s):
        got.append(next(items))  # x: lets w in; the read then waits past the limit
        wait_until(lambda: any(put.result is _outbox.STALLED for put in puts))
        # Only that read is under test: a slow drain after it must not stall again.
        unit.stall_after = long_limit
        try:
            for item in items:
                got.append(item)
                if isinstance(item, LogEntry) and item.message == "c1":
                    s.stop()
            s.join(GUARD)
        except LogprobeError as raised:
            error = raised
    stalled = [put.lines for put in puts if put.result is _outbox.STALLED]
    return LongRead(s, got, error, stalled, halves, one_read in received)


@pytest.mark.parametrize("end", ["failed", "released"])
def test_an_exit_status_after_the_batch_that_gave_up_still_ends_the_connection(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    end: str,
) -> None:
    """The read the reader gave up on is several batches long and its exit
    packet comes last: the asyncio reader gives up on the first batch and
    finds the exit status only among the events it queues after the stall.
    The exit status still names the end, not the stall.

    Exit status 2 is a logcat failure, which ``reconnect=0`` does not retry.
    Exit status 1 with logd's EOF message is a released reader: the reader
    reconnects at once, without waiting for a half-empty queue and without the
    stall warning, and the gap carries the cause ``released``.
    """
    x_w = ["x0", "w"]
    if end == "failed":
        status, stderr = 2, b""
    else:
        status, stderr = 1, b"read: unexpected EOF!\n"
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        seen = long_read_with_an_exit_status(server, mode, monkeypatch, status, stderr)
    assert seen.in_one_read
    # The asyncio reader gave up on the first batch, so it took the exit packet
    # after the stall; the blocking reader puts the receive's lines in one chunk.
    first = messages(LONG[:3] if mode.is_async else LONG)
    assert seen.stalled == [first]
    assert seen.halves == []  # an exit status ends no connection as a stall
    assert not [r for r in caplog.records if CLOSED in r.getMessage()]
    summary = seen.s.summary.devices[0]
    if end == "failed":
        assert shape(seen.got) == [*x_w, *messages(LONG)]  # every line once
        assert seen.error is not None
        assert seen.error.code == "logcat_failed"
        assert seen.error.details["exit_status"] == 2
        assert summary.error is seen.error
        assert (summary.reconnects, summary.gaps) == (0, 0)
        assert len(records(server, "logcat")) == 1
    else:
        assert seen.error is None
        cause = "ring_rotated/released"
        assert shape(seen.got) == [*x_w, *messages(LONG), cause, *messages(AFTER_LONG)]
        assert (summary.reconnects, summary.gaps) == (1, 1)
        assert len(records(server, "logcat")) == 2


@pytest.mark.parametrize("detect_skips", [False, True])
def test_a_stop_while_one_network_read_is_queued_delivers_the_whole_read(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    *,
    detect_skips: bool,
) -> None:
    """A plain stop that comes while the reader waits for room for the first
    part of one network read still delivers every complete line of that read,
    without a gap, and nothing the device sent after it.

    The asyncio reader feeds `LONG` in three batches of about 8 KiB, the
    blocking reader in one piece; the stop comes while the first of them waits
    for room. The read is one network read: its packets go out in one write
    while the reader waits for room for w, and w gets in only once all of it
    reached the reader (`whole_read` keeps it in one blocking receive). A line
    the device sends after that read reaches the
    client before the stop, but the reader must not read it. With the flag the
    limit is long, so no put gives up.
    """
    monkeypatch.setattr(_resume, "STALL_AFTER", 60.0)
    x = [at(3, "x0")]  # fills the queue of one line
    w = [at(3.5, "w")]
    late = at(6, "late")
    one_read = sum(len(packet(1, line)) for line in LONG)
    start = len(packet(1, x[0])) + len(packet(1, w[0]))
    received = received_sizes(mode, monkeypatch, whole=one_read, start=start)
    puts = recorded_puts(monkeypatch)
    steps: list = [
        ("stdout", x[0]),
        Wait("full"),
        ("stdout", w[0]),
        Wait("w"),
        *[("stdout", line) for line in LONG],
        Wait("late"),
        ("stdout", late),
        Wait("blocked", live=True),
    ]
    if detect_skips:
        api_level(server, "a", b"24\n")
    # coalesce: the packets of LONG go out in one write
    server.add_sequence("logcat", ShellScript(steps=steps, coalesce=True))
    s = begin(server, mode, detect_skips=detect_skips, buffer_lines=1)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 1)  # x fills the queue
    server.release("full")
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 0)  # w waits
    server.release("w")
    assert server.wait_reached("late")  # the read was written
    wait_until(lambda: unread_bytes(mode, s) >= one_read)
    items = iter(s.items())
    got: list[LogEntry | Gap | DeviceFailed] = []
    with kill_if_hung(s):
        got.append(next(items))  # x: lets w in; the reader then takes the read
        # w is queued and the first part of the read waits for room.
        wait_until(lambda: outbox.pending_lines == 1 and outbox.waiting == 1)
        server.release("late")
        assert server.wait_reached("blocked")
        wait_until(lambda: unread_bytes(mode, s) >= len(packet(1, late)))
        read = list(received)
        s.stop()
        got.extend(items)
        s.join(GUARD)
    assert received == read  # nothing was read after the stop
    assert one_read in received  # the packets of LONG came in one read
    assert first_puts(puts, "b0") == [messages(LONG[:3] if mode.is_async else LONG)]
    assert shape(got) == ["x0", "w", *messages(LONG)]  # no gap, no late
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps) == (0, 0)
    assert len(records(server, "logcat")) == 1


def first_puts(puts: list[Put], first: str) -> list[list[str]]:
    """The lines of the puts whose chunk starts with the line ``first``.

    A put that a flush request interrupted is left out (the same chunk is put
    again). The asyncio reader puts the first batch of a long read on its own
    (it feeds a network read in batches of about 8 KiB), the blocking reader
    the whole receive. A test that needs the read cut in batches checks this.
    """
    return [
        put.lines for put in puts if put.lines[:1] == [first] and put.result is not None
    ]


def chunk_messages(chunks: list[Any]) -> list[str]:
    """The messages of the lines in ``chunks`` (what the feeder returned)."""
    return [
        entry.message
        for chunk in chunks
        for segment in chunk.segments
        if isinstance(segment, list)
        for entry in segment
    ]


def after_queueing(
    monkeypatch: pytest.MonkeyPatch, first: str, action: Callable[[], object]
) -> None:
    """Run ``action`` on the reader once it queued the chunks that hold ``first``.

    It runs once, between the reader's queueing and its next look at the
    flags and the markers: on the asyncio reader that is where a call another
    thread handed to the loop takes effect when the reader is between two
    batches of one network read.
    """
    done: list[bool] = []
    queue_read = _stream._queue_read
    aqueue_read = _astream._queue_read

    def fire(chunks: list[Any]) -> None:
        if not done and first in chunk_messages(chunks):
            done.append(True)
            action()

    def hooked(core: Any, unit: Any, run: Any, chunks: Any, received: Any) -> None:  # noqa: ANN401
        queue_read(core, unit, run, chunks, received)
        fire(chunks)

    async def ahooked(core: Any, unit: Any, run: Any, chunks: Any, batch: Any) -> None:  # noqa: ANN401
        await aqueue_read(core, unit, run, chunks, batch)
        fire(chunks)

    patch_stream(monkeypatch, "_queue_read", hooked)
    patch_astream(monkeypatch, "_queue_read", ahooked)


def slow_marker_write(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    """Make writing a flush marker take ``seconds`` longer, on either reader."""
    write = _stream._write_marker
    awrite = _astream._write_marker

    def slow(core: Any, unit: Any, step: Any) -> None:  # noqa: ANN401
        write(core, unit, step)
        time.sleep(seconds)

    async def aslow(core: Any, unit: Any, step: Any) -> None:  # noqa: ANN401
        await awrite(core, unit, step)
        await asyncio.sleep(seconds)

    patch_stream(monkeypatch, "_write_marker", slow)
    patch_astream(monkeypatch, "_write_marker", aslow)


def send_late(server: FakeAdbServer, mode: Mode, s: StreamLike) -> bytes:
    """Send one more line; return once it reached the reader, which has not read it."""
    late = at(6, "late")
    assert server.inject(late) == 1
    wait_until(lambda: unread_bytes(mode, s) >= len(packet(1, late)))
    return late


def test_a_stop_while_a_flush_marker_is_written_between_batches_delivers_the_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A plain stop that comes while the reader writes the flush marker, with
    batches of the last network read not fed yet, still delivers every line of
    that read, without a gap, and reads nothing more; the flush is cancelled.

    The flush request reaches the reader right after it queued the first part
    of the read, so the asyncio reader writes the marker before it feeds the
    next batch (the blocking reader has queued the whole receive by then). The
    marker command waits until the stop.
    """
    received = received_sizes(
        mode, monkeypatch, whole=long_read_size(), start=LONG_READ_START
    )
    puts = recorded_puts(monkeypatch)
    server.add_sequence("log -t", ShellScript(steps=[Wait("marker")]))
    s, one_read = held_long_read(server, mode)
    after_queueing(monkeypatch, "b0", lambda: s.stop(flush=60))
    items = iter(s.items())
    got: list[LogEntry | Gap | DeviceFailed] = []
    with kill_if_hung(s):
        got += [next(items), next(items)]  # x, then w: the read's first part goes in
        assert server.wait_reached("marker")  # the reader writes the marker
        send_late(server, mode, s)
        read = list(received)
        s.stop()
        got.extend(items)
        s.join(GUARD)
    server.release("marker")
    assert received == read  # nothing was read after the stop
    assert one_read in received  # the packets of LONG came in one read
    assert first_puts(puts, "b0") == [messages(LONG[:3] if mode.is_async else LONG)]
    assert shape(got) == ["x0", "w", *messages(LONG)]  # no gap, no late
    summary = s.summary.devices[0]
    assert summary.flush == "cancelled"
    assert (summary.reconnects, summary.gaps) == (0, 0)
    assert len(records(server, "logcat")) == 1


@pytest.mark.parametrize("end", ["failed", "timed_out"])
def test_a_flush_that_ends_between_batches_of_one_read_delivers_the_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch, end: str
) -> None:
    """A flush that ends while the first part of one network read waits for
    room still delivers every line of that read, without a gap, and the
    reader reads nothing more: the asyncio reader looks at the flush again
    before it feeds the next batch, the blocking reader after the whole
    receive.

    The request interrupts that wait, so the reader writes the marker at once.
    ``failed``: the marker command exits with status 1. ``timed_out``: the
    marker is written (it never comes back), but the write takes longer than
    the budget, so the budget is used up when the reader looks again.
    """
    received = received_sizes(
        mode, monkeypatch, whole=long_read_size(), start=LONG_READ_START
    )
    puts = recorded_puts(monkeypatch)
    if end == "failed":
        server.answer("log -t", exit_status=1)
        budget = 60.0
    else:
        budget = 0.2
        slow_marker_write(monkeypatch, 0.3)
    s, one_read = held_long_read(server, mode)
    outbox = s._core.outbox
    items = iter(s.items())
    got: list[LogEntry | Gap | DeviceFailed] = []
    with kill_if_hung(s):
        got.append(next(items))  # x: w goes in, the read's first part waits
        wait_until(lambda: outbox.pending_lines == 1 and outbox.waiting == 1)
        send_late(server, mode, s)
        read = list(received)
        s.stop(flush=budget)
        got.extend(items)  # the stream ends by itself
        s.join(GUARD)
    assert received == read  # nothing was read after the request
    assert one_read in received
    assert first_puts(puts, "b0") == [messages(LONG[:3] if mode.is_async else LONG)]
    assert shape(got) == ["x0", "w", *messages(LONG)]  # no gap, no late
    summary = s.summary.devices[0]
    assert summary.flush == end
    assert (summary.reconnects, summary.gaps) == (0, 0)
    assert summary.error is None
    assert len(records(server, "logcat")) == 1


def after_gathering(
    monkeypatch: pytest.MonkeyPatch, line: bytes, action: Callable[[], object]
) -> None:
    """Run ``action`` once the asyncio reader gathered a batch starting with ``line``.

    That is where a call another thread handed to the loop takes effect when
    the reader is between two batches of one network read.
    """
    gather = _astream.gather
    done: list[bool] = []

    async def hooked(stream: Any, limit: float | None) -> Any:  # noqa: ANN401
        batch = await gather(stream, limit)
        if not done and batch.out[:1] == [line]:
            done.append(True)
            action()
        return batch

    patch_astream(monkeypatch, "gather", hooked)


@pytest.mark.parametrize("when", ["waiting", "stalled", "between"])
def test_a_kill_still_raises_a_protocol_error_in_the_read_the_reader_took(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch, when: str
) -> None:
    """A kill drops the rest of the read, but an empty exit packet at its end
    still ends the stream with ``adb_error``: the blocking reader decodes its
    whole receive before it looks at the flag, and the asyncio reader has
    decoded the error behind the batches it has not fed.

    ``waiting``: the kill comes while the read's first part waits for room.
    ``stalled``: that part gave up first and waits again, without a limit.
    ``between``: the first part went in; the asyncio reader has just gathered
    the next batch, the blocking reader has queued the whole receive.
    """
    received = received_sizes(
        mode,
        monkeypatch,
        whole=long_read_size([("exit", b"")]),
        start=LONG_READ_START,
    )
    puts = recorded_puts(monkeypatch)
    if when == "stalled":
        monkeypatch.setattr(_resume, "STALL_AFTER", 60.0)  # for x and w
    s, one_read = held_long_read(
        server, mode, end=[("exit", b"")], detect_skips=when == "stalled"
    )
    outbox = s._core.outbox
    if when == "stalled":
        s._core.units[0].stall_after = STALL  # for the read
    elif when == "between":
        if mode.is_async:
            after_gathering(monkeypatch, LONG[3], s.kill)
        else:
            after_queueing(monkeypatch, "b0", s.kill)
    items = iter(s.items())
    with kill_if_hung(s):
        assert shape([next(items)]) == ["x0"]  # w goes in, the read's first part waits
        if when == "between":
            assert shape([next(items)]) == ["w"]  # the first part goes in
        else:
            if when == "stalled":
                wait_until(lambda: any(put.result is _outbox.STALLED for put in puts))
            wait_until(lambda: outbox.pending_lines == 1 and outbox.waiting == 1)
            s.kill()
        with pytest.raises(LogprobeError) as info:
            s.join(GUARD)
    assert one_read in received  # the read and the exit packet came in one read
    first = [messages(LONG[:3] if mode.is_async else LONG)]
    assert first_puts(puts, "b0") == first * (2 if when == "stalled" else 1)
    stalled = [put.lines for put in puts if put.result is _outbox.STALLED]
    assert stalled == (first if when == "stalled" else [])
    assert info.value.code == "adb_error"
    assert "empty exit packet" in str(info.value)
    assert s.summary.devices[0].error is info.value
    # Only x, w and the part that went in were fed; the rest was not.
    assert s.summary.devices[0].lines == 2 + len(first[0])
    assert outbox.pending_lines == 0  # the kill dropped what was queued


@pytest.mark.parametrize("mode", ["async"], indirect=True)
def test_a_kill_right_after_a_batch_with_an_empty_exit_packet_still_raises_it(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The asyncio reader gathers a line and an empty exit packet in one
    batch, and the stream is killed right after: the batch is dropped, but the
    stream still ends with ``adb_error``.

    The blocking reader decodes a receive only when it has not seen the kill
    yet, so it has no such case.
    """
    line = at(3, "x0")
    steps: list = [("stdout", line), ("exit", b"")]
    # coalesce: the line and the exit packet go out in one write
    server.add_sequence(
        "logcat", ShellScript(steps=steps, exit_status=None, coalesce=True)
    )
    one_read = len(packet(1, line)) + len(packet(3, b""))
    received = received_sizes(mode, monkeypatch)
    first_read_waits_for(monkeypatch, mode, one_read)
    s = mode.stream(attach(server, "a"), reconnect=60.0)
    after_gathering(monkeypatch, line, s.kill)
    s.start()
    with kill_if_hung(s), pytest.raises(LogprobeError) as info:
        s.join(GUARD)
    assert received == [one_read]  # one read
    assert info.value.code == "adb_error"
    assert "empty exit packet" in str(info.value)
    summary = s.summary.devices[0]
    assert summary.error is info.value
    assert summary.lines == 0  # the batch was dropped
    assert s._core.outbox.pending_lines == 0
