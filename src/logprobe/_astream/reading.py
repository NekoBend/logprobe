"""One network read: gather, decode, judge and queue the entries in batches."""

from __future__ import annotations

import asyncio
from time import monotonic, perf_counter
from typing import TYPE_CHECKING

from .. import _adb
from .._adb import TICK
from .._errors import LogprobeError
from .._marks import Phase
from .._outbox import STALLED
from .._stream import (
    _feed_output,
    _idle_ended,
    _receive_limit,
    _report_read,
    _routed,
    _Unit,
    _went_idle,
)
from .commands import _marking
from .listing import _judged, _tend_listing
from .state import _BATCH_BYTES

if TYPE_CHECKING:
    from collections.abc import Iterable

    from .._aadb import AsyncShellStream
    from .._adb import ShellEvent
    from .._feed import Chunk, Segment
    from .state import _ACore, _ARun, _AUnit


# -- reading ---------------------------------------------------------------------


class Batch:
    """The output events one wait for the device brought, ready to be fed."""

    __slots__ = ("broken", "ended", "err", "out", "size")

    def __init__(self) -> None:
        self.out: list[bytes] = []
        self.err: list[bytes] = []
        self.size = 0
        self.ended = False  # the connection ended (the exit status is known)
        self.broken: LogprobeError | None = None  # the protocol broke after them

    def add(self, event: ShellEvent) -> None:
        kind, data = event
        (self.out if kind == "stdout" else self.err).append(data)
        self.size += len(data)

    def __bool__(self) -> bool:
        return bool(self.out or self.err)


async def gather(stream: AsyncShellStream, limit: float | None) -> Batch:
    """Wait up to ``limit`` seconds for output, then take all that is ready.

    With ``limit`` None the wait has no limit of its own; a per-read limit set
    with ``stream.set_timeout`` that runs out ends it too, with nothing taken.

    What arrived of a packet is taken at once, as the blocking reader sees it.

    The first event may take the whole time; after it only what the stream has
    decoded already is taken, never a new network read. So a batch holds the
    output of one network read at most, all of which arrived at the same time
    (``stream.received_at``, after a batch that started a new read). The
    reader then feeds the whole batch in one piece, as the blocking reader
    does with one receive.

    A read that needs a new network read after a stop ends the batch too (see
    `AsyncShellStream.set_cancelled`), even when the last network read
    brought only part of a packet.
    """
    batch = Batch()
    try:
        async with asyncio.timeout(limit):
            while batch.size < _BATCH_BYTES:
                if batch and stream.needs_read():
                    break
                event = await stream.read_part()
                if event is None:
                    batch.ended = True
                    break
                batch.add(event)
    except (TimeoutError, _adb.Cancelled):
        pass  # nothing more is ready, or the stream stopped
    except LogprobeError as broken:
        batch.broken = broken
    return batch


async def _report_parts(
    core: _ACore, unit: _AUnit, chunks: list[Chunk], received: float
) -> list[tuple[list[Segment], int]]:
    """With a ``Crash(report=True)`` term and the attributor: one read, all of it.

    See the blocking `_report_parts`.
    """
    judged: list[Segment] = []
    charge = 0
    for segments, part_charge in _routed(unit, chunks):
        charge += part_charge
        judged.extend(await _judged(core, unit, segments, received))
    if core.outbox.killed:
        return []
    return _report_read(unit, judged, charge)


async def _queue_read(
    core: _ACore, unit: _AUnit, run: _ARun, chunks: list[Chunk], batch: Batch | None
) -> None:
    """Queue what one read yielded (see the blocking `_queue_read`).

    ``batch`` is the batch the chunks were fed from; None for chunks that no
    read brought (the feeder's end of a resume check).

    The batches the stream decoded from one network read belong to one read,
    as one receive does on the blocking stream: they share what is left of the
    stall limit and of the read's wait for a package list, counted from when
    that read returned, and only a new read starts both again. A batch holds
    output of a new read exactly when it has more events than the stream had
    decoded after the batch before; chunks that come from no batch (``batch``
    None) count as a new read that arrived now.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    if batch is None:
        run.received = perf_counter()
        run.left = unit.stall_after
    elif len(batch.out) + len(batch.err) > run.decoded:
        run.received = run.stream.received_at
        run.left = unit.stall_after
    run.decoded = run.stream.decoded()
    if unit.stall_after is None:
        await _enqueue(core, unit, chunks, run.received)
    else:
        await _enqueue_limited(core, unit, run, chunks)


async def _enqueue(
    core: _ACore, unit: _AUnit, chunks: list[Chunk], received: float
) -> None:
    """Queue the chunks' segments that the device's markers let through.

    A put that has to wait for room is interrupted by a flush request, as in the
    blocking reader: the marker is written first, and the same chunk is put
    again. ``received`` is when the read the chunks came from was received
    (``perf_counter``).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    outbox = core.outbox
    attributor = unit.attributor
    judging = attributor is not None
    pieces: Iterable[tuple[list[Segment], int]] = _routed(unit, chunks)
    if attributor is not None and attributor.reporting:
        judging = False  # judged already
        pieces = await _report_parts(core, unit, chunks, received)
    for segments, charge in pieces:
        if judging:
            segments = await _judged(core, unit, segments, received)
            if not segments:
                continue
        waited = await outbox.put(segments, charge, unit.serial, interruptible=True)
        if waited is None:
            await _marking(core, unit)
            await outbox.put(segments, charge, unit.serial)


async def _enqueue_limited(
    core: _ACore, unit: _AUnit, run: _ARun, chunks: list[Chunk]
) -> None:
    """The blocking `_enqueue_limited`: close the connection after waiting too long.

    The limit holds for the waits since the stream last received output from
    the device, as on the blocking stream, not for each batch: ``run.left`` is
    what the read's earlier batches left of it (see `_queue_read`). After a
    stall the reader queues the rest of the read too (`_queue_decoded`).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    outbox = core.outbox
    serial = unit.serial
    left = run.left
    attributor = unit.attributor
    judging = attributor is not None
    pieces: Iterable[tuple[list[Segment], int]] = _routed(unit, chunks)
    if attributor is not None and attributor.reporting:
        judging = False  # judged already
        pieces = await _report_parts(core, unit, chunks, run.received)
    for segments, charge in pieces:
        if judging:
            segments = await _judged(core, unit, segments, run.received)
            if not segments:
                continue
        began = perf_counter()
        waited = await outbox.put(
            segments, charge, serial, interruptible=True, limit=left
        )
        if waited is None:
            if left is not None:
                left -= perf_counter() - began
            await _marking(core, unit)
            waited = await outbox.put(segments, charge, serial, limit=left)
        if waited is STALLED:
            run.stall()
            left = None
            await outbox.put(segments, charge, serial)
        elif left is not None:
            left -= waited
    run.left = left


async def _queue_decoded(core: _ACore, unit: _AUnit, run: _ARun) -> None:
    """The reader leaves the connection: close, then feed and queue what it decoded.

    Closing first means nothing more is read from the device (after a stall the
    reader closed the connection already, so logd no longer holds lines back).
    The events of the last network read that no batch took yet are still in
    the stream, and closing does not drop them. They go in without a limit,
    like the rest of a receive on the blocking stream, so the feeder counts
    their lines and a resume starts after them. What the device sent after
    that read is not delivered, as on the blocking stream.

    Raises:
        LogprobeError: The shell protocol broke after those events (they were
            queued first).
    """
    stream = run.stream
    stream.close()
    rest = Batch()
    try:
        # The stream is closed: this takes what it holds and never waits.
        while (event := await stream.read_part()) is not None:
            rest.add(event)
    except LogprobeError as error:
        run.broken = error
    if rest or run.unfed:
        err = b"".join(rest.err)
        out = bytes(run.unfed) + b"".join(rest.out)
        # Output of a newer network read than the last one queued: unfed
        # batches (never queued: a Crash(report=True) term feeds a read
        # whole), or more events than were decoded after the last queued
        # batch (as in `_queue_read`). That read's time starts a new read, for
        # the wait for a package list and its count.
        if run.unfed or len(rest.out) + len(rest.err) > run.decoded:
            run.received = stream.received_at
        run.unfed.clear()
        await _enqueue(core, unit, _feed_output(unit, run, err, out), run.received)
    run.exit_status = stream.exit_status
    if run.broken is not None:
        raise run.broken


async def _discard_decoded(run: _ARun, broken: LogprobeError | None = None) -> None:
    """After a kill: close, and drop what the stream decoded.

    A protocol error among those events is still raised; ``broken`` is one
    the last batch found already. (The blocking reader raises such an error
    only from a receive it decoded before it saw the kill.)

    Raises:
        LogprobeError: The shell protocol broke in what the reader took.
    """
    stream = run.stream
    stream.close()
    run.unfed.clear()
    try:
        # The stream is closed: this takes what it holds and never waits.
        while await stream.read_part() is not None:
            pass
    except LogprobeError as error:
        broken = error
    if broken is not None:
        raise broken


async def _end_read(core: _ACore, unit: _AUnit, run: _ARun) -> None:
    """The reader leaves the connection: queue what it decoded, or drop it on a kill.

    Raises:
        LogprobeError: The shell protocol broke in what the reader took.
    """
    if core.outbox.killed:
        await _discard_decoded(run)
    else:
        await _queue_decoded(core, unit, run)


async def _take_decoded(stream: AsyncShellStream) -> Batch:
    """The next batch of what the stream decoded already; it reads nothing new."""
    batch = Batch()
    while batch.size < _BATCH_BYTES and stream.decoded():
        event = await stream.read_part()
        if event is None:  # not reached: decoded events come back first
            break
        batch.add(event)
    return batch


async def _read(core: _ACore, unit: _AUnit, run: _ARun) -> None:
    """Read one connection until it ends, the stream stops or the flush ends.

    The loop of the blocking ``_read``: look at the markers, wait for output (at
    most ``TICK`` seconds), look at the flags, feed the stdout bytes to the
    feeder and queue what it returns. While a resume check is pending, every
    wait that brings no data counts toward its idle time.

    The blocking reader handles a whole receive before it looks at the flags
    and the markers again; this one feeds a network read in batches. So
    whenever it leaves the connection for a reason other than a kill (a stop,
    a stall, a flush that ended), it first queues the batches of the last
    network read that it did not feed yet, and reads nothing more
    (`_queue_decoded`); a kill drops them (`_discard_decoded`). A start marker
    that is late fails the stream only once those batches are fed, since one
    of them may hold the marker, and not when the read ended with an exit
    status: the connection then ends as on the blocking reader. After a stop
    no new read starts.

    Raises:
        LogprobeError: The shell protocol broke (the output before it was
            queued), or the start marker did not come back in time.
    """
    outbox = core.outbox
    stream = run.stream
    while True:
        limit: float | None = TICK
        late = False
        try:
            limit = await _before_read(core, unit, run)
        except LogprobeError as error:  # the start marker is late
            if not stream.decoded():
                await _end_late(core, unit, run, error)
                return
            late = True  # the rest of the last network read comes first
        # None: the stream stopped or the flush ended; a stop may also have
        # come after the last look. Either way no new read starts.
        if limit is None or outbox.stopping:
            await _end_read(core, unit, run)
            return
        limit = _receive_limit(unit, run, limit)
        began = monotonic()
        seen = stream.received_at
        batch = await (_take_decoded(stream) if late else gather(stream, limit))
        arrived, waited = _silence(stream, seen, began, None if late else limit)
        run.broken = batch.broken
        await asyncio.sleep(0)  # a fast device must not starve the other tasks
        if batch or arrived:
            _note_data(run)
        if not batch and not batch.ended and batch.broken is None:
            late = await _after_quiet(core, unit, run, waited)
            if late is None:
                return
            if not late and not late.ended and late.broken is None:
                continue  # still quiet, or only bytes that complete no output
            batch = late
        if outbox.killed:
            # Drop the batch and the rest, but still raise a protocol error.
            await _discard_decoded(run, batch.broken)
            return
        await _feed_batch(core, unit, run, batch)
        if batch.ended:  # whatever follows the exit packet was ignored
            run.exit_status = stream.exit_status
            return
        if batch.broken is not None:  # the output before it was queued already
            raise batch.broken
        if run.stalled or outbox.stopping:
            await _end_read(core, unit, run)
            return


async def _feed_batch(core: _ACore, unit: _AUnit, run: _ARun, batch: Batch) -> None:
    """Feed one batch and queue what it yields.

    With a ``Crash(report=True)`` term a network read is fed whole, as the
    blocking reader feeds a receive: the stdout of a batch that more batches
    of the same read follow (the stream has decoded more, and the connection
    goes on) waits for the read's last batch. Each feed is one read for the
    crash reports and their charges (see `Feeder`).
    """
    err = b"".join(batch.err)
    out = b"".join(batch.out)
    if unit.feeder.reporting:
        ends = batch.ended or batch.broken is not None or not run.stream.decoded()
        if not ends:
            run.tail.feed(err)
            if out and run.output_since is None:
                run.output_since = monotonic()
            run.unfed += out
            return
        if run.unfed:
            out = bytes(run.unfed) + out
            run.unfed.clear()
    chunks = _feed_output(unit, run, err, out)
    await _queue_read(core, unit, run, chunks, batch)


async def _after_quiet(
    core: _ACore, unit: _AUnit, run: _ARun, waited: float
) -> Batch | None:
    """`_quiet`, then what to go on with: None to leave, else a batch to feed.

    An empty batch: read on. When ``idle_timeout`` ran out, a loop that ran
    late may have taken bytes or an end in with the deadline: they come first,
    and the connection is not idle after all (``run.idle`` is cleared).
    """
    stream = run.stream
    if not await _quiet(core, unit, run, waited):
        return Batch()
    if not run.idle:
        return None  # a stop, or a stall while the check's gap was queued
    seen = stream.received_at
    batch = await gather(stream, 0)
    if stream.received_at == seen and not batch.ended and batch.broken is None:
        return None
    run.idle = False
    run.broken = batch.broken
    _note_data(run)
    return batch


def _silence(
    stream: AsyncShellStream, seen: float, began: float, asked: float | None
) -> tuple[bool, float]:
    """Whether bytes arrived during a wait, and the silence it counts as.

    Bytes that complete no output (an empty packet, a header alone) are data
    for the resume check too, as on the blocking stream; only the silence
    after the last of them counts as idle time. Both are measured before
    yielding, so time other tasks take does not count. The silence is at most
    the time the wait ``asked`` for: an event loop that ran late may have let
    the input in only after the wait timed out, so the rest of that time was
    no silence. The next wait reads the input; a resume check must not end
    before it does.
    """
    arrived = stream.received_at != seen
    waited = perf_counter() - stream.received_at if arrived else monotonic() - began
    return arrived, waited if asked is None else min(waited, asked)


async def _end_late(
    core: _ACore, unit: _AUnit, run: _ARun, late: LogprobeError
) -> None:
    """The start marker is late and the last network read is fed: leave.

    The stream fails with ``late``, unless that read ended with logcat's exit
    status: the connection then ends as on the blocking reader, which handles
    the exit status of a receive before it looks at the time again.

    Raises:
        LogprobeError: ``late``, or a protocol error in what the reader decoded.
    """
    await _end_read(core, unit, run)
    if run.exit_status is None:
        raise late


async def _before_read(core: _ACore, unit: _AUnit, run: _ARun) -> float | None:
    """Do what the markers ask, and look after the regular list (see the blocking one).

    The regular list is looked after only before a batch that needs a new
    network read, so a list that ends while the batches of one network read
    are judged is taken in before the next network read. A batch that needs a
    list waits for the running one instead (`_list_for_read`) and takes it in
    when it ends: the batches before it were judged with the older list,
    where the blocking reader judges a receive of up to `_feed.CHUNK_ENTRIES`
    lines in one piece.

    Raises:
        LogprobeError: The start marker did not come back in time.
        Exception: The task of the regular list failed (a bug).
    """
    limit = await _marks_limit(core, unit)
    if limit is not None and unit.attributor is not None and not run.stream.decoded():
        _tend_listing(core, unit)
    return limit


async def _marks_limit(core: _ACore, unit: _Unit) -> float | None:
    """`_marking` when a marker is pending, else ``TICK`` (see the blocking one).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    if core.flush is not None or unit.marks.phase is Phase.SKIPPING:
        return await _marking(core, unit)
    return TICK


def _note_data(run: _ARun) -> None:
    """Tell a pending resume check, and the idle limit, that data arrived."""
    run.silent = 0.0
    check = run.pending()
    if check is not None:
        check.received()


async def _quiet(core: _ACore, unit: _AUnit, run: _ARun, waited: float) -> bool:
    """A wait found no data for ``waited`` seconds; True when to stop reading."""
    outbox = core.outbox
    if outbox.stopping:
        return True
    if _idle_ended(run, waited):
        await _queue_read(core, unit, run, unit.feeder.end_check(), None)
        if outbox.stopping or run.stalled:
            return True
    return _went_idle(unit, run, waited)
