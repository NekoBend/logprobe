"""One network read: receive, decode, judge and queue the entries."""

from __future__ import annotations

from time import monotonic, perf_counter
from typing import TYPE_CHECKING

from .._adb import TICK, broken_protocol
from .._identity import not_the_same, proves_itself, split
from .._marks import Phase
from .._outbox import STALLED
from .commands import _marking
from .list_rules import _report_read
from .listing import _judged, _tend_listing
from .state import _LOG, _receive

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from .._errors import LogprobeError
    from .._feed import Chunk, Segment
    from .state import _Core, _Run, _RunBase, _Unit


# The shortest receive wait `_receive_limit` gives, in seconds.
_MIN_WAIT = 0.001


def _routed(unit: _Unit, chunks: list[Chunk]) -> Iterator[tuple[list[Segment], int]]:
    """The segments of each chunk that the device's markers let through, and its charge.

    Lazy: the markers move on as the caller takes one chunk after another.
    """
    for chunk in chunks:
        segments = unit.marks.route(chunk.segments)
        if segments:
            yield segments, chunk.charge


def _report_parts(
    core: _Core, unit: _Unit, chunks: list[Chunk], received: float
) -> list[tuple[list[Segment], int]]:
    """With a report term and the attributor: one read, all of it.

    The chunks are routed and judged one by one as `_judged` does, each with
    the list at hand; the matched lines held for a report are released
    only at the end of the read, and the read's charge goes to what it
    queues (`_report_read`).
    """
    judged: list[Segment] = []
    charge = 0
    for segments, part_charge in _routed(unit, chunks):
        charge += part_charge
        judged.extend(_judged(core, unit, segments, received))
    if core.outbox.killed:
        return []
    return _report_read(unit, judged, charge)


def _queue_read(
    core: _Core, unit: _Unit, run: _Run, chunks: list[Chunk], received: float
) -> None:
    """Queue what one read yielded; a device with a stall limit by `_enqueue_limited`.

    ``received`` is when the read's bytes arrived (``perf_counter``).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    if unit.stall_after is None:
        _enqueue(core, unit, chunks, received)
    else:
        _enqueue_limited(core, unit, run, chunks, received)


def _enqueue(core: _Core, unit: _Unit, chunks: list[Chunk], received: float) -> None:
    """Queue the chunks' segments that the device's markers let through.

    A put that has to wait for room is interrupted by a flush request. The
    reader then writes its marker (the chunk it holds was read before it, so it
    belongs before the marker) and puts the same chunk again, now waiting as
    long as it takes. ``received`` is when the read's bytes arrived
    (``perf_counter``): a wait for a package list counts from then.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    outbox = core.outbox
    attributor = unit.attributor
    judging = attributor is not None
    pieces: Iterable[tuple[list[Segment], int]] = _routed(unit, chunks)
    if attributor is not None and attributor.reporting:
        judging = False  # judged already
        pieces = _report_parts(core, unit, chunks, received)
    for segments, charge in pieces:
        if judging:
            segments = _judged(core, unit, segments, received)
            if not segments:
                continue
        waited = outbox.put(segments, charge, unit.serial, interruptible=True)
        if waited is None:
            _marking(core, unit)
            outbox.put(segments, charge, unit.serial)


def _enqueue_limited(
    core: _Core, unit: _Unit, run: _Run, chunks: list[Chunk], received: float
) -> None:
    """`_enqueue` for a device whose logd may skip the lines of a slow reader.

    The puts of one read may wait ``unit.stall_after`` seconds for room in all
    (a flush request is handled as in `_enqueue`; the marker command does not
    count). When that time is used up, the reader closes the connection, so
    that logd no longer holds lines back for it, and then queues the chunk and
    the rest of the read, however long that takes: the feeder has counted
    their lines and remembers them for the resume.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    outbox = core.outbox
    serial = unit.serial
    left = unit.stall_after
    attributor = unit.attributor
    judging = attributor is not None
    pieces: Iterable[tuple[list[Segment], int]] = _routed(unit, chunks)
    if attributor is not None and attributor.reporting:
        judging = False  # judged already
        pieces = _report_parts(core, unit, chunks, received)
    for segments, charge in pieces:
        if judging:
            segments = _judged(core, unit, segments, received)
            if not segments:
                continue
        began = perf_counter()
        waited = outbox.put(segments, charge, serial, interruptible=True, limit=left)
        if waited is None:
            if left is not None:
                left -= perf_counter() - began
            _marking(core, unit)
            waited = outbox.put(segments, charge, serial, limit=left)
        if waited is STALLED:
            run.stall()
            left = None
            outbox.put(segments, charge, serial)
        elif left is not None:
            left -= waited


def _take_identity(unit: _Unit, run: _RunBase, stdout: bytes) -> bytes:
    """Take off what the connection says first; return the output of logcat.

    Nothing is returned before that is complete, nor for a device that is not
    known to be the same (``run.foreign``): no line of it reaches the feeder.
    Only once the device is accepted is its stderr logged and a flush marker
    written on it.
    """
    found = split((run.head or b"") + stdout)
    if found is None:
        run.head = (run.head or b"") + stdout
        return b""
    run.head = None
    seen, rest = found
    if unit.known:
        run.foreign = not_the_same(unit.serial, unit.seen, seen, gone=run.gone)
        if run.foreign is not None:
            return b""
    run.tail.release()
    unit.boot_id = "" if seen is None else seen.identity.boot_id
    unit.marks.accepted()
    if unit.known:
        return rest
    unit.known = True
    unit.seen = seen
    if not proves_itself(seen):
        _LOG.warning(
            "%s does not say enough to be recognized later; when it goes away, its "
            "stream can end, since another device could come back with this serial",
            unit.serial,
        )
    return rest


def _accept(unit: _Unit, run: _RunBase, stderr: bytes, stdout: bytes) -> bytes:
    """Keep the stderr of a read; return the part of its stdout to feed."""
    run.tail.feed(stderr)
    if run.head is not None:
        stdout = _take_identity(unit, run, stdout)
    if run.foreign is not None:
        return b""
    if stdout and run.output_since is None:
        run.output_since = monotonic()
    return stdout


def _feed_output(
    unit: _Unit, run: _RunBase, stderr: bytes, stdout: bytes
) -> list[Chunk]:
    """Keep the stderr of a read, and turn its stdout into chunks."""
    stdout = _accept(unit, run, stderr, stdout)
    return unit.feeder.feed(stdout) if stdout else []


def _decode(
    core: _Core, run: _Run, unit: _Unit, data: bytes, received: float
) -> tuple[int | None, LogprobeError | None]:
    """Decode ``data``, keep its stderr, and queue what its stdout yields.

    ``received`` is when ``data`` arrived (``perf_counter``). Returns the exit
    status (None unless ``data`` completed the exit packet) and the protocol
    error that ended decoding (or None). The stdout before an error is queued
    first.
    """
    pieces, status, broken = run.decoder.feed(data)
    # One receive may hold hundreds of short logcat packets. Group the
    # views in a single pass, copying their payloads only when joining.
    out: list[memoryview] = []
    err: list[memoryview] = []
    for kind, part, _ in pieces:
        (out if kind == "stdout" else err).append(part)
    chunks = _feed_output(unit, run, b"".join(err), b"".join(out))
    _queue_read(core, unit, run, chunks, received)
    return status, None if broken is None else broken_protocol(broken)


def _read(core: _Core, unit: _Unit, run: _Run) -> None:
    """Read one connection until it ends, the stream stops or the flush ends.

    One loop: look at the markers, receive (at most ``TICK`` seconds), look at
    the flags, decode the shell protocol, feed the stdout bytes to the feeder
    and queue what it returns. While a resume check is pending, every receive
    wait that brings no data counts toward its idle time (a wait on a full
    queue does not). Reading also ends once the reader closed the connection
    because it waited too long for room (``run.stalled``). After a stop no new
    receive starts.

    Raises:
        LogprobeError: The shell protocol broke (the output before it was
            queued), or the start marker did not come back in time.
    """
    outbox = core.outbox
    sock = run.conn.sock
    wait = TICK
    sock.settimeout(wait)
    while True:
        limit = _before_read(core, unit)
        if limit is None or outbox.stopping:  # also a stop after the last look
            return
        limit = _receive_limit(unit, run, limit)
        if limit != wait:
            wait = limit
            sock.settimeout(wait)
        began = monotonic()
        data = _receive(sock)
        received = perf_counter()
        if data is None:  # nothing arrived within the wait
            if _quiet(core, unit, run, monotonic() - began):
                return
            continue
        if outbox.killed or not data:
            return
        run.silent = 0.0
        check = run.pending()
        if check is not None:
            check.received()
        status, broken = _decode(core, run, unit, data, received)
        if status is not None:  # whatever follows the exit packet is ignored
            run.exit_status = status
            return
        if broken is not None:  # the output before it was queued already
            raise broken
        if outbox.stopping or run.stalled or run.foreign is not None:
            return


def _before_read(core: _Core, unit: _Unit) -> float | None:
    """Do what the markers ask, and look after the regular package list.

    A regular list that ended is handed to the attributor, so the reads from
    now on are judged with it, and a list that is due starts beside the
    reader (`_start_listing`). Returns the longest the next receive may
    wait, or None when this connection is not to be read any more (see
    `_marking`).

    Raises:
        LogprobeError: The start marker did not come back in time.
        Exception: The helper thread of the regular list failed (a bug).
    """
    limit = _marks_limit(core, unit)
    if limit is not None and unit.attributor is not None:
        _tend_listing(core, unit)
    return limit


def _marks_limit(core: _Core, unit: _Unit) -> float | None:
    """`_marking` when a marker is pending, else ``TICK``.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    if core.flush is not None or unit.marks.phase is Phase.SKIPPING:
        return _marking(core, unit)
    return TICK


def _idle_ended(run: _RunBase, waited: float) -> bool:
    """Add ``waited`` idle seconds to a pending resume check; True when it ended."""
    check = run.pending()
    return check is not None and check.idle(waited)


def _went_idle(unit: _Unit, run: _RunBase, waited: float) -> bool:
    """Add ``waited`` silent seconds; True when they reached ``idle_timeout``.

    The reader then closes the connection and connects again (``run.idle``).
    Not while a resume check is pending: it ends on its own after
    ``RESUME_IDLE`` silent seconds and reports what it found, which an early
    close would throw away.
    """
    run.silent += waited
    limit = unit.idle_after
    if limit is None or run.silent < limit or run.pending() is not None:
        return False
    run.idle = True
    return True


def _receive_limit(unit: _Unit, run: _RunBase, limit: float) -> float:
    """``limit``, cut to the silence ``idle_timeout`` still allows."""
    idle = unit.idle_after
    if idle is None or run.pending() is not None:
        return limit
    return min(limit, max(idle - run.silent, _MIN_WAIT))


def _quiet(core: _Core, unit: _Unit, run: _Run, waited: float) -> bool:
    """A receive found no data for ``waited`` seconds; True when to stop reading.

    The wait counts toward the idle time of a pending resume check, which may
    end the check and queue the gap it found, and toward ``idle_timeout``.
    """
    outbox = core.outbox
    if outbox.stopping:
        return True
    if _idle_ended(run, waited):
        _queue_read(core, unit, run, unit.feeder.end_check(), perf_counter())
        if outbox.stopping or run.stalled:
            return True
    return _went_idle(unit, run, waited)
