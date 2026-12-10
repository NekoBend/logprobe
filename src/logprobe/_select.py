"""`select`: a condition applied to entries already read, as a dump applies it."""

from __future__ import annotations

import heapq
from collections import deque

# At run time, so that typing.get_type_hints() resolves the public signature.
from collections.abc import Iterable, Iterator  # noqa: TC003

from ._conditions import Condition, ReportHeads, report_heads
from ._entry import LogEntry
from ._feed import CHATTY_TAG, chatty_loss, is_marker
from ._reports import CrashReports

__all__ = ["select"]

# The name of the entries without a serial in the cap's WARNING.
_NO_SERIAL = "(no serial)"


def select(entries: Iterable[LogEntry], where: Condition) -> Iterator[LogEntry]:
    """Yield the entries ``where`` keeps, as a dump with ``where`` keeps them.

    For entries already read: from `read_file`, `parse_lines`,
    `read_capture` (``Capture.entries``) or built by hand. The result is what
    `Device.dump` with the same condition returns for the same lines read in
    one piece, report lines included: the whole crash and ANR reports of
    ``Crash(report=True)``, ``Anr(report=True)`` and `App` (see `Crash` for
    how a report is gathered). Like a dump, it leaves out the library's
    marker lines (tag ``logprobe``), and a ``chatty`` notice of dropped lines
    ends a report as a dump's `Gap` does.

    Unlike a dump, it sets no package: a `Package` term (and the `Package`
    part of `App`) reads each entry's own ``package``. Entries of a capture
    written with a condition on the app carry one; entries read from a file
    or text carry none, so the term is never true for them and the condition
    logs its one-time WARNING.

    Entries with different ``serial`` values (several devices in one
    capture) are judged separately: each device has its own report state.
    The entries come out in input order, each input entry at most once, as
    the same objects that went in.

    The result is lazy: it reads ``entries`` as it is iterated and holds back
    only the lines that may still belong to a report, as a dump does (a run
    of lines with one header keeps at most 2,000; before a native crash's
    tombstone line at most 20 of the crash handler's lines). With several
    devices, a device's held lines also hold back the later delivered lines
    of the others, to keep the input order. A report holds at most 2,000 lines, as
    in a dump; a WARNING on the ``logprobe._reports`` logger says so the
    first time a device's report is cut. The number of reports cut is not
    returned.

    Args:
        entries: The entries, in log order (per device).
        where: The condition.

    Returns:
        An iterator over the entries kept.

    Raises:
        TypeError: ``where`` is not a `Condition`, or ``entries`` is not
            iterable (raised by this call). An item that is not a `LogEntry`
            raises TypeError when it is reached.
    """
    if not isinstance(where, Condition):
        msg = f"where must be a Condition, not {type(where).__name__}"
        raise TypeError(msg)
    if isinstance(entries, str | bytes | bytearray | memoryview):
        msg = f"entries must be an iterable of LogEntry, not {type(entries).__name__}"
        raise TypeError(msg)
    iterator = iter(entries)  # a non-iterable fails here, not at the first next()
    heads = report_heads(where)
    if heads is None:
        return _plain(iterator, where)
    return _with_reports(iterator, where, heads)


def _checked(entry: object) -> LogEntry:
    if not isinstance(entry, LogEntry):
        msg = f"select() takes LogEntry items, not {type(entry).__name__}"
        raise TypeError(msg)
    return entry


def _plain(entries: Iterator[LogEntry], where: Condition) -> Iterator[LogEntry]:
    """A condition without a report term: each entry on its own."""
    for item in entries:
        entry = _checked(item)
        if not is_marker(entry.tag, entry.message) and where(entry):
            yield entry


class _Device:
    """The report state of the entries of one serial."""

    __slots__ = ("pending", "reports")

    def __init__(self, reports: CrashReports) -> None:
        self.reports = reports
        # (input index, entry) of the lines the reports hold back, in order,
        # then of the line being taken.
        self.pending: deque[tuple[int, LogEntry]] = deque()


def _with_reports(
    entries: Iterator[LogEntry], where: Condition, heads: ReportHeads
) -> Iterator[LogEntry]:
    """A condition with a report term: one `CrashReports` per serial.

    Each device's reports deliver its lines in its input order, and every
    line they deliver comes before every line they still hold back. So a
    delivered line waits (in ``ready``, by input index) only until no device
    holds back a line from before it.
    """
    devices: dict[str | None, _Device] = {}
    ready: list[tuple[int, LogEntry]] = []
    out: list[LogEntry] = []
    for index, item in enumerate(entries):
        entry = _checked(item)
        if is_marker(entry.tag, entry.message):
            continue
        serial = entry.serial
        device = devices.get(serial)
        if device is None:
            reports = CrashReports(
                _NO_SERIAL if serial is None else serial,
                heads.test,
                crash=heads.crash,
                anr=heads.anr,
            )
            device = devices[serial] = _Device(reports)
        reports = device.reports
        if entry.tag == CHATTY_TAG and chatty_loss(entry.message) is not None:
            reports.end(out)  # where a dump has a Gap
        device.pending.append((index, entry))
        reports.take(entry, out, matched=where(entry))
        _place(device, out, ready)
        if ready:
            limit = min(
                (d.pending[0][0] for d in devices.values() if d.pending),
                default=index + 1,
            )
            while ready and ready[0][0] < limit:
                yield heapq.heappop(ready)[1]
    for device in devices.values():
        device.reports.settle(out)  # the end of the one read
        device.reports.close(queued=True)
        _place(device, out, ready)
    while ready:
        yield heapq.heappop(ready)[1]


def _place(
    device: _Device, out: list[LogEntry], ready: list[tuple[int, LogEntry]]
) -> None:
    """Move the lines ``out`` holds, which the device's reports just
    delivered, to ``ready`` with their input index; keep in ``pending`` only
    the lines still held back.

    The delivered lines are some of the pending ones, in order. Two pending
    lines may be one object (an entry given twice); the reports treat both
    alike and deliver the older first, so matching each delivered line to
    the oldest pending one left that is the same object is right.
    """
    pending = device.pending
    if out:
        lines = iter(pending)
        for entry in out:
            for index, candidate in lines:
                if candidate is entry:
                    heapq.heappush(ready, (index, entry))
                    break
        out.clear()
    # The lines held are the newest pending ones; the others are done.
    for _ in range(len(pending) - device.reports.held):
        pending.popleft()
