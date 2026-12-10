"""`select`: a condition applied to entries already read, as a dump applies it."""

from __future__ import annotations

import copy
import heapq
from collections import deque

# At run time, so that typing.get_type_hints() resolves the public signature.
from collections.abc import Iterable, Iterator  # noqa: TC003
from typing import NamedTuple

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
    or text carry none, so the term is never true for them, and the
    condition logs its one-time WARNING (only for an entry with neither a
    ``serial`` nor a ``package``).

    Entries with different ``serial`` values (several devices in one
    capture) are judged separately: each device has its own report state.
    The entries come out in input order, each input entry at most once, as
    the same objects that went in.

    The result is lazy: it reads ``entries`` as it is iterated, and a
    matched line comes out as soon as every line before it is decided. An
    unmatched line that may still start a report (held back for a head, as
    a dump holds it: a run of one header keeps at most 2,000 lines, a
    native run at most 20 of the crash handler's lines) holds back the
    later lines until its head comes or its run ends: on its device those
    of its run and the crash handler's other lines of its pid and tid, and
    every line of the other devices. A dump whose output arrives in several
    reads can differ (see `Crash`: a matched line is never held past the end
    of a read). A report holds at most 2,000 lines, as in a dump; a WARNING
    on the ``logprobe._reports`` logger says so the first time a device's
    report is cut. The number of reports cut is not returned.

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


class _Line(NamedTuple):
    """A line taken by a device's reports and not settled yet."""

    position: int  # its place in the input
    entry: LogEntry  # the entry as given
    taken: LogEntry  # what the reports were given: the entry, or a copy of it
    matched: bool


class _Device:
    """The report state of the entries of one serial.

    ``lines`` maps ``id(taken)`` to the lines the reports may still hand
    back: the matched lines they hold (always delivered later, and already
    put in ``ready``), and the unmatched lines that are held or were dropped
    since the oldest unmatched line held. A line given while the same object
    is among them is taken as a copy, so that each key names one line.
    ``unmatched`` lists the keys of the unmatched lines in input order.
    """

    __slots__ = ("lines", "reports", "undecided_at", "unmatched")

    def __init__(self, reports: CrashReports) -> None:
        self.reports = reports
        self.lines: dict[int, _Line] = {}
        self.unmatched: deque[tuple[int, int]] = deque()  # (position, key)
        # The input position of the oldest line whose delivery is not known
        # yet (see `CrashReports.undecided`); None while there is none.
        self.undecided_at: int | None = None

    def take(
        self,
        position: int,
        entry: LogEntry,
        out: list[LogEntry],
        ready: list[tuple[int, LogEntry]],
        *,
        matched: bool,
    ) -> None:
        """Give the reports one line; put what is to be delivered in ``ready``."""
        reports = self.reports
        if entry.tag == CHATTY_TAG and chatty_loss(entry.message) is not None:
            reports.end(out)  # where a dump has a Gap
            self._hand_back(out, ready, None)
        taken = copy.copy(entry) if id(entry) in self.lines else entry
        line = _Line(position, entry, taken, matched)
        if matched:  # always delivered: now or when its report is settled
            heapq.heappush(ready, (position, entry))
        reports.take(taken, out, matched=matched)
        if not self._hand_back(out, ready, line):
            self.lines[id(taken)] = line
            if not matched:
                self.unmatched.append((position, id(taken)))
        self._forget()

    def finish(self, out: list[LogEntry], ready: list[tuple[int, LogEntry]]) -> None:
        """The end of the input: the end of the one read."""
        self.reports.settle(out)
        self.reports.close(queued=True)
        self._hand_back(out, ready, None)
        self.lines.clear()
        self.unmatched.clear()
        self.undecided_at = None

    def _hand_back(
        self,
        out: list[LogEntry],
        ready: list[tuple[int, LogEntry]],
        current: _Line | None,
    ) -> bool:
        """Put the unmatched lines the reports delivered in ``ready``; return
        whether ``current`` was among the delivered lines."""
        found = False
        for taken in out:
            if current is not None and taken is current.taken:
                line = current
                found = True
            else:
                line = self.lines.pop(id(taken))
            if not line.matched:
                heapq.heappush(ready, (line.position, line.entry))
        out.clear()
        return found

    def _forget(self) -> None:
        """Drop the unmatched lines older than the oldest one still held: the
        reports dropped them."""
        held = self.reports.undecided
        lines = self.lines
        oldest = None if held is None else lines[id(held)].position
        unmatched = self.unmatched
        while unmatched and (oldest is None or unmatched[0][0] < oldest):
            position, key = unmatched.popleft()
            line = lines.get(key)
            if line is not None and line.position == position:
                del lines[key]
        self.undecided_at = oldest


def _with_reports(
    entries: Iterator[LogEntry], where: Condition, heads: ReportHeads
) -> Iterator[LogEntry]:
    """A condition with a report term: one `CrashReports` per serial.

    A matched line is always delivered, so it goes to ``ready`` (by input
    position) when it is taken; an unmatched line when the reports deliver
    it. A line in ``ready`` is yielded once no device holds back an
    unmatched line from before it, so the input order is kept.
    """
    devices: dict[str | None, _Device] = {}
    ready: list[tuple[int, LogEntry]] = []
    out: list[LogEntry] = []
    for position, item in enumerate(entries):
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
        device.take(position, entry, out, ready, matched=where(entry))
        if ready:
            limit = min(
                (
                    d.undecided_at
                    for d in devices.values()
                    if d.undecided_at is not None
                ),
                default=position + 1,
            )
            while ready and ready[0][0] < limit:
                yield heapq.heappop(ready)[1]
    for device in devices.values():
        device.finish(out, ready)
    while ready:
        yield heapq.heappop(ready)[1]
