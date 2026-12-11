"""`select`: a condition applied to entries already read, as a dump applies it."""

from __future__ import annotations

import heapq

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
    `Device.dump` with the same condition returns when its entries are the
    same, parsed and framed alike, and all of them are completed in one
    read, report lines included. A dump parses its lines as threadtime, so
    entries parsed from another format (a brief line read by `read_file`)
    may match here and not in a dump. A dump completes an untruncated last
    line without a line feed only at the end of its output, in a read of
    its own (a longer line is cut and delivered as it is read). The report
    lines are the whole crash and ANR reports of ``Crash(report=True)``,
    ``Anr(report=True)`` and `App` (see `Crash` for how a report is
    gathered). Like a dump, it leaves out the library's
    marker lines (tag ``logprobe``), and a ``chatty`` notice of dropped lines
    ends a report as a dump's `Gap` does.

    Unlike a dump, it sets no package: a `Package` term (and the `Package`
    part of `App`) reads each entry's own ``package``, as it is. Entries of
    a capture keep the package the capture wrote, which may be None (with a
    condition on the app, for a line whose uid no watched package owns, such
    as a report line of system_server); entries read from a file or text
    carry none, so the term is never true for them, and the
    condition logs its one-time WARNING at the first entry whose ``serial``
    and ``package`` are both None (an entry with a serial gives none).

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


class _Device:
    """The report state of the entries of one serial.

    The reports are marked (see `CrashReports`): each line is taken with its
    input position as its mark. A matched line is always delivered, so it
    goes to ``ready`` when it is taken; an unmatched line when the reports
    deliver it (`CrashReports.reached`). Nothing else is kept per line: the
    reports hold the lines of a run, as in a dump (at most 2,000, or 20 of
    a native run), and the matched lines that pass a native run are not
    held at all.
    """

    __slots__ = ("reports", "undecided_at")

    def __init__(self, reports: CrashReports) -> None:
        self.reports = reports
        # The input position of the oldest line whose delivery is not known
        # yet (see `CrashReports.undecided_mark`); None while there is none.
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
            reports.end(out)  # where a dump has a Gap; it delivers matched lines
        if matched:
            heapq.heappush(ready, (position, entry))
        # size=0: select charges no queue, so the line's bytes are not needed.
        reports.take(entry, out, matched=matched, size=0, mark=position)
        self._reached(out, ready)

    def finish(self, out: list[LogEntry], ready: list[tuple[int, LogEntry]]) -> None:
        """The end of the input: no run goes on, and nothing stays held.

        Like the end of a dump's last read, the held matched lines are
        delivered and the other held lines are not; unlike `settle`, which
        keeps a run's later lines for a head in a later read, it drops them,
        as no read follows.
        """
        self.reports.end(out)  # it delivers only matched lines
        self._reached(out, ready)

    def _reached(self, out: list[LogEntry], ready: list[tuple[int, LogEntry]]) -> None:
        out.clear()  # the matched lines among them are in ready already
        reached = self.reports.reached
        if reached:
            for mark, entry in reached:
                if mark is not None:  # every line taken here has one
                    heapq.heappush(ready, (mark, entry))
            reached.clear()
        self.undecided_at = self.reports.undecided_mark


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
    # The devices that hold back an undecided line, with its position.
    undecided: dict[str | None, int] = {}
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
                marked=True,
            )
            device = devices[serial] = _Device(reports)
        device.take(position, entry, out, ready, matched=where(entry))
        if device.undecided_at is None:
            undecided.pop(serial, None)
        else:
            undecided[serial] = device.undecided_at
        if ready:
            limit = min(undecided.values()) if undecided else position + 1
            while ready and ready[0][0] < limit:
                yield heapq.heappop(ready)[1]
    for device in devices.values():
        device.finish(out, ready)
    while ready:
        yield heapq.heappop(ready)[1]
