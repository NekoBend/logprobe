"""Crash reports: the lines around a crash's process line, for ``Crash(report=True)``.

A condition is a predicate over one entry, so ``Crash()`` matches only the line
that names the crashed process. With ``Crash(report=True)`` a dump or a stream
also delivers the other lines of that crash's report. `CrashReports` does that
work for one device. It sees every entry the reader handed on, in log order,
with the verdict of the whole condition, and adds the report lines to the
output list itself; all readers use it the same way:

- the `Feeder` (the dumps and the streams without a ``Package`` term), where
  the condition is decided line by line;
- the `PackageAttributor` of a stream and the filter of a dump with a
  ``Package`` term, where the verdict needs the package list.

A line is the *head* of a report when the whole condition matched it and one
of the condition's ``Crash`` terms with ``report=True`` matches it on its own
(wherever that term stands in the condition). A head is the process line of a
Java crash (tag ``AndroidRuntime``, level E) or the tombstone line of a native
crash (tag ``DEBUG``, level F), as `Crash` defines them, and the shape of the
report follows from it:

- Java: the lines with the same header as the head (time to the microsecond,
  pid, tid, level and tag), before and after it. The report ends at a line
  with another header.
- Native: the lines of the same pid and tid as the head, tag ``DEBUG``,
  level F. Before the head, back to the ``*** *** ***`` line or to a line that
  does not belong; after it, until a line of another pid or tid, another tag
  or level, or a line logged `NATIVE_PAUSE` or more after the line before it.

Both end at a `Gap` and at the marker that starts or ends delivery
(`CrashReports.end`). Logcat's buffer dividers and the library's marker lines
are not entries and do not end a report.

Look-back reaches at most `LOOK_BACK` lines before the head, and only over
lines that were not delivered: a line the condition delivered (on its own or
as part of an earlier report) stops it, so the report lines come out in log
order, and no line is delivered twice. The lines held for look-back are the
last ones that were not delivered (at most `LOOK_BACK`; any line that cannot
belong to a report empties the buffer), so the buffer is small and lives
across reads: a head that arrives in a later read than the lines before it
still finds them. They are delivered right before the head, which is their
place in the log, since nothing came between them and the head.

A report holds at most `REPORT_LINES` lines, the head and the look-back
included. Its further lines are not delivered (unless the condition matches
them on its own), and a WARNING says so once per device; a caller that does
not see that WARNING cannot tell that a report was cut.
"""

from __future__ import annotations

import contextlib
import logging
from collections import deque
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final

from ._conditions import report_heads

if TYPE_CHECKING:
    from collections.abc import Callable

    from ._conditions import Condition
    from ._entry import LogEntry

__all__ = ["LOOK_BACK", "NATIVE_PAUSE", "REPORT_LINES", "CrashReports"]

#: The most lines of one report that are delivered, the head included.
REPORT_LINES: Final = 2000
#: How many lines before the head a report may reach back.
LOOK_BACK: Final = 20
#: A native report ends at a line logged this long or longer after the one before.
NATIVE_PAUSE: Final = timedelta(seconds=2)

_JAVA: Final = ("AndroidRuntime", "E")
_NATIVE: Final = ("DEBUG", "F")
# The first line of a native report (the tombstone's banner).
_NATIVE_START: Final = "*** *** ***"

_LOG = logging.getLogger(__name__)


class CrashReports:
    """Adds the lines of crash reports to the entries of one device.

    Not thread-safe; one reader uses it at a time, as the feeder and the
    attributor it belongs to. See the module docs for the rules.

    Args:
        serial: The device's adb serial, for the WARNING.
        heads: The test of a report's head, applied to a line the whole
            condition matched (see `report_heads`).
    """

    __slots__ = ("_back", "_count", "_cut_told", "_heads", "_key", "_last", "_serial")

    def __init__(self, serial: str, heads: Callable[[LogEntry], bool]) -> None:
        self._serial = serial
        self._heads = heads
        # The latest lines that were not delivered and may belong to a later
        # head's report, oldest first.
        self._back: deque[LogEntry] = deque(maxlen=LOOK_BACK)
        # The open report: a Java header (logged_at, pid, tid, level, tag), or
        # a native (pid, tid); None while no report is open.
        self._key: tuple[object, ...] | None = None
        # The time of the open native report's latest line.
        self._last = datetime.min.replace(tzinfo=UTC)
        # The lines of the open report, delivered or not.
        self._count = 0
        self._cut_told = False

    @classmethod
    def of(cls, condition: Condition | None, serial: str) -> CrashReports | None:
        """The reports of ``condition`` for one device; None without a
        ``Crash(report=True)`` term (the readers then skip all of this)."""
        if condition is None:
            return None
        heads = report_heads(condition)
        return None if heads is None else cls(serial, heads)

    def take(self, entry: LogEntry, out: list[LogEntry], *, matched: bool) -> None:
        """Put ``entry`` in ``out`` when it is to be delivered.

        ``matched``: whether the whole condition matched ``entry``. A matched
        entry is always delivered; an entry that belongs to an open report is
        delivered as its line (within `REPORT_LINES`); a head also puts the
        lines before it that belong to its report, first.
        """
        key = self._key
        if key is not None:
            if self._continues(entry, key):
                self._count += 1
                if matched or self._count <= REPORT_LINES:
                    out.append(entry)
                elif not self._cut_told:
                    self._tell_cut()
                return
            self._key = None
        if matched:
            if self._heads(entry):
                self._begin(entry, out)
            else:
                out.append(entry)
                self._back.clear()
            return
        if (entry.tag, entry.level) in (_JAVA, _NATIVE):
            self._back.append(entry)
        elif self._back:
            self._back.clear()

    def end(self) -> None:
        """A `Gap` or a delivery marker: no report goes on across it."""
        self._key = None
        self._back.clear()

    def _continues(self, entry: LogEntry, key: tuple[object, ...]) -> bool:
        if len(key) == 5:  # a Java report: the same header
            return (
                entry.logged_at,
                entry.pid,
                entry.tid,
                entry.level,
                entry.tag,
            ) == key
        if (
            entry.pid != key[0]
            or entry.tid != key[1]
            or entry.tag != _NATIVE[0]
            or entry.level != _NATIVE[1]
        ):
            return False
        moment = entry.logged_at
        try:
            paused = moment - self._last >= NATIVE_PAUSE
        except TypeError:  # a time with a zone after one without, or the reverse
            return False
        self._last = moment
        return not paused

    def _begin(self, head: LogEntry, out: list[LogEntry]) -> None:
        """Open the report of ``head``; deliver the lines before it, then it."""
        back = self._back
        found: list[LogEntry] = []
        if (head.tag, head.level) == _NATIVE:
            key: tuple[object, ...] = (head.pid, head.tid)
            for earlier in reversed(back):
                if (
                    earlier.pid != head.pid
                    or earlier.tid != head.tid
                    or (earlier.tag, earlier.level) != _NATIVE
                ):
                    break
                found.append(earlier)
                if earlier.message.startswith(_NATIVE_START):
                    break
            self._last = head.logged_at
        else:
            key = (head.logged_at, head.pid, head.tid, head.level, head.tag)
            for earlier in reversed(back):
                if (
                    earlier.logged_at,
                    earlier.pid,
                    earlier.tid,
                    earlier.level,
                    earlier.tag,
                ) != key:
                    break
                found.append(earlier)
        back.clear()
        found.reverse()
        out.extend(found)
        out.append(head)
        self._key = key
        self._count = len(found) + 1

    def _tell_cut(self) -> None:
        self._cut_told = True
        # Best effort: a logging handler that raises must not end the read.
        with contextlib.suppress(Exception):
            _LOG.warning(
                "%s: a crash report is longer than %d lines; the rest of it was "
                "not delivered (this is logged once per device)",
                self._serial,
                REPORT_LINES,
            )
