"""Reports: the lines around a crash's process line or an ANR line.

A condition is a predicate over one entry, so ``Crash()`` matches only the line
that names the crashed process, and ``Anr()`` only the ``ANR in`` line. With a
*report term*, ``Crash(report=True)`` or ``Anr(report=True)``, a dump or a
stream also delivers the other lines of that crash's or ANR's report.
`CrashReports` does that work for one device, for both kinds of term. It
sees every entry the reader handed on, in log order, with the verdict of the
whole condition, and puts the entries to deliver in the output list itself.
Every reader uses it the same way:

- the `Feeder` (the dumps and the streams without a ``Package`` term), where
  the condition is decided line by line;
- the `PackageAttributor` of a stream and the filter of a dump with a
  ``Package`` term, where the verdict needs the package list.

The readers call it only when the condition has a report term; otherwise they
run their usual loop, unchanged.

Heads and reports
-----------------

A line is the *head* of a report when the whole condition matched it and one
of the condition's report terms matches it on its own (wherever that term
stands in the condition). A head is the process line of a Java crash (tag
``AndroidRuntime``, level E) or the tombstone line of a native crash (tag
``DEBUG``, level F), as `Crash` defines them, or the ``ANR in`` line (tag
``ActivityManager``, level E), as `Anr` defines it:

- Java and ANR: the lines with the same header as the head (time to the
  microsecond, pid, tid, level and tag), before and after it. The report ends
  at a line with another header. Other lines about an ANR (the
  ``WindowManager`` line ``ANR in Window{...}``, ``Completed ANR of``) have
  other headers and are not taken.
- Native: the lines of the same pid and tid as the head with tag ``DEBUG``
  and level F. Before the head, at most `LOOK_BACK` such lines, back to the
  ``*** *** ***`` line; after it, until a line of another pid or tid, or a
  line of that pid and tid logged `NATIVE_PAUSE` or more after the one before
  it. A line of the same pid and tid with another tag or level (the crash
  handler's own ``libc`` or ``DEBUG`` lines at other levels) neither ends the
  report nor belongs to it: it is delivered only if the condition matches it.

A report also ends at a `Gap` and at the marker that starts or ends delivery
(`end`), and so does the run of lines before a head. A line logged before the
reader's ``since`` is never delivered and never belongs to a report, but it
still ends one (`excluded`). Logcat's buffer dividers and the library's
marker lines are not entries and end nothing. A new head always starts a new
report, also inside an open one.

Look-back and holding lines back
--------------------------------

While no report is open, the lines that could start one are held back in
order, together with the lines the condition matched among them, until a head
comes or the run ends. Only the kinds of the condition's report terms are
held: with a ``Crash`` term ``AndroidRuntime`` at level E and ``DEBUG`` at
level F, with an ``Anr`` term ``ActivityManager`` at level E. A head delivers
the held lines of its report and the matched ones, each once and in log
order, and then itself. A run that ends without a head delivers only its
matched lines. A native run keeps at most `LOOK_BACK` lines; a Java or ANR
run (lines with one header) keeps up to `REPORT_LINES` minus the head.

Nothing matched is held past the end of a read (`settle`): the matched lines
held then are delivered at the end of that read's output, and the run keeps
only the lines after the last of them for a head in a later read. A read is
one network receive of a stream (a reader with a package term judges it in
chunks, which do not end a read; the asyncio stream feeds a receive whole
when the condition has a report term), or one piece of a dump's output. So
a stream never delays a matched line past the read it arrived in, and lines
keep their log order. The cost of that:
when the condition matched a line of a report on its own and the head arrives
in a later read, the report lines before that matched line are not
delivered.

Known limits besides that one:

- The cap below counts the report's lines from the first one still held, so
  when matched lines of a report were delivered by an earlier read, up to
  `REPORT_LINES` lines may follow them.
- An ``AndroidRuntime`` line at level E (or, with an ``Anr`` report term, an
  ``ActivityManager`` line at level E) of the same pid and tid between the
  ``DEBUG`` lines of a native run starts a run of its own and ends the native
  one, so the native lines before it are not reached back to. These reports
  come from different writers, so this is not expected in practice.

The queue charges follow the lines (`close`). The bytes of a line (its text,
CRs and line feed; of a line cut at the line limit, the bytes up to the cut)
belong to the read in which the line is complete, its *home*. A read that
queues something is charged the bytes of its lines and the bytes that arrive
in it without belonging to a line (the rest of a cut line); a read that
queues nothing is charged nothing, as without report terms. A line held back
whose home queued nothing carries its bytes along: they are charged to the
read that delivers it, or to nothing when it is dropped. So the charges add
up to the bytes of the delivered lines, plus those of the other lines and
loose bytes of the reads that queued something; none is negative.

The cap
-------

A report holds at most `REPORT_LINES` lines, the head and the look-back
included. Its further lines are not delivered (unless the condition matches
them on its own), and neither are the oldest lines of a longer Java or ANR run
before its head. A WARNING says so the first time this cuts the output of the
reader that owns the `CrashReports`: once per device of a stream, and once per
dump. It names the kind of the report it cut first ("a crash report" or "an
ANR report"). `CrashReports.reports_cut` counts the reports cut, each once; a
stream's summary shows it per device (``DeviceSummary.reports_cut``), and a
snapshot's result too (``DumpResult.reports_cut``). A cut while the output is
not delivered (before the start marker, after the flush marker) is not
reported or counted; a cut in a dump with ``max_entries`` is, also when that
limit then leaves out the lines that were cut. `Device.dump` and
`Device.adump` return no counters: there only the WARNING tells of a cut.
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
#: How many lines before the head a native report may reach back.
LOOK_BACK: Final = 20
#: A native report ends at a line of its pid and tid logged this long or longer
#: after the one before.
NATIVE_PAUSE: Final = timedelta(seconds=2)

_JAVA: Final = ("AndroidRuntime", "E")
_ANR: Final = ("ActivityManager", "E")
_NATIVE: Final = ("DEBUG", "F")
# The first line of a native report (the tombstone's banner).
_NATIVE_START: Final = "*** *** ***"

# How a line relates to the open report.
_ENDS: Final = 0
_BELONGS: Final = 1
_PASSES: Final = 2  # a native report's pid and tid, another tag or level

_LOG = logging.getLogger(__name__)


class _Held:
    """A line held back before a head."""

    __slots__ = ("entry", "mark", "matched", "own", "read", "size")

    def __init__(
        self,
        entry: LogEntry,
        *,
        matched: bool,
        own: bool,
        size: int,
        read: int,
        mark: int | None = None,
    ) -> None:
        self.entry = entry
        # The caller's mark of the line (see `CrashReports.reached`).
        self.mark = mark
        self.matched = matched
        # Whether the line is one of the run's own (it can belong to the
        # report); False for a matched line of the run's pid and tid with
        # another tag or level, held only to keep the order.
        self.own = own
        # The line's input bytes, and the number of its home read; -1 once
        # its home queued something, so that its bytes are charged there.
        self.size = size
        self.read = read


def _header(entry: LogEntry) -> tuple[object, ...]:
    return (entry.logged_at, entry.pid, entry.tid, entry.level, entry.tag)


def _size(entry: LogEntry) -> int:
    """The input bytes of a line whose framed bytes are not at hand.

    The UTF-8 bytes of its text and a line feed: the bytes read, unless the
    line was cut or held bytes that did not decode. Readers that charge a
    queue pass the framed bytes instead.
    """
    return len(entry.raw.encode("utf-8", "replace")) + 1


class CrashReports:
    """Adds the lines of crash and ANR reports to the entries of one device.

    Not thread-safe; one reader uses it at a time, as the feeder and the
    attributor it belongs to. See the module docs for the rules.

    Args:
        serial: The device's adb serial, for the WARNING.
        heads: The test of a report's head, applied to a line the whole
            condition matched (see `report_heads`).
        crash: Whether the condition has a ``Crash`` report term: then the
            Java and the native runs are held.
        anr: Whether it has an ``Anr`` report term: then the ANR runs are
            held.
        marked: For a caller that delivers the matched lines itself, in
            input order, as soon as it takes them (`logprobe.select`): it
            gives each line a mark (`take`) and learns from `reached` which
            unmatched lines were delivered, and from `undecided_mark` which
            line is the oldest not decided yet. ``out`` then misses the
            matched lines that pass a native run: they are not held.

    Attributes:
        delivering: False while the output is not delivered (before the
            start marker, after the flush marker): a cut then is not told.
        reports_cut: The reports the cap cut while the output was delivered
            (each counted once, the first time a line of it is left out).
        reached: With ``marked``, ``(mark, entry)`` of each unmatched line
            delivered, in order, for the caller to take and clear; None
            without ``marked``.
    """

    __slots__ = (
        "_count",
        "_cut_since_match",
        "_due",
        "_heads",
        "_held",
        "_key",
        "_last",
        "_native",
        "_natives",
        "_open_cut",
        "_own",
        "_read",
        "_run",
        "_run_cut",
        "_same_header",
        "_serial",
        "_told",
        "_waiting",
        "delivering",
        "reached",
        "reports_cut",
    )

    def __init__(
        self,
        serial: str,
        heads: Callable[[LogEntry], bool],
        *,
        crash: bool = True,
        anr: bool = False,
        marked: bool = False,
    ) -> None:
        self._serial = serial
        self._heads = heads
        self.reached: list[tuple[int | None, LogEntry]] | None = [] if marked else None
        # The kinds of line (tag, level) whose runs are gathered by header,
        # and whether native runs are: only those of the condition's report
        # terms, so that a crash report alone works as it always has.
        same_header: list[tuple[str, str]] = []
        if crash:
            same_header.append(_JAVA)
        if anr:
            same_header.append(_ANR)
        self._same_header = tuple(same_header)
        self._natives = crash
        self.delivering = True
        self._told = False
        # The reports the cap cut while the output was delivered, and whether
        # the open report is one of them.
        self.reports_cut = 0
        self._open_cut = False
        # The open report: a Java header, or a native (pid, tid); None while
        # no report is open.
        self._key: tuple[object, ...] | None = None
        self._native = False
        # The time of the open native report's latest line of its pid and tid.
        self._last = datetime.min.replace(tzinfo=UTC)
        # The lines of the open report, delivered or not.
        self._count = 0
        # The run of lines held before a head: its key (as ``_key``), the
        # lines, how many of them are the run's own, and whether a Java run
        # lost its oldest lines to the cap.
        self._run: tuple[object, ...] | None = None
        self._held: deque[_Held] = deque()
        # The unmatched lines among them, in order: each may still be
        # delivered (by a head) or dropped (see `undecided`).
        self._waiting: deque[_Held] = deque()
        self._own = 0
        self._run_cut = False
        # Whether the cap took an unmatched line of the run after the last
        # matched line it took (see `settle`).
        self._cut_since_match = False
        # The number of the current read, and the bytes of the lines from an
        # earlier read that it delivered unpaid (see `close`).
        self._read = 0
        self._due = 0

    @classmethod
    def of(cls, condition: Condition | None, serial: str) -> CrashReports | None:
        """The reports of ``condition`` for one device; None without a
        report term (``Crash`` or ``Anr`` with ``report=True``)."""
        if condition is None:
            return None
        heads = report_heads(condition)
        if heads is None:
            return None
        return cls(serial, heads.test, crash=heads.crash, anr=heads.anr)

    @property
    def undecided_mark(self) -> int | None:
        """The mark of the oldest line held back that the condition did not
        match; None while there is none (or it has no mark).

        Whether such a line is delivered is not known yet: a head delivers
        it, the end of its run drops it. Every line taken before it is
        decided: delivered already, or never to be. A matched line held back
        is always delivered later.
        """
        waiting = self._waiting
        return waiting[0].mark if waiting else None

    def close(self, *, queued: bool) -> int:
        """The end of a read (after `settle`): the bytes it owes for held lines.

        ``queued``: whether the read queued something. If it did, the lines
        it still holds that it brought are paid with its own bytes, which the
        reader charges itself; and the return value is the bytes of the lines
        it delivered whose home read queued nothing (see the module docs). If
        it did not, its lines held stay unpaid and 0 is returned.
        """
        due = self._due
        self._due = 0
        read = self._read
        self._read = read + 1
        if not queued:
            return 0
        for held in self._held:
            if held.read == read:
                held.read = -1
        return due

    def _out(self, held: _Held, out: list[LogEntry]) -> None:
        """Deliver a held line; an unpaid one from an earlier read is due."""
        if held.read not in (-1, self._read):
            self._due += held.size
        out.append(held.entry)

    # -- the lines ---------------------------------------------------------------

    def take(
        self,
        entry: LogEntry,
        out: list[LogEntry],
        *,
        matched: bool,
        size: int | None = None,
        mark: int | None = None,
    ) -> None:
        """Put what is to be delivered up to ``entry`` into ``out``, in order.

        ``matched``: whether the whole condition matched ``entry``. A matched
        entry is always delivered (perhaps later in the same read); an entry
        of an open report is delivered as its line, within `REPORT_LINES`.
        ``size``: the line's input bytes, when the reader knows them.
        ``mark``: the caller's mark of the line (see ``marked``).
        """
        if matched and self._heads(entry):
            self._begin(entry, out)
            return
        key = self._key
        if key is not None:
            relation = self._relation(entry, moving=True)
            if relation == _BELONGS:
                self._count += 1
                if matched or self._count <= REPORT_LINES:
                    out.append(entry)
                    if not matched and self.reached is not None:
                        self.reached.append((mark, entry))
                else:
                    self._cut(key)
                return
            if relation == _PASSES:
                if matched:
                    out.append(entry)
                return
            self._key = None
        self._hold(entry, out, matched=matched, size=size, mark=mark)

    def excluded(self, entry: LogEntry, out: list[LogEntry]) -> None:
        """A line logged before ``since``: it ends what it would end, nothing more.

        It is never delivered and never held. Ending a run delivers the
        run's matched lines into ``out``.
        """
        if self._key is not None:
            if self._relation(entry, moving=False) != _ENDS:
                return
            self._key = None
        run = self._run
        if run is None or self._joins_run(entry, run):
            return
        self._drop_run(out)

    def end(self, out: list[LogEntry]) -> None:
        """A `Gap` or a delivery marker: no report and no run goes on across it.

        The matched lines held so far are delivered into ``out`` first.
        """
        self._key = None
        self._drop_run(out)

    def settle(self, out: list[LogEntry]) -> None:
        """The end of a read: deliver the matched lines held, into ``out``.

        The run keeps only its lines after the last matched one, for a head
        in a later read.
        """
        held = self._held
        if not held:
            self._run_cut = self._cut_since_match
            return
        last = -1
        for index, item in enumerate(held):
            if item.matched:
                last = index
        if last < 0:
            # A head in a later read reaches back only to the line after the
            # last matched line this read delivered (also one the cap took):
            # only lines the cap took after that one are lost to it.
            self._run_cut = self._cut_since_match
            return
        for _ in range(last + 1):
            item = held.popleft()
            if item.matched:
                self._out(item, out)
            else:
                self._waiting.popleft()  # the oldest unmatched line held
        self._own = sum(1 for item in held if item.own)
        # The cap takes a run's oldest lines, all of them before those left
        # out here, so a later head's report would not have had them anyway.
        self._run_cut = self._cut_since_match = False

    # -- the work ---------------------------------------------------------------

    def _relation(self, entry: LogEntry, *, moving: bool) -> int:
        """How ``entry`` relates to the open report; ``moving``: a line that
        counts for the native pause."""
        key = self._key
        if not self._native:
            return _BELONGS if _header(entry) == key else _ENDS
        if (entry.pid, entry.tid) != key:
            return _ENDS
        if moving:
            moment = entry.logged_at
            try:
                paused = moment - self._last >= NATIVE_PAUSE
            except TypeError:  # a time with a zone after one without, or the reverse
                return _ENDS
            if paused:
                return _ENDS
            self._last = moment
        return _BELONGS if (entry.tag, entry.level) == _NATIVE else _PASSES

    def _joins_run(self, entry: LogEntry, run: tuple[object, ...]) -> bool:
        """Whether ``entry`` leaves the run going (it may not join it)."""
        if len(run) == 5:
            # The header holds the tag and level: the run's own kind.
            return _header(entry) == run
        if (entry.pid, entry.tid) != run:
            return False
        kind = (entry.tag, entry.level)
        return kind != _NATIVE or not entry.message.startswith(_NATIVE_START)

    def _hold(
        self,
        entry: LogEntry,
        out: list[LogEntry],
        *,
        matched: bool,
        size: int | None,
        mark: int | None,
    ) -> None:
        """Hold ``entry`` back in a run, or deliver it (when matched)."""
        run = self._run
        kind = (entry.tag, entry.level)
        if kind in self._same_header:
            key: tuple[object, ...] = _header(entry)
            native = False
        elif kind == _NATIVE and self._natives:
            key = (entry.pid, entry.tid)
            native = True
        else:
            if run is not None and len(run) == 2 and (entry.pid, entry.tid) == run:
                if matched and self.reached is None:
                    # Passes the run; held to keep the order (a marked
                    # caller keeps the order itself).
                    size = _size(entry) if size is None else size
                    self._held.append(
                        _Held(
                            entry, matched=True, own=False, size=size, read=self._read
                        )
                    )
                return
            self._drop_run(out)
            if matched:
                out.append(entry)
            return
        if key != run or (native and entry.message.startswith(_NATIVE_START)):
            self._drop_run(out)
            self._run = key
        held = self._held
        size = _size(entry) if size is None else size
        item = _Held(
            entry, matched=matched, own=True, size=size, read=self._read, mark=mark
        )
        held.append(item)
        if not matched:
            self._waiting.append(item)
        self._own += 1
        self._trim(native=native, out=out)

    def _trim(self, *, native: bool, out: list[LogEntry]) -> None:
        """Keep the run within its look-back (native) or the cap."""
        held = self._held
        limit = LOOK_BACK if native else REPORT_LINES - 1
        while self._own > limit:
            item = held.popleft()
            if item.matched:
                self._out(item, out)
                self._cut_since_match = False
            else:
                self._waiting.popleft()  # the oldest unmatched line held
            if item.own:
                self._own -= 1
                if not native and not item.matched:
                    # Lost to the cap: a head in this read misses it; a head
                    # in a later read only if no matched line came after it.
                    self._run_cut = self._cut_since_match = True

    def _drop_run(self, out: list[LogEntry]) -> None:
        """End the run without a head: deliver its matched lines."""
        for item in self._held:
            if item.matched:
                self._out(item, out)
        self._held.clear()
        self._waiting.clear()
        self._run = None
        self._own = 0
        self._run_cut = self._cut_since_match = False

    def _begin(self, head: LogEntry, out: list[LogEntry]) -> None:
        """Open the report of ``head``; deliver the run's lines, then the head."""
        self._open_cut = False
        native = (head.tag, head.level) == _NATIVE
        key = (head.pid, head.tid) if native else _header(head)
        count = 1
        if self._key is None and self._run == key:
            reached = self.reached
            for item in self._held:
                self._out(item, out)
                if reached is not None and not item.matched:
                    reached.append((item.mark, item.entry))
            count += self._own
            if self._run_cut:
                self._cut(key)
            self._held.clear()
            self._waiting.clear()
            self._run = None
            self._own = 0
            self._run_cut = self._cut_since_match = False
        else:
            self._drop_run(out)
        out.append(head)
        self._key = key
        self._native = native
        self._last = head.logged_at
        self._count = count

    def _cut(self, key: tuple[object, ...]) -> None:
        """The open report (of ``key``) lost lines to the cap: count it once,
        and tell."""
        if self._open_cut or not self.delivering:
            return
        self._open_cut = True
        self.reports_cut += 1
        if self._told:
            return
        self._told = True
        # A Java-style key is a header, which ends with the level and the tag.
        anr = len(key) == 5 and (key[4], key[3]) == _ANR
        # Best effort: a logging handler that raises must not end the read.
        with contextlib.suppress(Exception):
            _LOG.warning(
                "%s: %s report is longer than %d lines; the rest of it was "
                "not delivered (this is logged once per device of a stream, and "
                "once per dump)",
                self._serial,
                "an ANR" if anr else "a crash",
                REPORT_LINES,
            )
