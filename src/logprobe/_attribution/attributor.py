"""`PackageAttributor`: the verdict of each line against the latest list."""

from __future__ import annotations

import logging
import math
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from .._feed import Excluded, has_zone
from .._records import Gap
from .._reports import CrashReports
from .commands import Listed
from .job import ListJob, _Counts
from .owners import (
    _APP_ID_MODULUS,
    _FIRST_APP_ID,
    _FIRST_ISOLATED_APP_ID,
    _LAST_APP_ID,
    _no_owner,
    _owned_by,
    _owner_maps,
    _set_owners,
    _set_unknown,
    _system_uid_text,
)
from .timing import LIST_INTERVAL, RECHECK_INTERVAL

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from .._conditions import Condition
    from .._entry import LogEntry
    from .owners import Owned


#: One piece of a reader's output: a list of entries, or a gap; with a
#: ``Crash(report=True)`` term also the lines older than ``since``.
type Segment = list[LogEntry] | Gap | Excluded


class PackageAttributor:
    """Decides which lines of one device belong to watched packages.

    The watched packages are the names of the condition's `Package` terms
    (``Crash`` and ``Anr`` with a package read the message text and are not
    watched). The owners of a line come from the latest package list of the
    device. A line is decided as follows (the app id is the uid modulo
    100000, so other users of the device match by app id):

    1. A line without a uid belongs to no watched package.
    2. An app id that a watched package has: that package (all of them, when
       several share the uid).
    3. An app id outside 10000-19999 that no watched package has belongs to
       none: those are system services and isolated processes (such as a
       WebView renderer of an app, 90000 and up), which no list names.
    4. An app id that a watched package left at a list (it got a new app id,
       or was removed), a system uid included: every line of it is judged as
       in 8 (counted in `unattributed`, even when a term without packages
       settles its verdict), and no list is taken for it, until a successful
       list that started at least `RECHECK_INTERVAL` seconds after that one
       (normally the next regular list), or until a list shows a watched
       package under it (2 then applies). A list taken for a read in between
       does not end it. Its lines may be late ones of that package (the
       reader may be behind the device). This rule comes before 3.
    5. An app id the latest list names belongs to an installed package that is
       not watched.
    6. A line logged before `boundary` whose app id the list does not name
       belongs to an app that was removed before the list was taken.
    7. An app id that a list taken after its line was read did not name
       either is remembered until a list names it, and no list is taken for
       it. A line of it logged at or after `boundary` (any line when
       `boundary` is None; older lines are judged by 6) whose verdict
       depends on its app is judged as in 8 and counted in `unattributed`:
       a watched app may have been installed and removed while the reader
       was behind the device, and no list could check it. So lines of an app
       that is not watched, installed and removed meanwhile, are counted too,
       and so is every such line of an app id that no list ever names
       (perhaps an app installed only for another user, which is not
       verified), for as long as the stream runs.
    8. While the device has no usable list (`blind`: the last list failed),
       a line is judged as if no package owned it and counted in
       `unattributed`.
    9. Otherwise the verdict needs a newer list: `needs_list` says so, and
       `judge` decides such lines as in 8 when none came.

    Every other line with a uid that `judge` decides is counted per app id
    until the next successful list, whether or not the condition had to ask
    about its package: by 2, 3 (a later list may show a watched package under
    a system uid), 5 or 6, and also a line of 7, or one that would need a
    newer list (9), when a term without packages settles its verdict (it is
    delivered without a package). The next successful list adds those counts
    to `unattributed`, with a WARNING, when they may have been judged with an
    outdated list:

    - a watched package got a new app id or is no longer installed: the lines
      of its old app id;
    - a watched package turned up under an app id whose lines were decided
      by 3, 5, 6, 7 or 9 (the app id was freed and given again, the app
      appeared after its lines, or the device clock stepped back), or joined
      an app id that other watched packages had: the lines of that app id.

    The lines of one app id are added once per list (when several watched
    packages leave one app id together, the first WARNING has the count).
    The lines a reader judges while a list runs elsewhere are judged with
    the list before it. That list may have been taken before they were
    read, so their counts are kept apart: the list adds those of the app
    ids it adds, and the rest go on to the next list, which adds them when
    it finds a change. A line is added at most once.

    So the lines decided by 6 count only when a later list shows a watched
    package under their app id. A watched app that ran only between two lists
    (installed after one, removed before the list taken for its read: the
    reader is behind the device, or a reconnect reads missed lines again) is
    never seen by a list: its lines logged at or after `boundary` whose
    verdict depends on their app are counted by 7. Its lines that look older
    than `boundary` (the device clock stepped back) are judged by 6 and not
    counted. Nor is a line whose verdict a term without packages settles: it
    is delivered or left out as it would be with its app known (a delivered
    one without ``package``).

    A line whose verdict a term without packages settles (``Package(a) |
    Tag("x")`` for a line tagged ``x``) never needs a list.

    Every delivered line also gets ``owners`` and ``ownership`` (see
    `LogEntry`): ``"unknown"`` with no owners for a line judged as in 8 (the
    lines counted in `unattributed` when they are judged), a line without a
    uid, and a line whose app id the latest list does not name (rules 3, 6
    and 7, and a line of 9 that a term without packages settled); otherwise
    every package the latest list names under its app id, ``"ambiguous"``
    when several share it or a watched package runs under it as a system uid,
    else ``"listed"`` for a line logged before the first successful list
    ended, or that cannot be placed (see `backlog` and `_listed_line`), and
    ``"certain"`` for any other, judged with the latest list (which may be
    one taken for the line's read, after the line). Lines that a
    later list counts in `unattributed` keep what they were delivered with.

    Args:
        condition: The condition to judge lines with.
        packages: The packages to watch; the names of the condition's
            `Package` terms when omitted.
        serial: The device's serial, for the messages.

    Attributes:
        boundary: The device clock (epoch seconds) read just before the first
            list, or None (rule 6 then does not apply).
        backlog: Whether the reads start with lines logged before the first
            list (a stream with ``since`` None or a time). Lines logged
            before the first successful list ended are judged by lists taken
            after them: their ownership is ``"listed"``. Without a clock
            sample that tells when that was (`clock_sample`), every line is.
            Without a backlog and a sample, the first list is taken before
            the start marker (``since="now"``): no line of the first
            connection is, whatever its time (a time without a UTC offset
            too); after a reconnect (`connection_begun`), which may read
            lines from before the marker again, the lines logged before the
            clock read for the marker plus one second are, and so is a line
            without a UTC offset.
    """

    def __init__(
        self,
        condition: Condition,
        packages: Iterable[str] | None = None,
        *,
        serial: str = "",
    ) -> None:
        self._serial = serial
        self._names = frozenset(
            condition._package_names() if packages is None else packages  # noqa: SLF001
        )
        self._judge: Callable[[LogEntry], bool | None] = condition._compile_membership(  # noqa: SLF001
            self._member, self._ambiguous
        )
        self._judge_blind: Callable[[LogEntry], bool | None] = (
            condition._compile_membership(  # noqa: SLF001
                _no_owner
            )
        )
        self.boundary: float | None = None
        self.backlog = False
        # The latest device clock sample: (whole seconds the device printed,
        # the caller's time just before the command ran).
        self._sample: tuple[float, float] | None = None
        # Lines logged before this device time are "listed": None before the
        # first successful list (every line), True: every line, False: none.
        self._cutoff: datetime | bool | None = None
        # With since="now" and the first list before the start marker
        # (``_cutoff`` False): the cutoff of the lines read after a reconnect,
        # from the clock read for the marker (True until it is known).
        self._marker_cutoff: datetime | bool = True
        self._after_marker = False
        self._reconnected = False
        # The crash reports of a Crash(report=True) term (see
        # `logprobe._reports`); None without such a term.
        self._reports = CrashReports.of(condition, serial)
        self._sizes: dict[int, int] = {}

        self._messages: list[tuple[int, str]] = []
        self._unattributed = 0
        self._isolated = 0
        self._failure_told = False
        self._unattributed_told = False
        self._missing_told = False
        self._system_told: set[str] = set()

        # The latest successful list (None before the first one).
        self._listed: frozenset[int] | None = None
        self._app_ids: dict[str, int] = {}
        self._owners: dict[int, frozenset[str]] = {}
        self._display: dict[int, str] = {}
        # Every app id of the latest list with all its packages (see
        # `_owned_by`).
        self._owned: dict[int, Owned] = {}
        self._unsupported = False
        self._blind = False
        self._last_list_at: float | None = None
        self._next_list_at: float | None = None

        # App ids that a list taken after their line was read did not name,
        # the app ids of lines that wait for the next list, and the app ids
        # that watched packages left (rule 4), each with when the list that
        # showed it started.
        self._absent: set[int] = set()
        self._wanted: set[int] = set()
        self._left: dict[int, float] = {}

        # Lines judged since the latest list started (see `_Counts`); those
        # judged before it started went with its job.
        self._counts = _Counts()

    # -- State -----------------------------------------------------------------

    @property
    def unattributed(self) -> int:
        """Lines judged without knowing their owner, or judged by an owner map
        that may have been outdated."""
        return self._unattributed

    @property
    def isolated(self) -> int:
        """Lines judged whose uid is that of an isolated process (rule 3)."""
        return self._isolated

    @property
    def blind(self) -> bool:
        """Whether the last list failed (until the next one succeeds)."""
        return self._blind

    @property
    def listed(self) -> bool:
        """Whether a list succeeded on this device."""
        return self._listed is not None

    def take_messages(self) -> list[tuple[int, str]]:
        """Return the messages so far, as ``(logging level, text)``, and clear them."""
        taken = self._messages[:]
        self._messages.clear()
        return taken

    # -- Lists -----------------------------------------------------------------

    def list_due(self, now: float) -> bool:
        """Whether the regular list (every `RECHECK_INTERVAL` seconds) is due."""
        due = self._next_list_at
        return due is not None and now >= due

    def ready_at(self) -> float:
        """The earliest time the next list may start (`LIST_INTERVAL` pacing)."""
        last = self._last_list_at
        return -math.inf if last is None else last + LIST_INTERVAL

    def list_started(self, now: float) -> ListJob:
        """A list starts now; return the job that runs its commands.

        The app ids that lines asked about so far go with the job: only a
        list that started after a line was read can tell that its app id is
        absent. Lines that ask while the list runs wait for the next one. The
        counts of the lines judged so far go with the job too (see the class).
        A runner that starts the job's first command later sets
        `ListJob.started`; the pacing then counts from that moment.
        """
        self._last_list_at = now
        job = ListJob(unsupported=self._unsupported)
        job.wanted = frozenset(self._wanted)
        self._wanted = set()
        job.counts = self._counts
        self._counts = _Counts()
        return job

    def clock_sample(self, seconds: float, before: float) -> None:
        """Take a reading of the device clock (``date +%s``, whole seconds).

        ``before`` is the caller's time just before the command ran. When the
        first successful list ends, the device clock is then before
        ``seconds + 1 + (end - before)``: the lines logged before that bound
        are ``"listed"``. A reading taken after that list ended (the clock
        read for the start marker of ``since="now"``) bounds it by
        ``seconds + 1``, for the lines read after a reconnect. It does not
        change `boundary`.
        """
        self._sample = (seconds, before)
        if self._after_marker:
            self._marker_cutoff = _bound(seconds + 1)

    def connection_begun(self) -> None:
        """A connection after the first one begins (a reconnect).

        It may read lines again that the first connection skipped, such as
        those before the start marker of ``since="now"``.
        """
        self._reconnected = True

    def _set_cutoff(self, ended: float) -> None:
        """The first successful list ended at ``ended``: fix the ``"listed"`` cutoff."""
        sample = self._sample
        if sample is not None:
            seconds, before = sample
            self._cutoff = _bound(seconds + 1 + max(ended - before, 0.0))
        elif self.backlog:
            self._cutoff = True
        else:
            # since="now": the list ended before the start marker, which no
            # line of the first connection comes before.
            self._cutoff = False
            self._after_marker = True

    def list_done(self, job: ListJob, now: float) -> None:
        """Take the outcome of a list (a job that is finished).

        A failed list makes the device `blind` until the next list, due
        `RECHECK_INTERVAL` seconds from now; what it was to settle waits for
        the next list. A successful one replaces the owner map, and counts
        what an outdated map may have judged (see the class); the next list is
        due `RECHECK_INTERVAL` seconds after this one started.
        """
        self._unsupported = job.unsupported
        started = job.started
        last = self._last_list_at
        if started is not None and (last is None or started > last):
            self._last_list_at = started
        outcome = job.outcome
        if not isinstance(outcome, Listed):
            reason = "did not finish" if outcome is None else outcome.reason
            self._wanted |= job.wanted  # for the next list
            job.counts.add(self._counts)
            self._counts = job.counts
            self._blind = True
            self._next_list_at = now + RECHECK_INTERVAL
            if not self._failure_told:
                self._failure_told = True
                self._messages.append(
                    (
                        logging.WARNING,
                        f"could not list the packages of {self._serial} (the "
                        f"command {' '.join(job.argv)!r} {reason}); lines whose "
                        "app is not known are counted as unattributed until the "
                        f"next list in {RECHECK_INTERVAL:g} s",
                    )
                )
            return
        during = self._counts
        counts = _Counts()
        counts.add(job.counts)
        counts.add(during)
        started = now if self._last_list_at is None else self._last_list_at
        app_ids = {name: uid % _APP_ID_MODULUS for name, uid in outcome.uids.items()}
        added = self._learn(app_ids, job.wanted, counts, started)
        if self._cutoff is None:
            ended = job.finished_at
            self._set_cutoff(now if ended is None else ended)
        # The lines judged while the list ran may be newer than it: those of
        # the app ids it did not add go on to the next list.
        during.drop(added)
        self._wanted -= self._listed or frozenset()
        self._blind = False
        self._next_list_at = started + RECHECK_INTERVAL

    def _learn(
        self,
        app_ids: dict[str, int],
        wanted: frozenset[int],
        counts: _Counts,
        started: float,
    ) -> set[int]:
        """Take a successful list that started at ``started``.

        Return the app ids whose lines it added.
        """
        first = self._listed is None
        listed = frozenset(app_ids.values())
        watched, owners, display = _owner_maps(self._names, app_ids)
        old_owners = self._owners
        serial = self._serial
        # App ids whose lines were added already, with the package whose
        # message gave the count and that count.
        counted: dict[int, tuple[str, int]] = {}
        # Rule 4 ends for an app id once a list starts RECHECK_INTERVAL after
        # the one that showed the move; a list taken for a read sooner keeps it.
        left = {
            app_id: moved
            for app_id, moved in self._left.items()
            if started - moved < RECHECK_INTERVAL
        }
        for name in sorted(self._names):
            old = self._app_ids.get(name)
            new = watched.get(name)
            if old is not None and old != new:
                left[old] = started
                self._messages.append(self._moved(name, old, new, counts, counted))
            if (
                new is not None
                and new < _FIRST_APP_ID
                and name not in self._system_told
            ):
                self._system_told.add(name)
                self._messages.append(
                    (logging.WARNING, _system_uid_text(serial, name, new))
                )
        # A watched package under an app id whose lines were judged as not its
        # own: the app id was not listed (absent, or not known yet), listed for
        # packages that are not watched (they were removed and the app id was
        # given again), or its lines looked older than the boundary; or a
        # watched package joined an app id that other watched packages had.
        for app_id in sorted(owners):
            before = old_owners.get(app_id, frozenset())
            joined = owners[app_id] - before
            if not joined or app_id in counted:
                continue
            if before:
                lines = counts.seen.get(app_id, 0)
            else:
                lines = (
                    counts.absent.get(app_id, 0)
                    + counts.others.get(app_id, 0)
                    + counts.early.get(app_id, 0)
                    + counts.unknown.get(app_id, 0)
                )
            counted[app_id] = (min(joined), lines)
            if lines:
                self._unattributed += lines
                self._messages.append(
                    (
                        logging.WARNING,
                        f"{serial}: {min(joined)} appeared under uid {app_id}: "
                        f"{lines} lines judged before it was known are counted "
                        "as unattributed",
                    )
                )
        # An app id that lines asked about again while the list ran may be
        # newer than the list: it waits for the next one instead.
        self._absent = (self._absent | (wanted - self._wanted)) - listed
        self._left = {
            app_id: moved for app_id, moved in left.items() if app_id not in owners
        }
        self._listed = listed
        self._app_ids = watched
        self._owners = owners
        self._display = display
        self._owned = _owned_by(app_ids, watched)
        if first and not self._missing_told:
            self._missing_told = True
            for name in sorted(self._names - watched.keys()):
                self._messages.append(
                    (
                        logging.INFO,
                        f"{name} is not installed on {serial}; its lines are "
                        "matched once a later list shows it",
                    )
                )
        return set(counted)

    def _moved(
        self,
        name: str,
        old: int,
        new: int | None,
        counts: _Counts,
        counted: dict[int, tuple[str, int]],
    ) -> tuple[int, str]:
        """Add the lines of the app id a watched package left; return the message.

        The lines of one app id are added once: a second package that leaves
        it refers to the first one's count. Without lines it is an INFO.
        """
        serial = self._serial
        what = "has a new uid" if new is not None else "is no longer installed"
        if old in counted:
            first, lines = counted[old]
            if not lines:
                return logging.INFO, f"{serial}: {name} {what}"
            return (
                logging.WARNING,
                f"{serial}: {name} {what}: the lines judged with the old uid are "
                f"counted with those of {first}",
            )
        lines = counts.seen.get(old, 0)
        counted[old] = (name, lines)
        if not lines:
            return logging.INFO, f"{serial}: {name} {what}"
        self._unattributed += lines
        return (
            logging.WARNING,
            f"{serial}: {name} {what}: {lines} lines judged with the old uid "
            "since the last list are counted as unattributed",
        )

    # -- Judging ---------------------------------------------------------------

    def needs_list(self, segments: Iterable[Segment], *, running: bool = False) -> bool:
        """Whether a line of ``segments`` needs a newer list for its verdict.

        Nothing is counted; the app ids of those lines are remembered, so that
        the next list that starts after this call can tell which of them are
        absent. While the device is `blind` it is False, unless a list runs
        already (``running``) that the read may wait for: `judge` then decides
        such lines without a list.
        """
        if self._blind and not running:
            return False
        owners = self._owners
        absent = self._absent
        left = self._left
        found = False
        for segment in segments:
            if not isinstance(segment, list):
                continue
            for entry in segment:
                uid = entry.uid
                if uid is None:
                    continue
                app_id = uid % _APP_ID_MODULUS
                if (
                    app_id in owners
                    or not _FIRST_APP_ID <= app_id < _LAST_APP_ID
                    or app_id in left
                    or app_id in absent
                    or self._explained(entry, app_id)
                ):
                    continue
                if self._judge(entry) is None:
                    self._wanted.add(app_id)
                    found = True
        return found

    def judge(
        self, segments: Iterable[Segment], cause: str | None = None
    ) -> list[Segment]:
        """Return the segments with the lines no condition accepts left out.

        Delivered entries get their display package (the first watched owner
        by name) in ``package``, and their ``owners`` and ``ownership`` (see
        the class). Gaps stay in place. A line whose verdict
        still needs a newer list or depends on an app no list could check
        (rule 7), and every line of an app id that a watched package left
        (rule 4), is judged as if no package owned it and counted in
        `unattributed`; ``cause`` says why no list answered a line that needs
        one, for the first such line's message. Every other line with a uid
        is counted per app id for the next list (see the class). Lines of
        isolated processes (app ids 90000 and up) are also counted in
        `isolated`, whatever their verdict.

        With a ``Crash(report=True)`` term, the lines of the crash reports are
        delivered too (see `logprobe._reports`); lines that may start a report
        are held back, the matched ones until `settle` at the end of the read.
        """
        if self._reports is not None:
            return self._judge_reports(self._reports, segments, cause)
        judge = self._judge
        left = self._left
        out: list[Segment] = []
        for segment in segments:
            if not isinstance(segment, list):
                out.append(segment)
                continue
            kept: list[LogEntry] = []
            for entry in segment:
                uid = entry.uid
                if uid is not None and uid % _APP_ID_MODULUS >= _FIRST_ISOLATED_APP_ID:
                    self._isolated += 1  # judged as before; only counted
                unknown = False
                if uid is not None and uid % _APP_ID_MODULUS in left:
                    # Rule 4, before any term is asked: whatever settles the
                    # verdict, the line may be a late one of the package.
                    self._count_unattributed(self._cause(entry, cause))
                    verdict = self._judge_blind(entry)
                    unknown = True
                elif (verdict := judge(entry)) is None:
                    self._count_unattributed(self._cause(entry, cause))
                    verdict = self._judge_blind(entry)
                    unknown = True
                else:
                    self._tally(entry)
                if verdict:
                    self._fill(entry, unknown=unknown)
                    kept.append(entry)
            if kept:
                out.append(kept)
        return out

    @property
    def reporting(self) -> bool:
        """Whether the condition has a ``Crash(report=True)`` term."""
        return self._reports is not None

    @property
    def reports_cut(self) -> int:
        """The crash reports the 2,000-line cap cut (see `logprobe._reports`)."""
        return 0 if self._reports is None else self._reports.reports_cut

    def settle(self) -> list[LogEntry]:
        """The end of a read: the matched lines held for a crash report.

        With a ``Crash(report=True)`` term `judge` holds back the lines that
        may start a report, across the chunks of one read; queue what this
        returns after the read's last chunk. Without such a term it is empty.
        """
        out: list[LogEntry] = []
        if self._reports is not None:
            self._reports.settle(out)
        return out

    def close(self, *, queued: bool) -> int:
        """After `settle`: the end of a read for the charges (see
        `CrashReports.close`); 0 without a report term."""
        return 0 if self._reports is None else self._reports.close(queued=queued)

    def use_sizes(self, sizes: dict[int, int]) -> None:
        """Take the framed bytes of the entries, by ``id()``, from the reader.

        With a ``Crash(report=True)`` term the held lines are charged by them
        (`Feeder.line_sizes`); an entry not in ``sizes`` is measured by its
        text.
        """
        self._sizes = sizes

    def _judge_reports(
        self,
        reports: CrashReports,
        segments: Iterable[Segment],
        cause: str | None,
    ) -> list[Segment]:
        """`judge` with a ``Crash(report=True)`` term.

        Every line gets its display package and its owners when it is judged,
        so a line held for a report keeps those of the list it was judged with.
        """
        out: list[Segment] = []
        kept: list[LogEntry] = []
        for segment in segments:
            if isinstance(segment, Gap):
                reports.end(kept)
                if kept:
                    out.append(kept)
                    kept = []
                out.append(segment)
            elif isinstance(segment, Excluded):
                for entry in segment.entries:
                    reports.excluded(entry, kept)
            else:
                sizes = self._sizes
                for entry in segment:
                    matched, unknown = self._verdict(entry, cause)
                    self._fill(entry, unknown=unknown)
                    size = sizes.get(id(entry))
                    reports.take(entry, kept, matched=matched, size=size)
        if kept:
            out.append(kept)
        return out

    def _verdict(self, entry: LogEntry, cause: str | None) -> tuple[bool, bool]:
        """The verdict of one line, counted as `judge` counts it, and whether
        it was judged without its app (counted in `unattributed`)."""
        uid = entry.uid
        if uid is not None and uid % _APP_ID_MODULUS >= _FIRST_ISOLATED_APP_ID:
            self._isolated += 1
        if (uid is not None and uid % _APP_ID_MODULUS in self._left) or (
            verdict := self._judge(entry)
        ) is None:
            self._count_unattributed(self._cause(entry, cause))
            return bool(self._judge_blind(entry)), True
        self._tally(entry)
        return bool(verdict), False

    def _member(self, entry: LogEntry, names: frozenset[str]) -> bool | None:
        uid = entry.uid
        if uid is None:
            return False
        app_id = uid % _APP_ID_MODULUS
        owners = self._owners.get(app_id)
        if owners is not None:
            return not names.isdisjoint(owners)
        if not _FIRST_APP_ID <= app_id < _LAST_APP_ID:
            return False
        if app_id in self._absent:
            # Rule 7: no list is taken for it (`needs_list` skips it), so a
            # line that is not older than the boundary stays undecided.
            return False if self._before_list(entry) else None
        if self._explained(entry, app_id):
            return False
        return None

    def _ambiguous(self, entry: LogEntry) -> bool:
        """Whether the latest list makes ``entry``'s app id ambiguous (see
        `_owned_by`); asked only for a line a watched package owns."""
        uid = entry.uid
        if uid is None:
            return False
        owned = self._owned.get(uid % _APP_ID_MODULUS)
        return owned is not None and owned[1]

    def _tally(self, entry: LogEntry) -> None:
        """Count a decided line under the rule that decided its app id."""
        uid = entry.uid
        if uid is None:
            return
        app_id = uid % _APP_ID_MODULUS
        listed = self._listed
        counts = self._counts
        if app_id in self._owners:
            tally = counts.seen
        elif listed is not None and app_id in listed:
            tally = counts.others  # also a system uid, for a later owner
        elif not _FIRST_APP_ID <= app_id < _LAST_APP_ID:
            # Rule 3: a later list may show a watched package under this
            # (system) uid.
            tally = counts.unknown
        elif self._before_list(entry):
            tally = counts.early
        elif app_id in self._absent:
            tally = counts.absent
        else:  # no list explains it; a term without packages settled the line
            tally = counts.unknown
        tally[app_id] = tally.get(app_id, 0) + 1

    def _explained(self, entry: LogEntry, app_id: int) -> bool:
        """Whether the latest list explains an app id that no watched package has.

        It does when the list names the app id, or when the line was logged
        before the list began (the app was removed before that).
        """
        listed = self._listed
        return listed is not None and (app_id in listed or self._before_list(entry))

    def _before_list(self, entry: LogEntry) -> bool:
        """Whether a list succeeded and ``entry`` was logged before `boundary`."""
        boundary = self.boundary
        return (
            boundary is not None
            and self._listed is not None
            and entry.logged_at.timestamp() < boundary
        )

    def _cause(self, entry: LogEntry, cause: str | None) -> str:
        """Why ``entry`` (a line `judge` could not decide) has no verdict."""
        uid = entry.uid
        if uid is not None and uid % _APP_ID_MODULUS in self._left:
            return "its uid belonged to a watched package until a recent package list"
        if uid is not None and uid % _APP_ID_MODULUS in self._absent:
            return (
                "the app of its uid could not be checked: the package list taken "
                "after the line was read did not name the uid"
            )
        if cause is not None:
            return cause
        if self._blind:
            return "the last package list failed"
        return "the package list taken for its read no longer names its uid"

    def _count_unattributed(self, cause: str) -> None:
        self._unattributed += 1
        if self._unattributed_told:
            return
        self._unattributed_told = True
        self._messages.append(
            (
                logging.WARNING,
                f"{self._serial}: lines whose app could not be determined are "
                f"counted as unattributed (first: {cause})",
            )
        )

    def _fill(self, entry: LogEntry, *, unknown: bool) -> None:
        """Set the display package and the owners of an entry about to be delivered.

        ``unknown``: the line was judged without its app (see the class).
        """
        uid = entry.uid
        if uid is None or unknown:
            _set_unknown(entry)
            return
        app_id = uid % _APP_ID_MODULUS
        name = self._display.get(app_id)
        if name is not None:
            # Nobody has seen the entry yet, so filling the display field of
            # the frozen record cannot be observed from outside.
            object.__setattr__(entry, "package", name)
        _set_owners(entry, self._owned.get(app_id), listed=self._listed_line(entry))

    def _listed_line(self, entry: LogEntry) -> bool:
        """Whether ``entry`` was logged before the first successful list ended.

        Without a cutoff time (none yet, or no usable bound) every line
        counts as logged before; with ``since="now"`` on the first
        connection (cutoff False) none does, and its time is not looked at.
        Otherwise a line whose time has no zone, or cannot be compared,
        cannot be placed: it counts as logged before.
        """
        cutoff = self._cutoff
        if cutoff is False and self._reconnected:
            cutoff = self._marker_cutoff
        if cutoff is None or cutoff is True:
            return True
        if cutoff is False:
            return False
        logged = entry.logged_at
        if not has_zone(logged):
            return True
        try:
            return logged < cutoff
        except OverflowError:
            return True


def _bound(seconds: float) -> datetime | bool:
    """``seconds`` (epoch) as an aware time; True (every line) when no date
    can hold it."""
    try:
        return datetime.fromtimestamp(seconds, UTC)
    except (OverflowError, ValueError, OSError):
        return True
