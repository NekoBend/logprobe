"""Read what a device's logcat holds right now and return it as entries.

Before ``logcat -d`` the device's API level is read once (``getprop
ro.build.version.sdk``): on Android 8.0 to 9 isolated uid names start at 99000,
not 90000 (see :mod:`logprobe._parse.uid`). A level that cannot be read keeps
90000.

With a condition on the app (``Package``), the device's package list is read
once before ``logcat -d`` (``pm list packages -U``, or ``dumpsys package
packages`` where ``-U`` is unknown), and the lines are judged by it alone.
"""

from __future__ import annotations

import logging
import math
import sys
from collections import deque
from datetime import datetime
from time import monotonic
from typing import TYPE_CHECKING, Final

from logprobe import _adb, _marks
from logprobe._adb.limits import DEFAULT_TIMEOUT
from logprobe._attribution import Listed, ListJob, dump_judge
from logprobe._errors import DumpTimeoutError, LogprobeError, command_failed
from logprobe._feed import Excluded, Feeder
from logprobe._parse.uid import isolated_start
from logprobe._records import DumpResult, Gap
from logprobe._resume import SDK_COMMAND, read_sdk, since_time_arg, t_arg

if TYPE_CHECKING:
    from collections.abc import Callable

    from logprobe._adb import ShellEvent, ShellResult
    from logprobe._attribution import DumpFilter
    from logprobe._conditions import Condition
    from logprobe._entry import LogEntry
    from logprobe._feed import Chunk

    #: Keeps the entries a condition on the app accepts, with their package.
    type Keep = DumpFilter

#: Seconds without any byte from the device after which a dump gives up.
#: ``logcat -d`` prints from memory and exits, so a connection this quiet is
#: stuck; the limit is per wait, not for the whole dump, which may be long.
IDLE_TIMEOUT: Final = 30.0
#: How many bytes of the command's stderr go into an error.
_STDERR_TAIL: Final = 2000
_LOG = logging.getLogger(__name__)


def _never() -> bool:
    """A ``cancelled`` callback that never cancels.

    Passing any callback makes the adb layer cut every wait into short slices
    (so Ctrl-C is delivered promptly on Windows too); nothing here cancels.
    """
    return False


def _open(
    address: _adb.ServerAddress,
    serial: str,
    argv: list[str],
    timeout: float = DEFAULT_TIMEOUT,
    cancelled: Callable[[], bool] = _never,
) -> _adb.ShellStream:
    """Open the shell connection that runs ``argv`` on the device.

    ``timeout`` limits each step of the handshake, as without a dump timeout;
    ``cancelled`` (the dump's deadline) ends a wait within a slice.
    """
    return _adb.open_shell(address, serial, argv, timeout=timeout, cancelled=cancelled)


def _decode_tail(tail: bytearray) -> str:
    """Decode a byte tail, dropping a multi-byte character the cut split."""
    start = 0
    while start < min(3, len(tail)) and 0x80 <= tail[start] <= 0xBF:
        start += 1
    return bytes(tail[start:]).decode("utf-8", "replace")


def needs_list(condition: Condition | None) -> bool:
    """Whether the dump must read the package list first (a ``Package`` term)."""
    return condition is not None and condition._has_package()  # noqa: SLF001


def take_ran(job: ListJob, ran: ShellResult | TimeoutError) -> None:
    """Give ``job`` what running its command gave: the result, or the timeout.

    A command that took longer than ``_marks.COMMAND_LIMIT`` ends the job as
    failed, with what it had written to stderr by then.
    """
    if isinstance(ran, TimeoutError):
        stderr = ran.stderr if isinstance(ran, _adb.CommandTimeoutError) else b""
        job.fail(f"did not finish within {_marks.COMMAND_LIMIT:g} seconds", stderr)
    else:
        job.take(ran.exit_status, ran.stdout, ran.stderr)


def package_filter(serial: str, condition: Condition, job: ListJob) -> Keep:
    """The filter of a dump from its finished list job; logs the job's messages.

    Raises:
        LogprobeError: ``device_command_failed`` when the list failed;
            ``details`` has ``serial``, ``command``, ``exit_status`` and
            ``stderr`` (its last lines).
    """
    outcome = job.outcome
    if not isinstance(outcome, Listed):
        reason = "did not finish" if outcome is None else outcome.reason
        exit_status = None if outcome is None else outcome.exit_status
        raise command_failed(
            serial, list(job.argv), exit_status, job.stderr, outcome=reason
        )
    keep, messages = dump_judge(condition, outcome.uids, serial)
    for level, message in messages:
        _LOG.log(level, message)
    return keep


def isolated_start_of(serial: str, result: ShellResult | None) -> int:
    """The device's isolated uid start from the result of `SDK_COMMAND`.

    ``result`` is None when the command took longer than its limit. A level
    that cannot be read gives 90000, and a DEBUG line says why.
    """
    sdk, reason = read_sdk(result)
    if sdk is None:
        _LOG.debug(
            "could not read the API level of %s (%s); isolated uid names are "
            "read as on Android 10 and later",
            serial,
            reason,
        )
    return isolated_start(sdk)


def command_limit(deadline: Deadline, limit: float) -> tuple[float, bool]:
    """The time limit of a command within the dump's deadline, and whether the
    deadline supplied it rather than ``limit``.

    Both come from one read of the clock, so they always agree: when the
    deadline supplied the limit, the command's timeout is the dump's.
    """
    left = deadline.left()
    if left is None or left > limit:
        return limit, False
    return max(0.001, left), True


def _read_isolated_start(
    address: _adb.ServerAddress, serial: str, deadline: Deadline
) -> int:
    """Read the device's API level, within ``COMMAND_LIMIT`` and the deadline.

    A command that fails or takes longer than its limit keeps 90000; an error
    of the adb server or the device fails the dump, as in the other steps.

    Raises:
        DumpTimeoutError: The dump's ``timeout`` passed meanwhile.
        LogprobeError: The device or the adb server failed.
    """
    result: ShellResult | None
    seconds, by_deadline = command_limit(deadline, _marks.COMMAND_LIMIT)
    try:
        result = _adb.run_shell(
            address,
            serial,
            SDK_COMMAND,
            seconds,
            _never,
            max_output=_adb.COMMAND_OUTPUT_LIMIT,
        )
    except TimeoutError:
        if by_deadline or deadline.passed():
            raise overall_timeout(deadline.seconds or 0.0) from None
        result = None
    return isolated_start_of(serial, result)


def _take_list(address: _adb.ServerAddress, serial: str, deadline: Deadline) -> ListJob:
    """Read the device's package list; each command gets ``COMMAND_LIMIT``.

    Raises:
        DumpTimeoutError: The dump's ``timeout`` passed meanwhile.
    """
    job = ListJob()
    while not job.finished:
        if deadline.passed():
            raise overall_timeout(deadline.seconds or 0.0)
        ran: ShellResult | TimeoutError
        try:
            ran = _adb.run_shell(
                address,
                serial,
                job.argv,
                deadline.cap(_marks.COMMAND_LIMIT),
                _never,
                max_output=_adb.COMMAND_OUTPUT_LIMIT,
            )
        except TimeoutError as error:
            if deadline.passed():
                raise overall_timeout(deadline.seconds or 0.0) from None
            ran = error
        take_ran(job, ran)
    return job


def result_of(
    serial: str, collector: Collector, error: LogprobeError | TimeoutError | None
) -> DumpResult:
    """The `DumpResult` of a snapshot from its collector and its error.

    The error's traceback, and those of the errors it was raised from
    (``__cause__``), are dropped: they would keep the read's frames, and its
    whole log history, alive with the result. A context the error hides
    (``from None``) is dropped too. A context it shows may be the caller's
    own exception (a snapshot taken in an ``except`` block), so it is left
    as it is.
    """
    seen: set[int] = set()
    link: BaseException | None = error
    while link is not None and id(link) not in seen:
        seen.add(id(link))
        link.__traceback__ = None
        if link.__suppress_context__:
            link.__context__ = None
        link = link.__cause__
    return DumpResult(
        serial=serial,
        entries=collector.collected(),
        ended=collector.ended and error is None,
        limited=collector.limited,
        error=error,
        reports_cut=collector.reports_cut,
    )


def idle_timeout(entries: tuple[LogEntry, ...] = ()) -> DumpTimeoutError:
    """The error for a device that sent nothing for ``IDLE_TIMEOUT`` seconds."""
    return DumpTimeoutError(
        f"the device sent no output for {IDLE_TIMEOUT:g} seconds", entries
    )


def overall_timeout(
    seconds: float, entries: tuple[LogEntry, ...] = ()
) -> DumpTimeoutError:
    """The error for a dump that did not finish within its ``timeout``."""
    return DumpTimeoutError(
        f"the dump did not finish within {seconds:g} seconds", entries
    )


def check_limits(timeout: object, max_entries: object, keep: object) -> bool:
    """Check ``timeout``, ``max_entries`` and ``keep``; True for ``"newest"``.

    Raises:
        TypeError: A value has the wrong type (a bool is not a number).
        ValueError: ``timeout`` is NaN, infinite, zero or negative,
            ``max_entries`` is below 1, or ``keep`` is another string.
    """
    if timeout is not None:
        if isinstance(timeout, bool) or not isinstance(timeout, int | float):
            msg = f"timeout must be a number of seconds, not {type(timeout).__name__}"
            raise TypeError(msg)
        try:
            seconds = float(timeout)
        except OverflowError:  # an int beyond the range of a float
            seconds = math.inf
        if not math.isfinite(seconds) or seconds <= 0:
            msg = f"timeout must be a finite number of seconds above 0, got {timeout}"
            raise ValueError(msg)
    if max_entries is not None:
        if type(max_entries) is not int:
            msg = f"max_entries must be an int, not {type(max_entries).__name__}"
            raise TypeError(msg)
        if max_entries < 1:
            msg = f"max_entries must be at least 1, got {max_entries}"
            raise ValueError(msg)
    if not isinstance(keep, str):
        msg = f"keep must be 'oldest' or 'newest', not {type(keep).__name__}"
        raise TypeError(msg)
    if keep not in {"oldest", "newest"}:
        msg = f"keep must be 'oldest' or 'newest', got {keep!r}"
        raise ValueError(msg)
    return keep == "newest"


def check_since(since: object, tail: int | None) -> datetime | None:
    """Check a dump's ``since``: None or a timezone-aware datetime.

    Raises:
        TypeError: ``since`` is neither.
        ValueError: ``since`` is naive, or comes with ``tail``.
    """
    if since is None:
        return None
    if not isinstance(since, datetime):
        msg = (
            "since must be a timezone-aware datetime or None, "
            f"not {type(since).__name__}"
        )
        raise TypeError(msg)
    since_time_arg(since)  # raises for a naive one
    if tail is not None:
        msg = "since and tail cannot be combined: pass one of them"
        raise ValueError(msg)
    return since


def dump_argv(
    tail: int | None,
    since: datetime | None,
    buffers: tuple[str, ...] | None = None,
) -> list[str]:
    """The ``logcat -d`` command line, with ``-t`` or ``-T`` and ``-b`` (checked
    values)."""
    return _adb.logcat_argv(
        dump=True,
        tail=tail,
        t=None if since is None else t_arg(since),
        buffers=buffers,
    )


class Deadline:
    """The whole-call ``timeout`` of a dump, on the ``monotonic`` clock."""

    def __init__(self, seconds: float | None, start: float | None = None) -> None:
        """``start``: when the call began (``monotonic``); now by default."""
        self.seconds = seconds
        began = monotonic() if start is None else start
        self.at = None if seconds is None else began + seconds

    def left(self) -> float | None:
        """Seconds left (zero or less once passed); None without a timeout."""
        return None if self.at is None else self.at - monotonic()

    def passed(self) -> bool:
        left = self.left()
        return left is not None and left <= 0

    def until(self, limit: float) -> float | None:
        """The ``monotonic`` time ``limit`` seconds from now, or the deadline
        when that comes first; None without a timeout."""
        if self.at is None:
            return None
        return min(self.at, monotonic() + limit)

    def cancelled(self) -> Callable[[], bool]:
        """The ``cancelled`` callback of the adb client: true once passed."""
        return _never if self.at is None else self.passed

    def cap(self, limit: float) -> float:
        """``limit``, or the time left when that is shorter (at least a little)."""
        left = self.left()
        return limit if left is None else max(0.001, min(limit, left))


class Collector:
    """What a dump has read so far, and the result once the command ended.

    The blocking and the asyncio dump feed it their output, so the two keep
    the same entries and map the exit status to the same error. How they
    read (time limits, protocol errors) stays with each of them.

    Args:
        serial: The device's serial number, for the entries and the errors.
        condition: A condition the entries must match.
        keep: With a condition on the app, the filter from the package list
            (`package_filter`); the feeder then passes every line to it.
        since: Lines logged before this time (aware) are left out; see
            `Feeder`.
    """

    def __init__(
        self,
        serial: str,
        condition: Condition | None,
        keep: Keep | None = None,
        *,
        max_entries: int | None = None,
        newest: bool = False,
        since: datetime | None = None,
    ) -> None:
        self._serial = serial
        self._feeder = Feeder(
            serial, condition=condition, since=since, keep_history=False
        )
        self._keep = keep
        self._limit = max_entries
        self._newest = newest
        # The newest N need a ring; the oldest N stop the reading once full.
        self._entries: list[LogEntry] | deque[LogEntry] = (
            deque(maxlen=min(max_entries, sys.maxsize))
            if newest and max_entries is not None
            else []
        )
        self._stderr = bytearray()
        # True once logcat exited with status 0 and everything was read.
        self.ended = False
        self._matched = 0  # entries that matched, kept or not
        self._stopped = False  # the read stopped at max_entries

    def use_filter(self, keep: Keep | None) -> None:
        """Take the filter of a condition on the app, once the list is read."""
        self._keep = keep

    def use_isolated_start(self, start: int) -> None:
        """Read isolated uid names with ``start`` (the device's API level said
        it); call it before the first output."""
        self._feeder.use_isolated_start(start)

    @property
    def limited(self) -> bool:
        """Whether ``max_entries`` cut the list: more entries matched than it
        keeps, or the read stopped once it had them (so more may have)."""
        limit = self._limit
        return self._stopped or (limit is not None and self._matched > limit)

    @property
    def reports_cut(self) -> int:
        """The reports the 2,000-line cap cut (see `logprobe._reports`)."""
        keep = self._keep
        return self._feeder.reports_cut + (0 if keep is None else keep.reports_cut)

    @property
    def full(self) -> bool:
        """With ``max_entries`` and the oldest kept: the first N are in."""
        limit = self._limit
        return limit is not None and not self._newest and len(self._entries) >= limit

    def collected(self) -> tuple[LogEntry, ...]:
        """The entries so far, at most ``max_entries`` (for an error)."""
        return tuple(self._result())

    def _result(self) -> list[LogEntry]:
        entries = self._entries
        if isinstance(entries, deque):
            return list(entries)
        limit = self._limit
        return entries if limit is None or len(entries) <= limit else entries[:limit]

    def take(self, kind: str, data: bytes) -> None:
        """Take one ``("stdout", bytes)`` or ``("stderr", bytes)`` event."""
        if kind == "stdout":
            self._collect(self._feeder.feed(data))
        else:
            self._stderr += data
            del self._stderr[:-_STDERR_TAIL]

    def take_all(self, events: list[ShellEvent]) -> None:
        """Take the events of one receive, its stdout in one piece.

        A device may send every line in a packet of its own; feeding them
        together costs much less than one by one.
        """
        out: list[bytes] = []
        for kind, data in events:
            if kind == "stdout":
                out.append(data)
            else:
                self.take(kind, data)
        output = b"".join(out)
        if output:
            self.take("stdout", output)

    def finish(self, status: int | None) -> list[LogEntry]:
        """Return the entries, given the command's exit status.

        The final line without a line feed is kept only on status 0.

        Raises:
            LogprobeError: ``device_lost`` if ``status`` is None (the connection
                closed without an exit status) or ``logcat_failed`` if it is
                not 0.
        """
        serial = self._serial
        if status is None:
            raise LogprobeError(
                "device_lost",
                f"the connection to {serial} closed before logcat finished",
                {"serial": serial},
            )
        if status != 0:
            raise LogprobeError(
                "logcat_failed",
                f"logcat on {serial} exited with status {status}",
                {
                    "serial": serial,
                    "exit_status": status,
                    "stderr": _decode_tail(self._stderr),
                },
            )
        self._collect(self._feeder.finish())
        self.ended = True
        return self._result()

    def cut(self) -> list[LogEntry]:
        """The first ``max_entries`` entries, when the reading stopped there."""
        self._stopped = True
        return self._result()

    def tell_later_gaps(self) -> None:
        """Log the count of the gaps after the first of each reason (see `Feeder`)."""
        self._feeder.tell_later_gaps()

    def _collect(self, chunks: list[Chunk]) -> None:
        keep = self._keep
        reporting = keep is not None and keep.reporting
        for number, chunk in enumerate(chunks):
            for segment in chunk.segments:
                if isinstance(segment, list):
                    kept = segment if keep is None else keep(segment)
                    self._matched += len(kept)
                    self._entries.extend(kept)
                elif reporting and keep is not None:
                    # The reports: a gap ends one, and so may a line
                    # older than since; both may release held matched lines.
                    if isinstance(segment, Gap):
                        self._keep_all(keep.end())
                    elif isinstance(segment, Excluded):
                        self._keep_all(keep.excluded(segment.entries))
            if self.full:
                if reporting and keep is not None:
                    _judge_rest(keep, chunks[number + 1 :])
                return  # the rest is not needed
        if reporting and keep is not None:
            self._keep_all(keep.settle())  # the end of this read

    def _keep_all(self, kept: list[LogEntry]) -> None:
        self._matched += len(kept)
        self._entries.extend(kept)


def _judge_rest(keep: Keep, chunks: list[Chunk]) -> None:
    """Judge the rest of a read whose entries are no longer kept.

    With a report term the filter of a condition on the app
    still sees the read to its end, so that it counts the reports the
    cap cuts in it (`DumpResult.reports_cut`), as a filter without a package
    term does; the read is the last one the dump takes.
    """
    for chunk in chunks:
        for segment in chunk.segments:
            if isinstance(segment, list):
                keep(segment)
            elif isinstance(segment, Gap):
                keep.end()
            elif isinstance(segment, Excluded):
                keep.excluded(segment.entries)
    keep.settle()


def _set_up(
    address: _adb.ServerAddress,
    serial: str,
    condition: Condition | None,
    deadline: Deadline,
) -> tuple[Keep | None, int]:
    """Check the device, read its API level and the package list if needed.

    Returns the filter of a condition on the app (None without one) and the
    start of the device's isolated uids.

    Raises:
        DumpTimeoutError: The dump's ``timeout`` ran out meanwhile.
        LogprobeError: As `run_dump`.
    """
    try:
        _adb.require_shell_v2(
            address,
            serial,
            deadline.cap(DEFAULT_TIMEOUT),
            cancelled=deadline.cancelled(),
        )
        start = _read_isolated_start(address, serial, deadline)
        if condition is None or not needs_list(condition):
            return None, start
        job = _take_list(address, serial, deadline)
        return package_filter(serial, condition, job), start
    except (LogprobeError, TimeoutError, _adb.Cancelled) as error:
        # Whatever failed as the time ran out is the dump's timeout.
        if deadline.passed() and not isinstance(error, DumpTimeoutError):
            raise overall_timeout(deadline.seconds or 0.0) from error
        raise


def run_dump(
    address: _adb.ServerAddress,
    serial: str,
    condition: Condition | None,
    tail: int | None,
    *,
    deadline: Deadline | None = None,
    max_entries: int | None = None,
    newest: bool = False,
    since: datetime | None = None,
    buffers: tuple[str, ...] | None = None,
    collector: Collector | None = None,
) -> list[LogEntry]:
    """Run ``logcat -d`` on the device and return the entries ``condition`` keeps.

    The device's API level is read first, and a condition on the app reads the
    package list then. With ``max_entries`` the oldest N are returned, and the
    reading stops once they are in; with ``newest`` the newest N, after
    reading everything. With ``since`` (checked by `check_since`) logcat
    starts at that time (``-T``) and the lines older than it are left out. An
    error carries the entries collected by then (``entries``).

    Raises:
        DumpTimeoutError: If the device sent nothing for ``IDLE_TIMEOUT``
            seconds, or the dump did not finish within ``timeout``.
        LogprobeError: ``adb_error`` (no ``shell_v2``, or a protocol violation),
            ``logcat_failed`` (non-zero exit status), ``device_lost`` (the
            connection closed without an exit status) or
            ``device_command_failed`` (the package list failed).
    """
    deadline = Deadline(None) if deadline is None else deadline
    argv = dump_argv(tail, since, buffers)
    seconds = deadline.seconds or 0.0
    keep, start = _set_up(address, serial, condition, deadline)
    collector = collector or Collector(
        serial, condition, max_entries=max_entries, newest=newest, since=since
    )
    collector.use_filter(keep)
    collector.use_isolated_start(start)
    try:
        # Each step of the handshake keeps its own limit, within the time left;
        # it fails as without a timeout, unless the time ran out meanwhile.
        stream = _open(
            address, serial, argv, deadline.cap(DEFAULT_TIMEOUT), deadline.cancelled()
        )
    except (LogprobeError, TimeoutError, _adb.Cancelled) as error:
        collector.tell_later_gaps()
        if deadline.passed():
            raise overall_timeout(seconds) from error
        raise
    try:
        with stream:
            if deadline.at is None:
                stream.set_timeout(IDLE_TIMEOUT)  # per receive, as without a limit
            # Decoded output and a known end come back before any new receive,
            # so what is on hand is never thrown away.
            while True:
                if deadline.at is not None:
                    # Every receive of this read ends by the earlier of the two.
                    stream.set_deadline(deadline.until(IDLE_TIMEOUT))
                event = stream.read(_never)
                if event is None:
                    break
                collector.take_all([event, *stream.take_decoded()])
                if collector.full:
                    return collector.cut()  # the connection is closed on leaving
            status = stream.exit_status
        return collector.finish(status)
    except DumpTimeoutError:
        raise
    except TimeoutError:
        entries = collector.collected()
        if deadline.passed():
            raise overall_timeout(seconds, entries) from None
        raise idle_timeout(entries) from None
    except LogprobeError as error:
        error.entries = collector.collected()
        raise
    finally:
        collector.tell_later_gaps()  # also when the dump failed or was interrupted
