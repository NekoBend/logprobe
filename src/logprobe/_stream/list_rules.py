"""Decisions about the package list that do no I/O; the asyncio stream uses them too."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

from time import perf_counter
from typing import TYPE_CHECKING, Any, cast

from .. import _adb, _attribution, _marks
from .._adb import TICK
from .._attribution import Listed, ListJob
from .._errors import LogprobeError
from .state import _LOG, _time_left

if TYPE_CHECKING:
    from collections.abc import Callable

    from .._adb import ShellResult
    from .._feed import Segment
    from .state import _Core, _CoreBase, _Unit


# -- the package list --------------------------------------------------------------
#
# With a condition on the app, every read is judged by the device's
# `PackageAttributor` before it is queued. A read with a line whose app the
# latest package list cannot tell waits for a new list first: the reader takes
# it (after the pacing between two lists) and does not receive meanwhile, for
# at most `_attribution.LIST_WAIT` seconds from when the read's bytes arrived.
# The list is also taken again every `_attribution.RECHECK_INTERVAL` seconds
# (the regular list, within `_marks.COMMAND_LIMIT` seconds) beside the
# reader, which goes on reading: the reads meanwhile are judged with the list
# before it. Unless a read waits for it, the reader hands the new list to the
# attributor only at a network-read boundary: before the first network read
# after it ended, or as the reader ends (not after a kill). A read that needs
# a list while the regular list runs waits for that one instead of starting
# another (also while the device is blind, when no new list may start) and
# hands it over when it ends; a list that becomes usable after the read's
# deadline is left for the next network read.
# A read is judged chunk by chunk, and a chunk that waits for a list (that
# one, or its own) is judged with a newer list than the chunks before it. One
# receive is one chunk unless it holds more than `_feed.CHUNK_ENTRIES` lines;
# the asyncio reader judges a network read batch by batch, so there the map
# may change between the batches of one network read. The two readers may
# then deliver different lines, but each counts in ``unattributed`` every line
# it judged with a list that the newer one shows was outdated. (A line of a
# watched app that no list ever named is counted by rule 7 of
# `PackageAttributor` when its verdict depends on its app; it is left out
# uncounted only when it looks older than the boundary.)

# Why the lines of a read were judged without a list, for the first message.
_STOPPED_LISTING = "the stream stopped while it waited for the package list"
_LIST_TOO_LATE = "the package list did not come within the time a read may wait"
_DEADLINE_LISTING = (
    "a deadline of the flush or of the start marker passed while it waited for "
    "the package list"
)
# Why a list command for a read failed when it was cut by a time limit.
_LIST_CUT = "was cut at a time limit of the stream"


def _scheduled_late() -> str:
    """Why the regular list failed when its command took its whole time."""
    return f"did not finish within {_marks.COMMAND_LIMIT:g} seconds"


def _tell(unit: _Unit) -> None:
    """Log the messages of the device's attributor."""
    attributor = unit.attributor
    if attributor is not None:
        for level, text in attributor.take_messages():
            _LOG.log(level, text)


def _judge_read(
    unit: _Unit, segments: list[_attribution.Segment], cause: str | None
) -> list[Segment]:
    """Judge one read's segments with the device's attributor; count the entries."""
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    out = attributor.judge(segments, cause)
    _tell(unit)
    unit.delivered += sum(len(segment) for segment in out if type(segment) is list)
    return cast("list[Segment]", out)


def _list_cause(job: ListJob) -> str | None:
    """None when the list succeeded, else why the waiting lines had no list."""
    outcome = job.outcome
    if isinstance(outcome, Listed):
        return None
    reason = "did not finish" if outcome is None else outcome.reason
    return f"the package list {reason}"


def _list_wait_step(
    core: _CoreBase[Any], unit: _Unit, deadline: float
) -> str | float | None:
    """What a read that needs a list does next, until ``deadline`` (``perf_counter``).

    None: start the list now. A number: sleep that many seconds (at most
    ``TICK``) and ask again. A text: give up and judge the read without a list,
    for that reason (the stream stops, the read has too little time left for
    a list, or a deadline of the device passes during the pacing).
    """
    if core.outbox.stopping:
        return _STOPPED_LISTING
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    now = perf_counter()
    wait = max(attributor.ready_at() - now, 0.0)
    # A list gets at least `LIST_MIN_TIME` of the read's time, or is not
    # started at all: no command is spent on a list that would be cut before
    # the device could answer.
    if deadline - (now + wait) < _attribution.LIST_MIN_TIME:
        return _LIST_TOO_LATE
    left = _list_time_left(core, unit)
    if left is not None and wait >= left:
        return _DEADLINE_LISTING
    return None if wait == 0 else min(TICK, wait)


def _list_time_left(
    core: _CoreBase[Any], unit: _Unit, now: float | None = None
) -> float | None:
    """The seconds until the device's nearest deadline, for a list while reading.

    As `_time_left`, except after the flush marker came back (``done``): the
    lines read before the marker may still use what is left of the budget for
    their list.
    """
    marks = unit.marks
    request = marks.request
    if marks.state == "done" and request is not None:
        waited = core.outbox.backpressure().get(unit.serial, 0.0)
        return request.left(unit.serial, perf_counter() if now is None else now, waited)
    return _time_left(core, unit, now)


def _list_limit(core: _CoreBase[Any], unit: _Unit, deadline: float) -> float:
    """The limit of the next list command while reading; zero or less: none left."""
    return _list_limit_of(core, unit, deadline)[0]


def _list_limit_of(
    core: _CoreBase[Any], unit: _Unit, deadline: float
) -> tuple[float, bool]:
    """The limit of the next list command, and whether the flush budget set it.

    Both come from one reading of the clocks, so the flag says which deadline
    the returned limit is.
    """
    now = perf_counter()
    left = _list_time_left(core, unit, now)
    limit = deadline - now
    if left is not None and left < limit:
        return left, True
    return limit, False


def _list_cancelled(
    core: _CoreBase[Any], unit: _Unit, deadline: float
) -> Callable[[], bool]:
    """The cancel check of a list command while reading.

    True when the stream stops, a deadline of the device passes (the flush
    budget, the start marker's time) or ``deadline`` (``perf_counter``) passes.
    """

    def cancelled() -> bool:
        if core.cancelled() or perf_counter() >= deadline:
            return True
        left = _list_time_left(core, unit)
        return left is not None and left <= 0

    return cancelled


def _list_too_late(core: _CoreBase[Any], unit: _Unit, deadline: float) -> bool:
    """Whether a list for a read is past ``deadline`` or a deadline of the device.

    Checked again when a successful list becomes usable: an answer that came
    after one of them is not used for the read.
    """
    return _list_limit(core, unit, deadline) <= 0


def _flush_overran(core: _CoreBase[Any], unit: _Unit, cause: str | None) -> None:
    """End the flush as ``timed_out`` when its lines got no list within the budget.

    Called after the lines of a read that came before the flush marker waited
    for a list (``cause``: why they got none, None when they got one). The
    flush is ``done`` once its marker is routed; when the budget ran out before
    those lines got their list, the flush did not finish in time after all. A
    read that gave up early (a pacing wait longer than the budget left) leaves
    the flush ``done``: its lines are delivered at once.
    """
    marks = unit.marks
    if cause is None or marks.state != "done" or core.outbox.stopping:
        return  # a stop that came meanwhile does not turn the flush into a timeout
    left = _list_time_left(core, unit)
    if left is not None and left <= 0 and not core.outbox.stopping:
        marks.overran()  # the stop is checked again: it may come while left is read


def _set_boundary(unit: _Unit, result: ShellResult | None) -> None:
    """Set the attributor's boundary from the result of ``date +%s`` (None: timed out).

    A clock that cannot be read leaves the boundary unset; an INFO says so.
    """
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    clock: int | None = None
    if result is None:
        reason = f"it did not finish within {_marks.COMMAND_LIMIT:g} seconds"
    elif result.exit_status is None:
        reason = "it ended without an exit status"
    elif result.exit_status != 0:
        reason = f"exit status {result.exit_status}"
    else:
        clock = _marks.parse_clock(result.stdout)
        shown = result.stdout[:80].decode("utf-8", "replace").strip()
        reason = f"it printed {shown!r}"
    if clock is None:
        _LOG.info(
            "could not read the clock of %s (%s); app lines of removed packages "
            "in the backlog are checked against a new list",
            unit.serial,
            reason,
        )
        return
    attributor.boundary = float(clock)


def _take_list(
    core: _Core,
    unit: _Unit,
    deadline: float,
    cancelled: Callable[[], bool],
    *,
    late: str = _LIST_CUT,
    starting: bool = False,
) -> str | None:
    """Take the device's package list, its commands all before ``deadline``.

    ``deadline`` is a ``perf_counter`` time. Returns None when the list
    succeeded, else why the lines that wait for it get no list. A list whose
    commands run out of time (or, while reading, are cut by a deadline of the
    flush or of the start marker) fails: ``late`` says why. While reading, a
    list that succeeds only after one of those deadlines fails the same way.
    A stop while reading returns at once, leaving the list without an
    outcome; the reader then ends.

    Raises:
        Cancelled: At the start (``starting``): the stream was stopped.
        LogprobeError: At the start: the device or the adb server failed.
    """
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    job = attributor.list_started(perf_counter())
    job.started = perf_counter()
    while not job.finished:
        limit, by_flush = (
            (deadline - perf_counter(), False)
            if starting
            else _list_limit_of(core, unit, deadline)
        )
        if limit <= 0:
            job.fail(late)
            break
        try:
            result = unit.device._run_command(job.argv, limit, cancelled)
        except _adb.Cancelled:
            if starting:
                raise
            if core.outbox.stopping:
                return _STOPPED_LISTING
            job.fail(late)
        except TimeoutError:
            if by_flush and not core.outbox.stopping:  # a stop comes first
                unit.marks.budget_ran_out()
            job.fail(late)
        except (LogprobeError, OSError) as error:
            if starting:
                raise
            job.fail(f"failed ({error})")
        else:
            job.take(result.exit_status, result.stdout, result.stderr)
            late_answer = isinstance(job.outcome, Listed) and not starting
            if late_answer and _list_too_late(core, unit, deadline):
                job.fail(late, result.stderr)
    return _end_list(unit, job)


def _start_list_late() -> str:
    """Why a list at the start failed when its commands ran out of time."""
    return (
        f"did not finish within the {_marks.COMMAND_LIMIT:g} seconds the start "
        "gives the list"
    )


def _end_list(unit: _Unit, job: ListJob) -> str | None:
    """Hand a finished list job to the attributor; see `_take_list` for the result."""
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    attributor.list_done(job, perf_counter())
    _tell(unit)
    return _list_cause(job)


def _list_is_due(core: _CoreBase[Any], unit: _Unit) -> bool:
    """Whether the regular list is due and the pacing lets it start now."""
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    now = perf_counter()
    return (
        not core.outbox.stopping
        and attributor.list_due(now)
        and now >= attributor.ready_at()
    )


def _take_listing(core: _CoreBase[Any], unit: _Unit, job: ListJob) -> None:
    """Hand the job of a regular list that ended to the attributor.

    After a kill nothing is judged or counted any more, so the outcome is not
    used. After a stop only a list that succeeded is: the reader is ending,
    but the lines it judged with the list before may still be counted, and a
    failed list would only make the device blind.
    """
    outbox = core.outbox
    if outbox.killed or (outbox.stopping and not isinstance(job.outcome, Listed)):
        return
    _end_list(unit, job)


def _listing_wait_step(
    core: _CoreBase[Any], unit: _Unit, deadline: float
) -> str | float:
    """How long a read that waits for the regular list waits next, or why it stops.

    A number: wait that many seconds (at most ``TICK``) and look again. A text:
    give up and judge the read without a list, for that reason (the stream
    stops, a deadline of the device passed, or ``deadline``, the read's own
    ``perf_counter`` time, passed).
    """
    if core.outbox.stopping:
        return _STOPPED_LISTING
    left = _list_time_left(core, unit)
    if left is not None and left <= 0:
        return _DEADLINE_LISTING
    now = perf_counter()
    if now >= deadline:
        return _LIST_TOO_LATE
    step = min(TICK, deadline - now)
    return step if left is None else min(step, left)
