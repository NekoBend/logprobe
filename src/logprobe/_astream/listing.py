"""The package list of one device, taken on a task or by the reader."""

from __future__ import annotations

import asyncio
import contextlib
from functools import partial
from time import perf_counter
from typing import TYPE_CHECKING, Any, cast

from .. import _adb, _attribution, _marks
from .._attribution import Listed
from .._errors import LogprobeError
from .._stream import (
    _LIST_CUT,
    _STOPPED_LISTING,
    _end_list,
    _flush_overran,
    _judge_read,
    _list_cancelled,
    _list_is_due,
    _list_limit_of,
    _list_too_late,
    _list_wait_step,
    _listing_wait_step,
    _scheduled_late,
    _settle_failed,
    _take_listing,
    _Unit,
)
from .state import _LOG, _AListing, _run_command

if TYPE_CHECKING:
    from collections.abc import Callable

    from .._attribution import ListJob
    from .._feed import Segment
    from .state import _ACore, _AUnit


# -- the package list (see the blocking reader) -------------------------------------


async def _take_list(
    core: _ACore,
    unit: _Unit,
    deadline: float,
    cancelled: Callable[[], bool],
    *,
    late: str = _LIST_CUT,
    starting: bool = False,
) -> str | None:
    """Take the device's package list (see the blocking `_take_list`).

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
            result = await _run_command(core, unit, job.argv, limit, cancelled)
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
    job.finished_at = perf_counter()
    return _end_list(unit, job)


async def _list_for_read(
    core: _ACore, unit: _AUnit, segments: list[_attribution.Segment], deadline: float
) -> str | None:
    """Get a list for a read whose ``segments`` need one (see the blocking one)."""
    if unit.alisting is not None:
        cause = await _wait_listing(core, unit, deadline)
        attributor = unit.attributor
        assert attributor is not None  # noqa: S101
        if cause is not None or not attributor.needs_list(segments):
            return cause
    while True:
        step = _list_wait_step(core, unit, deadline)
        if step is None:
            break
        if isinstance(step, str):
            return step
        await asyncio.sleep(step)
    end = min(deadline, perf_counter() + _marks.COMMAND_LIMIT)
    return await _take_list(core, unit, end, _list_cancelled(core, unit, end))


async def _run_listing(
    core: _ACore, unit: _Unit, job: ListJob, deadline: float
) -> None:
    """The task of the regular list: run the commands of ``job`` by ``deadline``.

    A command cut by the stop flag or by the deadline fails the list as late.
    After a kill the outcome is not used. After a stop a list that succeeded
    (its last command ended before the stop could cut it) is still handed over
    as the reader ends if this task is done by then (`_settle_listing`); a
    failed one, a command cut short by the stop included, is discarded. The
    pacing to the next list counts from when the first command starts.
    """

    def cancelled() -> bool:
        return core.cancelled() or perf_counter() >= deadline

    job.started = perf_counter()
    while not job.finished:
        limit = deadline - perf_counter()
        if limit <= 0:
            job.fail(_scheduled_late())
            break
        try:
            result = await _run_command(core, unit, job.argv, limit, cancelled)
        except (_adb.Cancelled, TimeoutError):
            job.fail(_scheduled_late())
        except (LogprobeError, OSError) as error:
            job.fail(f"failed ({error})")
        else:
            job.take(result.exit_status, result.stdout, result.stderr)
    job.finished_at = perf_counter()


def _start_listing(core: _ACore, unit: _AUnit) -> None:
    """Start the regular list as a task of its own; the reader goes on."""
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    now = perf_counter()
    job = attributor.list_started(now)
    task = asyncio.create_task(
        _run_listing(core, unit, job, now + _marks.COMMAND_LIMIT),
        name=f"logprobe-list-{unit.serial}",
    )
    unit.alisting = _AListing(job, task)


def _collect_listing(core: _ACore, unit: _AUnit) -> bool:
    """Hand a regular list whose task is done to the attributor.

    Returns False while the list runs, True when none runs (any more).

    Raises:
        Exception: The task failed unexpectedly (a bug).
    """
    listing = unit.alisting
    if listing is None:
        return True
    if not listing.task.done():
        return False
    unit.alisting = None
    listing.task.result()
    _take_listing(core, unit, listing.job)
    return True


async def _wait_listing(core: _ACore, unit: _AUnit, deadline: float) -> str | None:
    """Wait for the regular list that runs, for a read (see the blocking one)."""
    while True:
        step = _listing_wait_step(core, unit, deadline)
        if isinstance(step, str):
            return step
        if _collect_listing(core, unit):
            return None
        listing = unit.alisting
        assert listing is not None  # noqa: S101
        await asyncio.wait((listing.task,), timeout=step)


def _tend_listing(core: _ACore, unit: _AUnit) -> None:
    """Hand over a regular list that ended, and start the next one when it is due."""
    if _collect_listing(core, unit) and _list_is_due(core, unit):
        _start_listing(core, unit)


def _cancel_once(task: asyncio.Task[Any]) -> None:
    """Cancel ``task`` unless it is done or being cancelled already.

    A second cancel would cut the task's own cleanup short (`_cancellable`
    awaits its child task after the first one).
    """
    if not task.done() and not task.cancelling():
        task.cancel()


def _settle_listing(
    core: _ACore, unit: _AUnit, error: LogprobeError | None
) -> LogprobeError | None:
    """The reader ends: hand over a regular list whose task is done already.

    As the blocking `_settle_listing`: not after a kill, after a stop only a
    list that succeeded, and a task that failed is left to `_drop_listing`.
    Returns the reader's error, or the handover's unexpected failure when the
    reader has none (`_settle_failed`).
    """
    listing = unit.alisting
    if listing is None:
        return error
    task = listing.task
    if not task.done() or task.cancelled() or task.exception() is not None:
        return error
    unit.alisting = None
    try:
        _take_listing(core, unit, listing.job)
    except Exception as failure:  # noqa: BLE001  (a bug; the reader still ends)
        return _settle_failed(unit, error, failure)
    return error


def _drop_listing(unit: _AUnit) -> asyncio.Task[None] | None:
    """The reader ends: cancel the regular list's task and return it.

    Its outcome is never used. The caller awaits the task when it can; until
    the task is done it stays in ``unit.dropped``, for `AsyncLogStream._reap`.
    """
    listing = unit.alisting
    if listing is None:
        return None
    unit.alisting = None
    task = listing.task
    unit.dropped = task
    _cancel_once(task)
    task.add_done_callback(partial(_report_left, unit.serial))
    return task


def _report_left(serial: str, task: asyncio.Task[None]) -> None:
    """Log the unexpected failure of a regular list's task that was dropped.

    The done callback of the task once its reader ended: nobody else takes
    its exception. A log handler that fails here is not passed on to the
    event loop's exception handler.
    """
    if task.cancelled():
        return
    error = task.exception()
    if error is not None:
        with contextlib.suppress(Exception):
            _LOG.error(
                "%s: the regular package list failed after the reader had ended",
                serial,
                exc_info=error,
            )


async def _judged(
    core: _ACore, unit: _AUnit, segments: list[Segment], received: float
) -> list[Segment]:
    """One routed chunk of a read, judged (see the blocking `_judged`)."""
    if core.outbox.killed:
        return []
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    judged = cast("list[_attribution.Segment]", segments)
    cause: str | None = None
    if attributor.needs_list(judged, running=unit.alisting is not None):
        # Counted before the wait, and its time added even when the task is
        # cancelled during it.
        unit.count_list_wait(received)
        paused = perf_counter()
        try:
            cause = await _list_for_read(
                core, unit, judged, received + _attribution.LIST_WAIT
            )
        finally:
            unit.list_waited += perf_counter() - paused
        if core.outbox.killed:
            return []
        _flush_overran(core, unit, cause)
    return _judge_read(unit, judged, cause)
