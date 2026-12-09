"""The package list of one device, taken on a helper thread or by the reader."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

import contextlib
import threading
import time
from functools import partial
from time import perf_counter
from typing import TYPE_CHECKING, cast

from .. import _adb, _attribution, _marks
from .._attribution import Listed, ListJob
from .._errors import LogprobeError
from .list_rules import (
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
    _take_listing,
)
from .state import _LOG, _failure_of

if TYPE_CHECKING:
    from collections.abc import Callable

    from .._feed import Segment
    from .state import _Core, _Unit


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
    job.finished_at = perf_counter()
    return _end_list(unit, job)


def _list_for_read(
    core: _Core, unit: _Unit, segments: list[_attribution.Segment], deadline: float
) -> str | None:
    """Get a list for a read whose ``segments`` need one; see `_take_list`.

    ``deadline`` is the read's own (``perf_counter``): every wait and command
    ends by then. A regular list that runs is waited for first; when it
    explains the lines, the read takes no list of its own. Otherwise (it
    started before the read arrived, so it may not name a new app) the read
    waits for the pacing and takes one, unless the device is blind.
    """
    if unit.listing is not None:
        cause = _wait_listing(core, unit, deadline)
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
        time.sleep(step)
    end = min(deadline, perf_counter() + _marks.COMMAND_LIMIT)
    return _take_list(core, unit, end, _list_cancelled(core, unit, end))


class _Listing:
    """The regular package list of a device while it runs beside the reader.

    The helper thread (``logprobe-list-<serial>``) runs the commands of
    ``job`` by ``deadline`` (``perf_counter``) and fills the job in; it
    exists only while the list runs. The reader alone hands the job to the
    attributor once the thread ended, also when the reader ends (unless the
    stream was killed; `_settle_listing`). For a list that still runs then,
    the reader sets ``abandoned`` and does not wait: the thread gives up at
    its next check (every ``_adb.TICK`` seconds while it waits for I/O), and
    `LogStream.join` waits for it.

    ``errors`` holds an unexpected failure of the thread (a bug), at most
    one. The reader raises it; once the list is abandoned it is logged
    instead. The thread appends and then looks at ``abandoned``, the reader
    sets ``abandoned`` and then looks at ``errors``, and whoever pops the
    failure reports it (`_report_left`), so it is reported exactly once.
    """

    __slots__ = ("abandoned", "deadline", "errors", "job", "thread")

    def __init__(
        self,
        job: ListJob,
        deadline: float,
        run: Callable[[_Listing], None],
        name: str,
    ) -> None:
        self.job = job
        self.deadline = deadline
        self.abandoned = False
        self.errors: list[Exception] = []
        self.thread = threading.Thread(target=run, args=(self,), name=name, daemon=True)


def _run_listing(core: _Core, unit: _Unit, listing: _Listing) -> None:
    """The helper thread of the regular list: run the commands of its job."""
    try:
        _run_list_commands(core, unit, listing)
    except Exception as error:  # noqa: BLE001  (the reader raises it: a bug ends the stream)
        listing.errors.append(error)
        if listing.abandoned:
            _report_left(unit, listing)


def _report_left(unit: _Unit, listing: _Listing) -> None:
    """Log the unexpected failure of an abandoned list's thread, if it has one.

    A log handler that fails here must not keep the reader from ending (it
    runs on the reader's way out, `_drop_listing`) or fail the helper thread.
    """
    try:
        error = listing.errors.pop()
    except IndexError:
        return
    with contextlib.suppress(Exception):  # the reader must still end
        _LOG.error(
            "%s: the regular package list failed after the reader had ended",
            unit.serial,
            exc_info=error,
        )


def _run_list_commands(core: _Core, unit: _Unit, listing: _Listing) -> None:
    """Run the commands of the regular list's job until it has an outcome.

    A command cut by the stop flag, by ``abandoned`` or by the deadline fails
    the list as late. Once abandoned, or after a kill, the outcome is not used.
    After a stop a list that succeeded (its last command ended before the stop
    could cut it) is still handed over as the reader ends if this thread has
    ended by then (`_settle_listing`); a failed one, a command cut short by
    the stop included, is discarded.
    The pacing to the next list counts from when the first command starts.
    """
    job = listing.job
    deadline = listing.deadline

    def cancelled() -> bool:
        return core.cancelled() or listing.abandoned or perf_counter() >= deadline

    job.started = perf_counter()
    while not job.finished:
        limit = deadline - perf_counter()
        if limit <= 0:
            job.fail(_scheduled_late())
            break
        try:
            result = unit.device._run_command(job.argv, limit, cancelled)
        except (_adb.Cancelled, TimeoutError):
            job.fail(_scheduled_late())
        except (LogprobeError, OSError) as error:
            job.fail(f"failed ({error})")
        else:
            job.take(result.exit_status, result.stdout, result.stderr)
    job.finished_at = perf_counter()


def _start_listing(core: _Core, unit: _Unit) -> None:
    """Start the regular list on its helper thread; the reader goes on.

    A thread that cannot be started (the system has no resources left for
    one) makes a failed list; nothing is left in ``unit.listing`` then.
    """
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    now = perf_counter()
    listing = _Listing(
        attributor.list_started(now),
        now + _marks.COMMAND_LIMIT,
        partial(_run_listing, core, unit),
        f"logprobe-list-{unit.serial}",
    )
    try:
        listing.thread.start()
    except RuntimeError as error:
        listing.job.fail(f"failed (could not start its thread: {error})")
        _take_listing(core, unit, listing.job)
        return
    unit.listing = listing


def _collect_listing(core: _Core, unit: _Unit) -> bool:
    """Hand a regular list whose thread ended to the attributor (`_take_listing`).

    Returns False while the list runs, True when none runs (any more).

    Raises:
        Exception: The helper thread failed unexpectedly (a bug).
    """
    listing = unit.listing
    if listing is None:
        return True
    if listing.thread.is_alive():
        return False
    listing.thread.join()
    unit.listing = None
    if listing.errors:
        raise listing.errors.pop()
    _take_listing(core, unit, listing.job)
    return True


def _wait_listing(core: _Core, unit: _Unit, deadline: float) -> str | None:
    """Wait for the regular list that runs, for a read, until ``deadline``.

    Returns None once the list was handed to the attributor, else why the
    read gives up (see `_listing_wait_step`); the list then goes on. The
    deadlines are looked at before a list that ended is handed over, so a
    list that becomes usable after them is left for the next network read.
    """
    while True:
        step = _listing_wait_step(core, unit, deadline)
        if isinstance(step, str):
            return step
        if _collect_listing(core, unit):
            return None
        listing = unit.listing
        assert listing is not None  # noqa: S101
        listing.thread.join(step)


def _tend_listing(core: _Core, unit: _Unit) -> None:
    """Hand over a regular list that ended, and start the next one when it is due."""
    if _collect_listing(core, unit) and _list_is_due(core, unit):
        _start_listing(core, unit)


def _settle_listing(
    core: _Core, unit: _Unit, error: LogprobeError | None
) -> LogprobeError | None:
    """The reader ends: hand over a regular list whose thread ended already.

    A list that ended between the reader's last look and its end (a flush
    marker came, the connection ended) may count lines the reader judged with
    the list before it; it is handed over as by `_take_listing` (not after a
    kill, and after a stop only when it succeeded). A list that still runs is
    not waited for, and a thread that failed is left to `_drop_listing`.

    Returns the reader's error: ``error``, or when that is None and the
    handover failed unexpectedly (a bug), that failure (`_settle_failed`).
    """
    listing = unit.listing
    if listing is None or listing.thread.is_alive() or listing.errors:
        return error
    listing.thread.join()
    unit.listing = None
    try:
        _take_listing(core, unit, listing.job)
    except Exception as failure:  # noqa: BLE001  (a bug; the reader still ends)
        return _settle_failed(unit, error, failure)
    return error


def _settle_failed(
    unit: _Unit, error: LogprobeError | None, failure: Exception
) -> LogprobeError:
    """The error of a reader whose list handover at its end failed with ``failure``.

    The reader's own error comes first; ``failure`` is then only logged. A log
    handler that fails here (``failure`` may be its failure on the list's own
    message) must not keep the reader's error from the consumer.
    """
    if error is None:
        return _failure_of(unit, failure)
    with contextlib.suppress(Exception):  # the reader must still end
        _LOG.error(
            "%s: handing over the regular package list failed as the reader ended",
            unit.serial,
            exc_info=failure,
        )
    return error


def _drop_listing(unit: _Unit) -> None:
    """The reader ends: tell the regular list's thread to give up.

    Its outcome is never used, and the reader does not wait for the thread:
    the list moves to ``unit.left_listing``, for `LogStream.join`. An
    unexpected failure of the thread is logged (`_Listing`).
    """
    listing = unit.listing
    if listing is not None:
        listing.abandoned = True
        unit.listing = None
        unit.left_listing = listing
        _report_left(unit, listing)


def _judged(
    core: _Core, unit: _Unit, segments: list[Segment], received: float
) -> list[Segment]:
    """One routed chunk of a read, judged by the device's attributor.

    When a line needs a newer list, the list is taken first (the read's bytes
    arrived at ``received``, a ``perf_counter`` time, and it waits at most
    `_attribution.LIST_WAIT` seconds from then); the device's ``list_waits``
    counts the read once (however many of its chunks wait) and
    ``list_waited`` adds the time of each wait. After a kill nothing is
    judged or counted, in this chunk or in the later ones of the read.
    """
    if core.outbox.killed:
        return []
    attributor = unit.attributor
    assert attributor is not None  # noqa: S101
    judged = cast("list[_attribution.Segment]", segments)
    cause: str | None = None
    if attributor.needs_list(judged, running=unit.listing is not None):
        unit.count_list_wait(received)
        paused = perf_counter()
        try:
            cause = _list_for_read(
                core, unit, judged, received + _attribution.LIST_WAIT
            )
        finally:
            unit.list_waited += perf_counter() - paused
        if core.outbox.killed:
            return []
        _flush_overran(core, unit, cause)
    return _judge_read(unit, judged, cause)
