"""Connecting again after a connection ends, and the reader's serve loop."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

import time
from datetime import UTC, datetime
from time import monotonic, perf_counter
from typing import TYPE_CHECKING, Any, NamedTuple

from .. import _adb, _marks
from .._adb import TICK, logcat_argv
from .._errors import LogprobeError
from .._identity import READ_IDENTITY, answered, not_the_same
from .._resume import (
    STAYED,
    Decision,
    EndKind,
    ReconnectPolicy,
    ResumeCheck,
    ResumeFlags,
    ResumePlan,
    attempt_error_code,
    cause_of,
    classify_end,
    end_error,
    plan_resume,
)
from .commands import _start_marker_late
from .reading import _read
from .state import _LOG, _Run, _time_left, _time_left_owner

if TYPE_CHECKING:
    from collections.abc import Callable

    from .state import _Core, _CoreBase, _RunBase, _Unit


def _attempt_deadline(core: _CoreBase[Any], unit: _Unit) -> float | None:
    """The ``time.monotonic()`` time by which the next connection must be made.

    None when no deadline applies, or when the flush budget is used up (the
    caller looks at ``unit.marks.over``).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    return _attempt_limit(core, unit)[0]


def _attempt_limit(core: _CoreBase[Any], unit: _Unit) -> tuple[float | None, bool]:
    """`_attempt_deadline`, and whether the flush budget (not the start marker)
    sets it, both from one reading of the clock.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    left, by_flush = _time_left_owner(core, unit)
    if unit.marks.over or left is None:
        return None, False
    if left <= 0:
        raise _start_marker_late(unit)
    return monotonic() + left, by_flush


def _attempt_cancelled(core: _CoreBase[Any], unit: _Unit) -> Callable[[], bool]:
    """The cancel check of a reconnect handshake.

    It turns true when the stream stops, and also when a deadline of the
    device passes during the handshake (the flush budget, or the start marker's
    time); the caller then asks `_budget_ended` why.
    """

    def cancelled() -> bool:
        if core.cancelled():
            return True
        left = _time_left(core, unit)
        return left is not None and left <= 0

    return cancelled


def _budget_ended(core: _CoreBase[Any], unit: _Unit) -> bool:
    """True when the device's flush budget is used up (the state is set).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    _attempt_deadline(core, unit)
    return unit.marks.over


def _pause_step(core: _CoreBase[Any], unit: _Unit, deadline: float) -> bool | float:
    """What a wait until ``deadline`` (``time.monotonic()``) does next.

    True: the time has come. False: the stream stopped or the device's flush
    ended (its budget ran out) first. Otherwise the seconds to sleep (at most
    ``TICK``) before asking again.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    if core.outbox.stopping:
        return False
    left = deadline - monotonic()
    if left <= 0:
        return True
    limit = _attempt_deadline(core, unit)
    if unit.marks.over:
        return False
    if limit is not None:
        left = min(left, limit - monotonic())
    return max(0.0, min(TICK, left))


def _pause(core: _Core, unit: _Unit, delay: float) -> bool:
    """Wait ``delay`` seconds in slices of ``TICK``.

    Returns False when the stream stopped or the device's flush ended (its
    budget ran out) during the wait.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    deadline = monotonic() + delay
    while True:
        step = _pause_step(core, unit, deadline)
        if isinstance(step, bool):
            return step
        time.sleep(step)


def _final_error(
    decision: Decision,
    unit: _Unit,
    run: _RunBase,
    attempt: BaseException | None = None,
) -> LogprobeError | None:
    """The error a decision that gives up stands for; None for a requested stop."""
    if decision.error is None:
        return None
    exit_status = run.exit_status
    return end_error(
        decision.error, unit.serial, exit_status, run.tail.lines(), attempt=attempt
    )


class _Retry(NamedTuple):
    """The connection ended and the device is to be connected again."""

    decision: Decision
    kind: EndKind
    carried: ResumeFlags | None


class _Attempt(NamedTuple):
    """One reconnect attempt: the plan, the command line and the deadline."""

    plan: ResumePlan
    argv: list[str]
    deadline: float | None
    # The flush budget, not the start marker, set ``deadline``.
    by_flush: bool = False


def _ended_at(run: _RunBase) -> float:
    """When ``run`` ended, on the ``monotonic`` clock its ``opened_at`` uses.

    A stalled connection is at least as old as the waits for room that ended it.
    Those are timed with ``perf_counter``, while ``monotonic`` can advance in
    steps of about 16 ms on some platforms, so its age is taken from
    ``perf_counter``: a stall then never looks shorter than its waits, and with
    `_resume.STALL_AFTER` not below `_resume.QUICK_END` it never counts as a
    quick end.
    """
    now = monotonic()
    if not run.stalled:
        return now
    return max(now, run.opened_at + (perf_counter() - run.opened_perf))


def _connection_ended(
    core: _CoreBase[Any],
    unit: _Unit,
    run: _RunBase,
    policy: ReconnectPolicy,
    *,
    first: bool,
) -> _Retry | LogprobeError | None:
    """What the end of a connection leads to: a retry, or the device's end.

    None ends the device without an error (a requested stop, a killed stream or
    a flush that is over); an error ends it with that error.
    """
    outbox = core.outbox
    core.past_deadline()  # a flush deadline that passed stops first, as stop()
    if outbox.killed or unit.marks.over:
        return None
    stderr = "\n".join(run.tail.lines())
    kind = classify_end(
        run.exit_status,
        stderr,
        stop_requested=outbox.stopping,
        stalled=run.stalled,
        output_seen=run.output_since is not None,
        first_connection=first,
        idle=run.idle,
    )
    decision = policy.connection_ended(
        kind,
        opened_at=run.opened_at,
        ended_at=_ended_at(run),
        output_since=run.output_since,
    )
    if not decision.retry:
        return _final_error(decision, unit, run)
    if kind is EndKind.IDLE:
        # Expected on a quiet device: not a warning.
        _LOG.info(
            "no data from %s for %g s (idle_timeout); reconnecting",
            unit.serial,
            unit.idle_after,
        )
    elif kind is EndKind.STALLED:
        _LOG.warning(
            "the reader of %s closed its logcat connection after waiting %g s "
            "for room in the queue; it reconnects once the queue is half empty",
            unit.serial,
            unit.stall_after,
        )
    else:
        _LOG.warning(
            "the logcat connection to %s ended (%s); reconnecting in %g s",
            unit.serial,
            kind.value,
            decision.delay,
        )
    pending = run.pending()
    return _Retry(decision, kind, None if pending is None else pending.flags)


def _next_attempt(core: _CoreBase[Any], unit: _Unit, retry: _Retry) -> _Attempt | None:
    """Plan the next connection; None when the flush budget ran out meanwhile.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    plan = plan_resume(
        unit.feeder, cause_of(retry.kind), datetime.now(UTC), carried=retry.carried
    )
    argv = logcat_argv(
        dump=False, tail=None, t=plan.t_arg or unit.t_arg, buffers=unit.buffers
    )
    deadline, by_flush = _attempt_limit(core, unit)
    if unit.marks.over:  # the budget ran out since the pause
        return None
    return _Attempt(plan, argv, deadline, by_flush)


def _attempt_failed(
    core: _CoreBase[Any],
    unit: _Unit,
    run: _RunBase,
    policy: ReconnectPolicy,
    failure: BaseException,
    attempt: _Attempt,
) -> Decision | LogprobeError | None:
    """What a failed reconnect attempt leads to: a new decision, or the end.

    A requested end or a used-up budget wins; a deadline that passed during the
    handshake ends the device here too. None ends the device without an error.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    if (
        core.outbox.stopping
        or _budget_ended(core, unit)
        or isinstance(failure, _adb.Cancelled)
    ):
        return None
    if (
        isinstance(failure, TimeoutError)
        and attempt.deadline is not None
        and monotonic() >= attempt.deadline
    ):
        # The blocking handshake timed out at its deadline, which is on the
        # ``monotonic`` clock. That clock can move in steps of 15.6 ms (Windows
        # before Python 3.13), so by `perf_counter` the deadline may not have
        # passed yet: the deadline that set the limit decides.
        if not attempt.by_flush:
            raise _start_marker_late(unit)
        unit.marks.budget_ran_out()
        return None
    code = attempt_error_code(failure)
    decision = policy.attempt_failed(monotonic(), error=code)
    if not decision.retry:
        return _final_error(decision, unit, run, failure)
    _LOG.warning(
        "reconnecting to %s failed (%s); trying again in %g s",
        unit.serial,
        failure,
        decision.delay,
    )
    return decision


def _identity_limit(attempt: _Attempt) -> float:
    """The seconds the identity command of a reconnect may take."""
    if attempt.deadline is None:
        return _marks.COMMAND_LIMIT
    return min(_marks.COMMAND_LIMIT, max(attempt.deadline - monotonic(), 0.001))


def _begin_connection(unit: _Unit, attempt: _Attempt) -> ResumeCheck | None:
    """A new connection is open: start its resume check; return the check."""
    check = attempt.plan.check
    unit.feeder.begin_connection(check)
    unit.marks.resumed()
    if unit.attributor is not None:
        unit.attributor.connection_begun()
    return check


def _serve(core: _Core, unit: _Unit) -> LogprobeError | None:
    """Read one device across its connections; return the error that ended it.

    For each connection: read it, then decide from how it ended whether to stop
    or to reconnect (the decisions are in ``_resume`` and ``_marks``; this
    function measures times, waits, opens connections and acts on the answers).
    A device whose flush ended is finished, whatever state its connection is in.
    A reader that closed its connection because it waited too long for room
    connects again once the queue is half empty.
    """
    policy = ReconnectPolicy(unit.reconnect)
    conn = unit.conn
    assert conn is not None  # noqa: S101
    check: ResumeCheck | None = None
    first = True
    while True:
        run = _Run(conn, unit.serial, check)
        try:
            _read(core, unit, run)
        finally:
            conn.close()
        ended = _connection_ended(core, unit, run, policy, first=first)
        if not isinstance(ended, _Retry):
            return ended
        if ended.kind is EndKind.STALLED and not core.outbox.wait_half_empty(
            unit.serial
        ):
            return None
        decision = ended.decision
        gone = ended.kind not in STAYED
        while True:
            if not _pause(core, unit, decision.delay):
                return None
            attempt = _next_attempt(core, unit, ended)
            if attempt is None:
                return None
            try:
                cancelled = _attempt_cancelled(core, unit)
                conn = unit.device._open_logcat(
                    attempt.argv, cancelled, attempt.deadline
                )
                # Read after logcat was opened: a device that is replaced later
                # takes the new connection with it.
                try:
                    answer = unit.device._run_command(
                        READ_IDENTITY, _identity_limit(attempt), cancelled
                    )
                    now = answered(unit.serial, answer)
                except BaseException:
                    conn.close()
                    raise
                break
            except (_adb.Cancelled, LogprobeError, OSError) as failure:
                failed = _attempt_failed(core, unit, run, policy, failure, attempt)
                if not isinstance(failed, Decision):
                    return failed
                decision = failed
                gone = True
        unit.conn = conn
        changed = not_the_same(unit.serial, unit.seen, now, gone=gone)
        if changed is not None:
            return changed
        check = _begin_connection(unit, attempt)
        first = False
