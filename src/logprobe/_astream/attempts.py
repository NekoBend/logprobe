"""Connecting again after a connection ends, and how a reader task ends."""

from __future__ import annotations

import asyncio
import contextlib
from time import monotonic
from typing import TYPE_CHECKING

from .. import _adb
from .._errors import LogprobeError
from .._identity import READ_IDENTITY, answered, not_the_same
from .._resume import STAYED, Decision, EndKind, ReconnectPolicy, ResumeCheck
from .._stream import (
    _arm_start_marker,
    _attempt_cancelled,
    _attempt_failed,
    _begin_connection,
    _connection_ended,
    _ending,
    _failure_of,
    _finish,
    _identity_limit,
    _next_attempt,
    _pause_step,
    _Retry,
    _Unit,
)
from .listing import _drop_listing, _settle_listing
from .reading import _discard_decoded, _read
from .state import _ARun, _open_logcat, _run_command

if TYPE_CHECKING:
    from .state import _ACore, _AUnit


# -- one device across its connections --------------------------------------------


async def _pause(core: _ACore, unit: _Unit, delay: float) -> bool:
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
        await asyncio.sleep(step)


async def _serve(core: _ACore, unit: _AUnit) -> LogprobeError | None:
    """Read one device across its connections; return the error that ended it.

    The flow of the blocking ``_serve``: read a connection, decide from how it
    ended whether to stop or to reconnect (after a stall, once the queue is half
    empty), wait, and open the next one.
    """
    policy = ReconnectPolicy(unit.reconnect)
    stream = unit.stream
    assert stream is not None  # noqa: S101
    check: ResumeCheck | None = None
    first = True
    while True:
        run = _ARun(stream, unit.serial, check)
        stream.set_cancelled(core.cancelled)  # after a stop no network read starts
        try:
            await _read(core, unit, run)
        except asyncio.CancelledError:
            unit.broken = await _decoded_error(run)
            raise
        finally:
            stream.close()
            stream.set_cancelled(None)  # the stream must not keep the core alive
        # A flush noted on another thread counts before the end is classified:
        # its deadline may have passed already.
        core.apply_asked_flush()
        ended = _connection_ended(core, unit, run, policy, first=first)
        if not isinstance(ended, _Retry):
            return ended
        if ended.kind is EndKind.STALLED and not await core.outbox.wait_half_empty(
            unit.serial
        ):
            return None
        decision = ended.decision
        gone = ended.kind not in STAYED
        while True:
            if not await _pause(core, unit, decision.delay):
                return None
            attempt = _next_attempt(core, unit, ended)
            if attempt is None:
                return None
            try:
                cancelled = _attempt_cancelled(core, unit)
                stream = await _open_logcat(
                    unit, attempt.argv, cancelled, attempt.deadline
                )
                try:  # after logcat was opened: see the blocking ``_serve``
                    limit = _identity_limit(attempt)
                    answer = await _run_command(
                        core, unit, READ_IDENTITY, limit, cancelled
                    )
                    now = answered(unit.serial, answer)
                except BaseException:
                    stream.close()
                    raise
                break
            except (_adb.Cancelled, LogprobeError, OSError) as failure:
                failed = _attempt_failed(core, unit, run, policy, failure, attempt)
                if not isinstance(failed, Decision):
                    return failed
                decision = failed
                gone = True
        unit.stream = stream
        changed = not_the_same(unit.serial, unit.seen, now, gone=gone)
        if changed is not None:
            return changed
        check = _begin_connection(unit, attempt)
        first = False


async def _decoded_error(run: _ARun) -> LogprobeError | None:
    """A cancelled reader is killed: drop what it decoded; return a protocol error.

    The error is one in what the stream decoded, or one the reader found and
    had not raised yet (``run.broken``), as `_discard_decoded` raises it after
    a kill. Nothing here waits.
    """
    try:
        await _discard_decoded(run, run.broken)
    except LogprobeError as error:
        return error
    return None


async def _settle(tasks: list[asyncio.Task[None]]) -> None:
    """Wait until ``tasks`` (cancelled already) are done, whatever interrupts.

    Each ends within a few steps of the loop; a cancellation of the caller
    meanwhile only makes it wait again (the caller raises its own afterwards).
    """
    pending = [task for task in tasks if not task.done()]
    while pending:
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.wait(pending)
        pending = [task for task in pending if not task.done()]


def _retrieve(task: asyncio.Task[None]) -> None:
    """Take the exception of an ended reader task, so that none goes unretrieved.

    Only ``KeyboardInterrupt`` and ``SystemExit`` can be there: the reader
    turns every other failure into the stream's error.
    """
    if not task.cancelled():
        task.exception()


async def _reader(core: _ACore, unit: _AUnit) -> None:
    """Read one device's logcat until the stream stops or it cannot go on.

    When the task ends its connection is closed, the first error (if any) stops
    the other readers, and the end of this device is queued. A cancelled reader
    closes its connection, kills the stream (nobody would take what it queued)
    and lets ``CancelledError`` pass; a protocol error it had decoded already
    (``unit.broken``) still ends the device, as after a kill.
    """
    error: LogprobeError | None = None
    listing: asyncio.Task[None] | None = None
    try:
        _arm_start_marker(unit)
        error = await _serve(core, unit)
    except Exception as failure:  # noqa: BLE001  (every failure ends the stream)
        error = _failure_of(unit, failure)
    except (asyncio.CancelledError, KeyboardInterrupt, SystemExit):
        core.outbox.request_kill()
        if unit.broken is not None:  # decoded before the cancellation
            error = _failure_of(unit, unit.broken)
        raise
    finally:
        if unit.stream is not None:
            unit.stream.close()
        error = _settle_listing(core, unit, error)
        listing = _drop_listing(unit)
        # A flush noted on another thread counts even if the loop has not run
        # the handed-over call yet (a stop of the same thread may end this
        # reader first).
        core.apply_asked_flush()
        _finish(core, unit, error)
    try:
        if listing is not None:
            # Cancelled: it ends at its next step. No task of this device is
            # left once the device's end is queued.
            await asyncio.wait((listing,))
        await core.outbox.put(_ending(unit), 0, unit.serial)
    except asyncio.CancelledError:  # nobody would take what is queued
        core.outbox.request_kill()
        raise
