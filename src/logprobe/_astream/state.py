"""The shared state of an asyncio stream's devices, and its readers' I/O helpers."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

import asyncio
import logging
from functools import partial
from time import perf_counter
from typing import TYPE_CHECKING

from .. import _adb
from .._aadb import AsyncShellStream, aopen_shell, arun_shell
from .._adb import TICK
from .._aoutbox import AsyncOutbox
from .._marks import FlushRequest
from .._stream import (
    _CoreBase,
    _RunBase,
    _Unit,
)

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from datetime import datetime

    from .._adb import ShellResult
    from .._attribution import ListJob
    from .._conditions import Condition
    from .._device import Device
    from .._errors import LogprobeError
    from .._resume import ResumeCheck


_LOG = logging.getLogger(__name__)

# The most output bytes a reader takes before it lets the loop run other tasks.
_BATCH_BYTES = 8 * 1024

# How long leaving ``async with`` waits for cancelled readers to end.
_REAP_WAIT = 2 * TICK


class _AListing:
    """The regular package list of a device while it runs beside the reader.

    ``task`` runs the commands of ``job`` and fills the job in; the reader
    alone hands the job to the attributor once the task is done, also when
    the reader ends (`_settle_listing`).
    """

    __slots__ = ("job", "task")

    def __init__(self, job: ListJob, task: asyncio.Task[None]) -> None:
        self.job = job
        self.task = task


class _AUnit(_Unit):
    """A device of an asyncio stream: its connection and reader task."""

    __slots__ = ("alisting", "broken", "dropped", "stream", "task")

    def __init__(
        self,
        device: Device,
        condition: Condition | None,
        reconnect: float,
        since: datetime | None = None,
    ) -> None:
        super().__init__(device, condition, reconnect, since)
        self.stream: AsyncShellStream | None = None
        self.task: asyncio.Task[None] | None = None
        # A protocol error the reader had decoded when it was cancelled; it
        # still ends the device, as on a kill.
        self.broken: LogprobeError | None = None
        # The regular package list while it runs beside the reader (the
        # blocking stream's ``listing`` stays None), and the task of the one
        # the reader dropped when it ended, until it is done.
        self.alisting: _AListing | None = None
        self.dropped: asyncio.Task[None] | None = None


class _ACore(_CoreBase[AsyncOutbox]):
    """The state shared by the reader tasks, the consumer and the public stream."""

    __slots__ = ("flush_asked",)

    def __init__(self, units: list[_AUnit], outbox: AsyncOutbox) -> None:
        super().__init__(units, outbox)
        # (budget, perf_counter() of the call) of a flush that another thread
        # asked for; the loop turns it into the real request.
        # (seconds, deadline_at, the moment of the call)
        self.flush_asked: tuple[float, float | None, float] | None = None

    def ask_flush(self, seconds: float, deadline_at: float | None = None) -> None:
        """Note a flush request made on another thread, at the moment of the call.

        One plain attribute is written, as ``request_stop`` does. Nothing is
        noted after a stop or kill, or when a request was noted already.
        """
        if self.flush_asked is None and not self.outbox.stopping:
            self.flush_asked = (seconds, deadline_at, perf_counter())

    def apply_asked_flush(self) -> None:
        """On the loop: make the noted request real, even if a stop came after it.

        Called by the handed-over call, by a later ``stop(flush=)`` on the loop
        and by a reader that ends, whichever comes first. The budget counts
        from the moment of the call, and so do the readers' queue waits: a wait
        in progress counts up to that moment. A wait that ended between the
        call and now (the loop runs the handed-over call at its next step) is
        counted whole, so at most that short time is not given back to the
        budget. A later stop or kill ends the flush as cancelled, as it does on
        the blocking stream.
        """
        asked = self.flush_asked
        if asked is not None and self.flush is None:
            seconds, deadline_at, began = asked
            outbox = self.outbox
            self.flush = FlushRequest(
                seconds, began, outbox._totals(began), deadline_at
            )
            if deadline_at is not None:
                # It may be due already: the loop runs this call late.
                outbox.stop_at(deadline_at)
                outbox.stop_if_due()
            outbox.interrupt_waiters()


class _ARun(_RunBase):
    """One connection of an asyncio reader."""

    __slots__ = ("broken", "decoded", "left", "received", "stream", "unfed")

    def __init__(
        self, stream: AsyncShellStream, serial: str, check: ResumeCheck | None
    ) -> None:
        super().__init__(serial, check)
        self.stream = stream
        # ``stream.decoded()`` after the last batch (those events need no new
        # network read), when the last network read was received
        # (``perf_counter``; a read's wait for the package list counts from
        # then), and with a stall limit, the seconds of it the waits for room
        # since then have left.
        self.decoded = 0
        self.received = 0.0
        self.left: float | None = None
        # A protocol error the reader found and has not raised yet.
        self.broken: LogprobeError | None = None
        # With a Crash(report=True) term: the stdout of the batches of the
        # current network read that were not fed yet (see `_feed_batch`).
        self.unfed = bytearray()

    def stall(self) -> None:
        """Close the connection: the reader waited too long for room."""
        self.stalled = True
        self.stream.close()


# -- waiting for the client ---------------------------------------------------------


def _retire[T](discard: Callable[[T], object] | None, task: asyncio.Task[T]) -> None:
    """A child task ended after its caller left: free what it produced."""
    if not task.cancelled() and task.exception() is None and discard is not None:
        discard(task.result())


async def _cancellable[T](
    operation: Awaitable[T],
    cancelled: Callable[[], bool],
    discard: Callable[[T], object] | None = None,
) -> T:
    """Await ``operation``; raise `Cancelled` within ``TICK`` of ``cancelled()``.

    The operation runs as a child task, because the client has no cancel
    callback for a one-shot command, a feature check or a connection
    handshake. When this call ends without handing the result over (cancelled
    itself, stopped, or the operation failed) the child is cancelled and
    awaited, and what it produced anyway is passed to ``discard``.

    Raises:
        Cancelled: ``cancelled()`` turned true first.
    """
    if cancelled():
        if asyncio.iscoroutine(operation):
            operation.close()
        raise _adb.Cancelled
    task = asyncio.ensure_future(operation)
    try:
        while not task.done():
            await asyncio.wait((task,), timeout=TICK)
            if not task.done() and cancelled():
                raise _adb.Cancelled
        return task.result()
    except BaseException:
        task.add_done_callback(partial(_retire, discard))
        if not task.done():
            task.cancel()
            await asyncio.wait((task,))
        raise


async def _open_logcat(
    unit: _Unit,
    argv: list[str],
    cancelled: Callable[[], bool],
    deadline: float | None = None,
) -> AsyncShellStream:
    """Start ``argv`` on the device and return its output stream.

    With a ``deadline`` the adb layer's limit per step is off, and
    ``cancelled`` must turn true when the deadline passes; `_attempt_cancelled`
    does, on the clock of the flush budget, so the handshake never ends before
    the budget does. (A timer of the event loop could fire up to one tick of
    the loop's clock early: 15.6 ms on Windows with Python 3.12.)

    Raises:
        Cancelled: ``cancelled()`` turned true first.
    """
    address, serial = unit.device._address, unit.serial
    if deadline is None:
        opening = aopen_shell(address, serial, argv)
    else:
        opening = aopen_shell(address, serial, argv, timeout=None)
    return await _cancellable(opening, cancelled, AsyncShellStream.close)


async def _run_command(
    core: _ACore,
    unit: _Unit,
    argv: Sequence[str],
    limit: float,
    cancelled: Callable[[], bool] | None = None,
) -> ShellResult:
    """Run a one-shot command; `Cancelled` within ``TICK`` of a stop.

    ``cancelled`` replaces the check of the stop flag (it must include it).
    """
    command = arun_shell(
        unit.device._address,
        unit.serial,
        argv,
        limit,
        max_output=_adb.COMMAND_OUTPUT_LIMIT,
    )
    return await _cancellable(
        command, core.cancelled if cancelled is None else cancelled
    )
