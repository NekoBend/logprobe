"""`AsyncLogStream`: start, stop, iterate and summarise a live asyncio stream."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

import asyncio
import contextlib
import weakref
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from time import perf_counter
from types import TracebackType
from typing import Literal, Self, cast

from .. import _adb, _marks
from .._aadb import AsyncShellStream
from .._adb import TICK
from .._aoutbox import AsyncOutbox
from .._conditions import Condition
from .._device import Device
from .._entry import LogEntry
from .._records import DeviceFailed, Gap, StreamSummary
from .._stream import (
    _RECORDS,
    _count_handed,
    _end_early_all,
    _finish,
    _Phase,
    _start_failure,
    _unpack,
)
from .attempts import _reader, _retrieve, _settle
from .commands import _open_first, _start_steps
from .listing import _cancel_once
from .state import _LOG, _REAP_WAIT, _ACore, _AUnit

# -- iteration ---------------------------------------------------------------------


class _AsyncIteration:
    """One pass over a stream's output, on the loop that runs the stream.

    A class with ``__anext__`` and not an async generator, so that nothing
    waits for the loop to finalize it. A cancelled ``__anext__`` ends the pass
    (another may start) and loses nothing: what was taken from the queue is kept
    in the stream's shared buffer.
    """

    def __init__(self, owner: AsyncLogStream, *, gaps: bool) -> None:
        self._owner = owner  # keeps the stream alive while it is iterated
        self._core = owner._core
        self._gaps = gaps
        self._done = False
        self._waiting = False  # an __anext__ waits for the next chunk

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> LogEntry | Gap | DeviceFailed:
        core = self._core
        while not self._done:
            if core.rest_pos < len(core.rest):
                item = core.rest[core.rest_pos]
                core.rest_pos += 1
                if core.outbox.killed:
                    break
                if not isinstance(item, _RECORDS):
                    _count_handed(core, item)
                    return item
                if self._gaps:
                    return item
            else:
                if self._waiting:
                    # Two of them would each take a chunk and one would be lost.
                    msg = "another __anext__ call of this iteration is still waiting"
                    raise RuntimeError(msg)
                self._waiting = True
                try:
                    more = await self._refill()
                except BaseException:
                    self.close()
                    raise
                finally:
                    self._waiting = False
                if not more:
                    break
        self.close()
        error = core.error
        if error is not None:
            core.give_error(error)
        raise StopAsyncIteration

    async def _refill(self) -> bool:
        """Wait for the next chunk; False when there will be no more.

        The loop is given to the other tasks first, so that a consumer that
        never waits for anything else cannot hold it for as long as the queue
        stays full.
        """
        await asyncio.sleep(0)
        core = self._core
        buf = core.rest = []
        core.rest_pos = 0
        while not buf:
            if core.drained:
                return False
            chunk = await core.outbox.take(TICK)
            if chunk is not None:
                _unpack(core, buf, chunk)
        return True

    def close(self) -> None:
        """End this iteration, so that another one may start."""
        if not self._done:
            self._done = True
            self._core.iterating = False

    def __del__(self) -> None:
        self.close()


class AsyncLogStream:
    """The live log of one or more devices, for code that runs on asyncio.

    Create it with `logprobe.astream` or `Device.astream`. It is not started
    yet: use it in an ``async with`` statement or ``await`` `start`. A stream is
    used once; after it ended it cannot be started again.

    Iterate it with ``async for entry in stream``, or with `items` to get `Gap`
    records as well. It reads every device on a task of the running event loop
    with the asyncio adb client: no thread, no process and no executor is ever
    started, and the blocking calls of the library are not used while it runs.
    One stream lives on one event loop (the one that was running when it was
    started).

    `stop` and `kill` only set a flag; they never block and may be called from
    any thread or signal handler. All waits of the stream are cut into slices
    of 0.25 seconds, and a flag is seen within one slice.

    Attributes:
        serials: The serials of the devices, in the order given.
    """

    def __init__(
        self,
        devices: list[Device],
        condition: Condition | None,
        reconnect: float,
        buffer_lines: int,
        buffer_bytes: int,
        since: Literal["now"] | datetime | None = None,
        *,
        detect_skips: bool = False,
        idle_timeout: float | None = None,
        continue_on_error: bool = False,
        buffers: tuple[str, ...] | None = None,
    ) -> None:
        start = since if isinstance(since, datetime) else None
        units = [_AUnit(device, condition, reconnect, start) for device in devices]
        for unit in units:
            unit.idle_after = idle_timeout
            unit.buffers = buffers
        self._buffers = buffers
        self._units = units
        self._core = _ACore(units, AsyncOutbox(buffer_lines, buffer_bytes))
        self._core.continue_on_error = continue_on_error
        self._since = since
        self._detect_skips = detect_skips
        self._phase = _Phase.NEW
        self._loop: asyncio.AbstractEventLoop | None = None
        self.serials: tuple[str, ...] = tuple(unit.serial for unit in units)
        # An abandoned stream stops its readers: this only sets the kill flag.
        weakref.finalize(self, self._core.outbox.request_kill)

    # -- starting ---------------------------------------------------------------

    async def start(self) -> Self:
        """Check the devices, open every connection and start the readers.

        The same steps as `LogStream.start`: each device is prepared in
        turn (``shell_v2`` check, with ``detect_skips`` the device's API level,
        with a condition on the app the device clock (``since`` None or a
        time) and the package list, and with ``since="now"`` the device clock
        and the start marker), then without ``detect_skips`` each device's
        API level is read, then
        all logcat connections are opened back to back, then all reader tasks
        start (all or none). The readers wait for the start marker, not
        ``start()``. When `stop` or `kill` is called, before or during the
        start, nothing is left open and no reader starts; the stream then ends
        at once without an error.

        If the task that awaits ``start()`` is cancelled, everything that was
        opened is closed and the stream is killed: it counts as ended early
        (iteration ends at once, `join` returns the summary without an error, a
        second `start` raises ``RuntimeError``), and ``CancelledError`` goes on.

        Raises:
            RuntimeError: The stream was started before, or its start failed.
            LogprobeError: A device cannot be used (``adb_error``,
                ``device_not_found``, ``device_offline``, ...), or a command
                that ``since="now"`` needs failed (``device_command_failed``;
                ``details`` has ``serial``, ``command``, ``exit_status`` and
                ``stderr``). Everything that was opened is closed, and the
                stream cannot be started again.
        """
        if self._phase is not _Phase.NEW:
            msg = "a stream can be started only once"
            raise RuntimeError(msg)
        self._loop = asyncio.get_running_loop()  # before the phase: see `stop`
        self._phase = _Phase.STARTING
        core = self._core
        since = self._since == "now"  # a start marker; not for a time
        opened: list[AsyncShellStream] = []
        working = self._units[0]
        now = datetime.now(UTC)
        for unit in self._units:
            unit.started_at = now
        try:
            if core.outbox.stopping:
                raise _adb.Cancelled
            for working, step in _start_steps(
                self._units, since=since, detect_skips=self._detect_skips
            ):
                await step(core, working)
            for working in self._units:
                opened.append(await _open_first(core, working, since=since))
            if core.outbox.stopping:
                raise _adb.Cancelled
            self._launch()
        except _adb.Cancelled:
            self._end_early(opened)
        except asyncio.CancelledError:
            core.outbox.request_kill()
            self._end_early(opened)
            raise
        except BaseException as error:
            for stream in opened:
                stream.close()
            self._phase = _Phase.FAILED
            reported = _start_failure(core, error, working)
            if reported is error:
                raise
            raise reported from error
        else:
            self._phase = _Phase.RUNNING
        return self

    def _end_early(self, opened: list[AsyncShellStream]) -> None:
        """Close what the start opened; the stream ends without having run."""
        for stream in opened:
            stream.close()
        self._phase = _Phase.ENDED_EARLY
        _end_early_all(self._core)

    def _launch(self) -> None:
        """Start the reader tasks."""
        core = self._core
        loop = asyncio.get_running_loop()
        core.expected = len(self._units)
        for unit in self._units:
            unit.task = loop.create_task(
                _reader(core, unit), name=f"logprobe-reader-{unit.serial}"
            )
            unit.task.add_done_callback(_retrieve)

    async def __aenter__(self) -> Self:
        return await self.start()

    # -- consuming ----------------------------------------------------------------

    def __aiter__(self) -> AsyncIterator[LogEntry]:
        """Iterate the entries (one iteration at a time).

        The iteration ends when every reader ended and the queue is empty. When
        the stream failed, the error is raised after the queued entries were
        delivered; `join` raises the same object, and the ``async with`` exit
        does too unless this loop (in any task) raised it already. A
        ``__anext__`` that is cancelled (for example by ``asyncio.timeout``)
        takes and repeats nothing, ends that iteration so that another may
        start, and leaves the stream running. A second ``__anext__`` while one
        still waits (two ``anext()`` in ``asyncio.gather``, say) raises
        ``RuntimeError`` and disturbs neither the first nor the iteration.

        Raises:
            RuntimeError: The stream was not started (or its start failed), or
                another iteration is running.
        """
        return cast("AsyncIterator[LogEntry]", self._iterate(gaps=False))

    def items(self) -> AsyncIterator[LogEntry | Gap | DeviceFailed]:
        """Like iterating, but also yields the `Gap` and `DeviceFailed` records
        in place.

        Raises:
            RuntimeError: As for iterating.
        """
        return self._iterate(gaps=True)

    def _iterate(self, *, gaps: bool) -> _AsyncIteration:
        if self._phase not in {_Phase.RUNNING, _Phase.ENDED_EARLY}:
            msg = "the stream is not running; start it first"
            raise RuntimeError(msg)
        if self._core.iterating:
            msg = "the stream is already being iterated"
            raise RuntimeError(msg)
        self._core.iterating = True
        return _AsyncIteration(self, gaps=gaps)

    # -- stopping -----------------------------------------------------------------

    def stop(
        self, flush: float | None = None, *, deadline: float | None = None
    ) -> None:
        """Ask the stream to end. Never waits; any thread, any number of times.

        Without ``flush`` this only sets a flag, so it is safe to call from a
        signal handler. The readers notice at their next check (at least every
        0.25 seconds while they wait for data), process every complete line of
        the network reads they took, deliver the matching entries (up to the
        device's pending flush marker, if it is among them) and end. Once a
        reader sees the stop, it starts no further read; a read already under
        way may still bring lines, and those are handled the same way. Output
        not read, and a line whose end has not arrived (unless it was already
        cut at the 64 KiB line limit), are not delivered. A stop before `start`
        makes the stream end at once without connecting. A stop while a flush
        is pending ends the flush as ``cancelled``, even if the marker command
        ends just then, unless the marker is in the output the readers took
        (then ``done``).

        With ``flush`` every device gets a marker line written into its log
        after the call, and its reader queues the matching entries it reads up
        to the marker and ends; a `Gap` before the marker still means lines
        may be missing. The connections stay open until then, and the stream
        ends by itself. The meaning of ``flush``, the states a device ends in
        (``summary``) and the rules are those of `LogStream.stop`. On the
        loop's thread the request takes effect at once; from another thread it
        is handed to the loop. It must not be called from a handler installed
        with ``signal.signal``; a callback added with
        ``loop.add_signal_handler`` runs on the loop's thread and may call it.
        If the loop is closed it does nothing.

        ``deadline`` (seconds, at least ``flush``; only with ``flush``) is a
        limit on the whole flush that counts from the call like a clock,
        queue waits included. When it passes, the stream stops as after
        ``stop()``: the queue's limits no longer apply, so a consumer that
        stopped taking entries no longer holds the readers, and what was
        queued can still be taken. A device whose flush has not ended then
        ends it as ``timed_out`` (a marker already in the output a reader took
        still counts as ``done``); a ``stop()`` or ``kill()`` before the
        deadline cancels it as usual. Without it, a consumer that does not
        take entries holds the flush up as described above.

        ``stop(flush=)`` does nothing after a ``stop()`` and after an earlier
        ``stop(flush=)``, and before `start` it is the same as ``stop()``.

        Raises:
            TypeError: ``flush`` or ``deadline`` is not a number (a bool is
                not).
            ValueError: ``flush`` is NaN, infinite, zero or negative,
                ``deadline`` is NaN, infinite or less than ``flush``, or
                ``deadline`` is given without ``flush``.
        """
        if flush is None:
            if deadline is not None:
                msg = "deadline needs flush: stop(flush=seconds, deadline=seconds)"
                raise ValueError(msg)
            self._core.outbox.request_stop()
            return
        seconds = _marks.check_flush(flush)
        if _adb.without_main(self._buffers):
            msg = (
                "flush needs the main buffer, where logprobe writes its flush "
                "marker; add 'main' to buffers, or stop without flush"
            )
            raise ValueError(msg)
        # Counted from the call, before any wait for a lock.
        deadline_at = (
            None
            if deadline is None
            else perf_counter() + _marks.check_deadline(deadline, seconds)
        )
        loop = self._loop
        if loop is None:
            self._core.outbox.request_stop()  # nothing is connected: nothing to flush
            return
        try:
            on_loop = asyncio.get_running_loop() is loop
        except RuntimeError:  # called from a thread that runs no loop
            on_loop = False
        if on_loop:
            # A request noted on another thread came first and wins, even if
            # the loop has not applied it yet.
            self._core.apply_asked_flush()
            self._core.request_flush(seconds, deadline_at)
        else:
            # Noted here, in call order with a stop() or kill() of the same
            # thread, and applied on the loop.
            self._core.ask_flush(seconds, deadline_at)
            with contextlib.suppress(RuntimeError):  # the loop is closed
                loop.call_soon_threadsafe(self._core.apply_asked_flush)

    def kill(self) -> None:
        """End the stream now. Never blocks; any thread, any number of times.

        The readers end at their next check and queue nothing more; what is
        queued is dropped. After ``kill()`` returned no new entry is handed to
        the consumer, except one that was already being handed over when it
        was called from another thread.
        """
        self._core.outbox.request_kill()

    async def join(self, timeout: float | None = None) -> StreamSummary:
        """Wait for the stream to end and return its summary.

        Readers can end only when the queue is consumed or the stream is
        stopped.

        Raises:
            TimeoutError: ``timeout`` seconds passed; the stream keeps running.
            RuntimeError: Not started.
            LogprobeError: The error that ended the stream (the same object
                every time).
        """
        if self._phase is _Phase.NEW or self._phase is _Phase.STARTING:
            msg = "the stream is not started"
            raise RuntimeError(msg)
        await self._wait_ended(timeout)
        error = self._core.error
        if error is not None:
            raise error
        return self.summary

    async def _wait_ended(self, timeout: float | None) -> None:
        """Wait until every reader task ended; ``TimeoutError`` after ``timeout``."""
        tasks = [task for task in self._tasks() if not task.done()]
        if tasks:
            try:
                async with asyncio.timeout(timeout):
                    await asyncio.wait(tasks)
            except TimeoutError:
                msg = "the stream did not end in time"
                raise TimeoutError(msg) from None

    def _tasks(self) -> list[asyncio.Task[None]]:
        return [u.task for u in self._units if u.task is not None]

    def _abort(self) -> None:
        """Kill the stream and abort every open connection. Does not wait."""
        self._core.outbox.request_kill()
        for unit in self._units:
            if unit.stream is not None:
                unit.stream.close()

    def _list_tasks(self) -> list[asyncio.Task[None]]:
        """The tasks of the regular lists that are not done.

        Those that run (their readers drop them), and those that a reader
        dropped when it ended and may not have awaited to the end.
        """
        tasks = []
        for unit in self._units:
            if unit.alisting is not None:
                tasks.append(unit.alisting.task)
            if unit.dropped is not None:
                tasks.append(unit.dropped)
        return [task for task in tasks if not task.done()]

    async def _reap(self) -> None:
        """Kill the stream, cancel the readers and their lists, and wait a little.

        A cancelled reader cancels its list task but does not await it, so the
        list tasks are taken before the readers are cancelled, and waited for
        with them. A list task is cancelled once only: its own cleanup awaits
        the command it runs.
        """
        self._abort()
        lists = self._list_tasks()
        for task in lists:
            _cancel_once(task)
        readers = [task for task in self._tasks() if not task.done()]
        for task in readers:
            task.cancel()
        if readers or lists:
            await asyncio.wait([*readers, *lists], timeout=_REAP_WAIT)
        for unit in self._units:
            # A task cancelled before its first step never ran its own ending.
            if unit.ended_at is None and unit.task is not None and unit.task.done():
                # As in `_reader`: a flush noted on another thread just before
                # the kill counts, even if its handed-over call was queued
                # behind these cancellations and has not run yet.
                self._core.apply_asked_flush()
                _finish(self._core, unit, None)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Leave the block: a drained stream is joined, anything else is killed.

        After a body that ended normally a drained stream is joined. Otherwise
        (the stream is not drained, the body raised, or the task is cancelled)
        the stream is killed: first the flag is set and every open connection
        aborted, without waiting, then the readers and their package lists are
        cancelled and awaited for a short time. When the task is cancelled (or
        interrupted) while it leaves, the stream is killed, and every reader
        and package list task is cancelled (once: a task cancelled already is
        not cancelled again) and awaited to the end before the interruption
        goes on; each ends within a few steps of the loop, once the command it
        runs (a reader's own package list) has closed, so no command is left
        running. A body that ended normally then raises the stream's error,
        unless the loop raised it to the body already,
        after the join and after the kill alike (after a kill, for example, a
        protocol error a reader had decoded already). An exception of the body
        goes on unchanged, and an error of the stream that happened meanwhile
        is logged. ``KeyboardInterrupt``, ``SystemExit`` and ``CancelledError``
        are never swallowed, except that a further cancellation while those
        tasks are awaited after an interruption is not delivered: the first
        interruption goes on.
        """
        core = self._core
        given = core.error_given  # raised by the loop already
        try:
            if exc is not None or not core.drained:
                await self._reap()
            else:
                await self._wait_ended(None)
        except BaseException:  # cancelled while leaving: nothing may stay open
            self._abort()
            lists = self._list_tasks()
            readers = [task for task in self._tasks() if not task.done()]
            # Once each: a second cancel would cut short the cleanup of a
            # command that a list task or a reader (its own list) awaits.
            for task in [*lists, *readers]:
                _cancel_once(task)
            await _settle([*lists, *readers])
            raise
        error = core.error
        if error is None:
            return
        if exc is None:
            if given:
                return
            raise error
        if error is not exc:
            if isinstance(exc, KeyboardInterrupt):
                _LOG.error("the stream ended with an error", exc_info=error)
            else:
                _LOG.error(
                    "the stream ended with an error while the with block "
                    "was leaving with another",
                    exc_info=error,
                )

    # -- reading state ------------------------------------------------------------

    @property
    def summary(self) -> StreamSummary:
        """A copy of what each device's stream did so far.

        While the stream runs it may be slightly old; once the readers ended it
        is exact, except ``delivered``, which grows until your code has taken
        the entries still queued. Before `start` the ``started_at`` of each
        device is the time the stream was created.
        """
        core = self._core
        waits = core.outbox.waits_unlocked()
        return StreamSummary(
            tuple(unit.summary(waits.get(unit.serial, 0.0)) for unit in core.units)
        )
