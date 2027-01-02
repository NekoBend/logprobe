"""`LogStream`: start, stop, iterate and summarise a live stream."""

from __future__ import annotations

import threading
import weakref
from collections.abc import Callable, Iterator, Sequence
from datetime import UTC, datetime
from time import monotonic, perf_counter
from types import TracebackType
from typing import Literal, Self, cast

from .. import _adb, _marks
from .._adb import TICK, ShellStream
from .._conditions import Condition
from .._device import Device
from .._entry import LogEntry
from .._outbox import Outbox
from .._records import DeviceFailed, Gap, StreamSummary
from .commands import _open_first, _start_steps
from .reader import _consume, _end_early_all, _Iteration, _reader, _start_failure
from .state import _LOG, _Core, _Phase, _Unit


class LogStream:
    """The live log of one or more devices.

    Create it with `logprobe.stream` or `Device.stream`. It is not started
    yet: use it in a ``with`` statement or call `start`. A stream is used
    once; after it ended it cannot be started again.

    There are two ways to consume it. Iterate it (``for entry in stream``, or
    `items` to get `Gap` records as well); the entries are then handed over on
    the calling thread. Or pass ``on_entry`` when creating it; a consumer
    thread then calls it for every entry, one at a time, and the stream cannot
    be iterated. ``on_entry`` must return; an exception from it, including
    ``SystemExit``, stops the stream and is raised again by `join` and by the
    end of the ``with`` block (unless the stream had already failed, the
    ``with`` body raised its own exception, or, after
    ``kill(wait_callback=False)``, it came after `join` returned: then it is
    logged). The entries still queued are dropped.

    ``stop`` and ``kill`` set a flag and shut the connections down, so that the
    readers usually see it at once; they never block and may be called
    from any thread or signal handler. (``stop(flush=...)`` also takes the
    queue's lock for a moment, so it is not for signal handlers.) All waits of
    the stream are cut into slices of 0.25 seconds, so Ctrl-C works while
    waiting, also on Windows.

    The threading rules are verified on CPython with the global interpreter
    lock; the free-threaded build is not verified.

    Attributes:
        serials: The serials of the devices, in the order given.
    """

    def __init__(
        self,
        devices: Sequence[Device],
        condition: Condition | None,
        on_entry: Callable[[LogEntry], object] | None,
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
        units = [_Unit(device, condition, reconnect, start) for device in devices]
        for unit in units:
            unit.idle_after = idle_timeout
            unit.buffers = buffers
        self._buffers = buffers
        self._core = _Core(units, Outbox(buffer_lines, buffer_bytes))
        self._core.continue_on_error = continue_on_error
        self._on_entry = on_entry
        self._since = since
        self._detect_skips = detect_skips
        self._phase = _Phase.NEW
        self.serials: tuple[str, ...] = tuple(unit.serial for unit in units)
        # An abandoned stream stops its readers: this only sets the kill flag.
        weakref.finalize(self, self._core.outbox.request_kill)

    # -- starting ---------------------------------------------------------------

    def start(self) -> Self:
        """Check the devices, open every connection and start the readers.

        Runs on the calling thread in these steps: each device is prepared in
        turn (``shell_v2`` check, with ``detect_skips`` the device's API level,
        with a condition on the app the device clock (``since`` None or a
        time) and the package list, and with ``since="now"`` the device clock
        and the start marker), then without ``detect_skips`` each device's
        API level is read, then
        all logcat connections are opened back to back, then all readers start
        (all or none). The readers wait for the start marker, not ``start()``.
        When ``stop()`` or ``kill()`` is called, before or during the start,
        nothing is left open and no reader starts; the stream then ends at once
        without an error.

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
        self._phase = _Phase.STARTING
        core = self._core
        opened: list[ShellStream] = []
        working = core.units[0]
        marker = self._since == "now"  # a start marker; not for a time
        now = datetime.now(UTC)
        for unit in core.units:
            unit.started_at = now
        try:
            if core.outbox.stopping:
                raise _adb.Cancelled
            for unit, step in _start_steps(
                core.units, since=marker, detect_skips=self._detect_skips
            ):
                working = unit
                step(core, unit)
            for unit in core.units:
                working = unit
                opened.append(_open_first(core, unit))
            if core.outbox.stopping:
                raise _adb.Cancelled
            self._launch()
        except _adb.Cancelled:
            self._close_all(opened)
            self._phase = _Phase.ENDED_EARLY
            _end_early_all(core)
        except BaseException as error:
            self._close_all(opened)
            self._phase = _Phase.FAILED
            reported = self._start_error(error, working)
            if reported is error:
                raise
            raise reported from error
        else:
            self._phase = _Phase.RUNNING
        return self

    def _launch(self) -> None:
        """Start the reader threads and the consumer: all of them or none."""
        core = self._core
        threads: list[threading.Thread] = []
        for unit in core.units:
            unit.thread = threading.Thread(
                target=_reader,
                args=(core, unit),
                name=f"logprobe-reader-{unit.serial}",
                daemon=True,
            )
            threads.append(unit.thread)
        if self._on_entry is not None:
            core.consumer = threading.Thread(
                target=_consume,
                args=(core, self._on_entry),
                name="logprobe-consumer",
                daemon=True,
            )
        core.expected = len(core.units)
        started: list[threading.Thread] = []
        try:
            for thread in [*threads, *([core.consumer] if core.consumer else [])]:
                thread.start()
                started.append(thread)
        except BaseException:
            core.outbox.request_kill()
            for thread in started:
                thread.join(TICK)
            core.expected = 0
            raise

    @staticmethod
    def _close_all(opened: list[ShellStream]) -> None:
        for conn in opened:
            conn.close()

    def _start_error(self, error: BaseException, unit: _Unit) -> BaseException:
        """Record a failed start; return the exception to raise."""
        return _start_failure(self._core, error, unit)

    # -- consuming ----------------------------------------------------------------

    def __enter__(self) -> Self:
        return self.start()

    def __iter__(self) -> Iterator[LogEntry]:
        """Iterate the entries (one iteration at a time).

        The iteration ends when every reader ended and the queue is empty. When
        the stream failed, the error is raised after the queued entries were
        delivered; `join` raises the same object, and the ``with`` exit does
        too unless this loop (on any thread) raised it already.

        Raises:
            RuntimeError: The stream was not started (or its start failed),
                another iteration is running, or ``on_entry`` was given.
        """
        return cast("Iterator[LogEntry]", self._iterate(gaps=False))

    def items(self) -> Iterator[LogEntry | Gap | DeviceFailed]:
        """Like iterating, but also yields the `Gap` and `DeviceFailed` records
        in place.

        Raises:
            RuntimeError: As for iterating.
        """
        return self._iterate(gaps=True)

    def _iterate(self, *, gaps: bool) -> _Iteration:
        if self._on_entry is not None:
            msg = "a stream with on_entry cannot be iterated"
            raise RuntimeError(msg)
        if self._phase not in {_Phase.RUNNING, _Phase.ENDED_EARLY}:
            msg = "the stream is not running; start it first"
            raise RuntimeError(msg)
        if self._core.iterating:
            msg = "the stream is already being iterated"
            raise RuntimeError(msg)
        self._core.iterating = True
        return _Iteration(self, gaps=gaps)

    # -- stopping -----------------------------------------------------------------

    def stop(
        self, flush: float | None = None, *, deadline: float | None = None
    ) -> None:
        """Ask the stream to end. Never waits; any thread, any number of times.

        Without ``flush`` this takes no lock, so it is safe to call from a
        signal handler. A reader that waits for log lines notices at once, one
        that waits for something else at its next check, every 0.25 seconds.
        The readers then process every complete line of the network reads they
        took, deliver the matching entries (up to the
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
        ends by itself; the
        ``with`` block of a stream with ``on_entry`` waits for it. ``flush``
        is a budget in seconds that does not count the time a reader spends
        waiting for room in the full queue, so a slow consumer does not use
        it up. Writing the marker, receiving, processing and reconnecting use
        it up. How each device ended is in
        ``summary.devices[i].flush``: ``done`` (the marker came back),
        ``timed_out`` (the budget ran out), ``failed`` (the marker could not
        be written: the command exited with an error; while a device with
        another boot id has the serial it waits instead; when the device
        did not give its boot id, the marker can be written on another one
        that took its serial), ``cancelled`` (a
        ``stop()``, ``kill()`` or a failure of the stream came first) or
        ``not_requested`` (also what a device shows while its flush is
        pending, and what a device that had already ended before the request
        keeps). A flush that did not end as ``done`` makes the summary
        incomplete. The stream raises nothing for it. A consumer that does not
        take entries holds a flush up until a ``stop()`` or ``kill()``. With
        ``since="now"``, a flush requested before a device's start marker
        came back waits for that marker first, and the budget runs
        meanwhile. Like the start marker, the flush marker (``flush-`` and
        32 hex digits, tag ``logprobe``) is an ordinary line in the device
        log that other readers see.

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
        ``stop(flush=)``, and before `start` it is the same as ``stop()``. It
        takes the queue's lock for a moment, so unlike ``stop()`` it must not
        be called from a signal handler.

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
            self._core.wake_readers()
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
        if self._phase is _Phase.NEW:
            self._core.outbox.request_stop()  # nothing is connected: nothing to flush
        else:
            self._core.request_flush(seconds, deadline_at)

    def kill(self, *, wait_callback: bool = True) -> None:
        """End the stream now. Never blocks; any thread, any number of times.

        The readers end at their next check and queue nothing more; what is
        queued is dropped. After ``kill()`` returned no new entry is handed to
        the consumer, except one that was already being handed over when it
        was called from another thread. An ``on_entry`` callback that is
        running is not interrupted: `join` without a timeout waits until it
        returns, unless Ctrl-C ends the wait.

        With ``wait_callback=False``, `join` and the end of the ``with`` block
        wait only for the readers and the package list threads, not for a
        running ``on_entry`` callback (as after Ctrl-C); `callback_running`
        tells whether it is still running. An exception that the callback
        raises after `join` returned is logged as an ERROR on the logger
        ``logprobe._stream.state`` and not raised by `join`. One call with
        False is enough; a later ``kill()`` does not undo it.
        """
        if not isinstance(wait_callback, bool):
            msg = f"wait_callback must be a bool, not {type(wait_callback).__name__}"
            raise TypeError(msg)
        core = self._core
        core.outbox.request_kill()  # first: no entry is handed over after this
        if not wait_callback:
            core.callback_abandoned = True
        core.wake_readers()

    @property
    def callback_running(self) -> bool:
        """True while an ``on_entry`` call is in progress.

        After ``kill(wait_callback=False)``, `join` may return while a callback
        is still inside ``on_entry``; check this to wait for it yourself.
        False for a stream without ``on_entry`` and between calls.
        """
        return self._core.in_callback

    def join(self, timeout: float | None = None) -> StreamSummary:
        """Wait for the stream to end and return its summary.

        With ``on_entry``, this also waits until the queued entries were given
        to the callback, and for a callback that is running, also after
        `kill` (but not after ``kill(wait_callback=False)``). Without it,
        readers can end only when the queue is consumed or the stream is
        stopped. It also waits for the helper thread of a package list that a
        reader left running when it ended, so no thread of the stream is left
        when it returns (except, after ``kill(wait_callback=False)``, the
        consumer thread, which may still be in a callback or about to end). That thread
        checks every 0.25 seconds of blocking I/O whether its reader ended,
        and may take longer while it parses the output; ``timeout`` stops
        waiting sooner (the stream keeps running).

        Raises:
            TimeoutError: ``timeout`` seconds passed; the stream keeps running.
            RuntimeError: Not started, or called from inside ``on_entry``.
            LogprobeError: The error that ended the stream (the same object
                every time). An exception raised by ``on_entry`` is raised
                as it is.
            KeyboardInterrupt: Raised while waiting; the stream is killed, and
                its readers and package list threads are waited for first.
        """
        if self._phase is _Phase.NEW or self._phase is _Phase.STARTING:
            msg = "the stream is not started"
            raise RuntimeError(msg)
        core = self._core
        if core.consumer is not None and core.consumer is threading.current_thread():
            msg = "join() cannot be called from inside on_entry"
            raise RuntimeError(msg)
        deadline = None if timeout is None else monotonic() + timeout
        self._wait(self._threads(), deadline)
        self._wait(self._left_threads(), deadline)
        if not core.callback_abandoned:
            error = core.error
            if error is not None:
                raise error
            return self.summary
        error = core.error
        if error is not None:
            raise error
        summary = self.summary
        error = core.settle()  # the cut-off for a callback that still runs
        if error is not None:
            raise error
        return summary

    def _threads(self) -> list[threading.Thread]:
        core = self._core
        threads = [unit.thread for unit in core.units if unit.thread is not None]
        if core.consumer is not None and not core.callback_abandoned:
            threads.append(core.consumer)
        return threads

    def _left_threads(self) -> list[threading.Thread]:
        """The threads of the regular lists the ended readers left running.

        Each gives up at its next check, within ``_adb.TICK`` seconds of its
        reader's end while it waits for I/O (parsing output takes longer).
        """
        return [
            unit.left_listing.thread
            for unit in self._core.units
            if unit.left_listing is not None
        ]

    def _wait(self, threads: list[threading.Thread], deadline: float | None) -> None:
        """Wait for ``threads`` in slices of ``TICK``.

        On Ctrl-C the stream is killed, and the readers and the helper
        threads of the package lists (which give up at their next check)
        are waited for before the interrupt goes on; the consumer is not, as
        its callback may never return.
        """
        core = self._core
        try:
            for thread in threads:
                while thread.is_alive():
                    if thread is core.consumer and core.callback_abandoned:
                        break  # kill(wait_callback=False) came while waiting
                    step = TICK
                    if deadline is not None:
                        left = deadline - monotonic()
                        if left <= 0:
                            msg = "the stream did not end in time"
                            raise TimeoutError(msg)
                        step = min(step, left)
                    thread.join(step)
        except KeyboardInterrupt:
            self.kill()
            self._reap_after_kill()
            core.settle()  # after kill(wait_callback=False): detach the consumer
            raise

    def _reap_after_kill(self) -> None:
        """Wait for the readers, then for the list threads they left (killed)."""
        readers = [u.thread for u in self._core.units if u.thread is not None]
        _join_all(readers)
        _join_all(self._left_threads())  # a reader leaves its list when it ends

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        core = self._core
        # An error the loop raised already is not raised again here.
        given = core.error_given
        if isinstance(exc, KeyboardInterrupt):
            # Do not wait for a callback that may never return.
            self.kill()
            readers = [u.thread for u in core.units if u.thread is not None]
            self._wait(readers, None)
            self._wait(self._left_threads(), None)
            core.settle()  # after kill(wait_callback=False): detach the consumer
            if core.error is not None and core.error is not exc:
                _LOG.error("the stream ended with an error", exc_info=core.error)
            return
        if self._on_entry is None:
            if not core.drained:
                self.kill()  # nobody takes the entries any more
        elif exc is not None or (core.flush is None and not core.outbox.stopping):
            self.stop()  # a stop asked for earlier is kept; a flush is waited for
        try:
            self.join()
        except BaseException as error:
            # A Ctrl-C while waiting is not the stream's error: it propagates.
            ctrl_c = isinstance(error, KeyboardInterrupt) and error is not core.error
            if ctrl_c:
                raise
            if exc is None:
                if given and error is core.error:
                    return
                raise
            if error is not exc:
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


def _join_all(threads: list[threading.Thread]) -> None:
    """Wait for ``threads`` in slices of ``TICK`` (so a Ctrl-C can interrupt)."""
    for thread in threads:
        while thread.is_alive():
            thread.join(TICK)
