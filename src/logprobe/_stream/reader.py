"""How a reader ends, and how the stream is iterated."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

import contextlib
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Self

from .._adb import TICK
from .._errors import LogprobeError
from .._records import DeviceEnd, DeviceFailed, Gap
from .attempts import _serve
from .commands import _arm_start_marker
from .listing import _drop_listing, _settle_listing
from .state import _LOG, _DeviceEnded, _failure_of

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from .._entry import LogEntry
    from .logstream import LogStream
    from .state import _Core, _CoreBase, _Unit


def _finish(core: _CoreBase[Any], unit: _Unit, error: LogprobeError | None) -> None:
    """The last steps of a reader that do not wait, after its connection closed.

    The first error (if any) stops the other readers.
    """
    if core.outbox.killed:
        core.outbox.clear()  # nobody will take what is still queued
    unit.last_gap = unit.feeder.abandon_check()
    # The flush deadline may be due now: an unfinished flush is then timed_out,
    # unless a stop or kill came first (cancelled).
    unit.marks.end_unfinished(
        requested=core.flush is not None, past_deadline=core.past_deadline()
    )
    unit.feeder.tell_later_gaps()
    unit.ended_at = datetime.now(UTC)
    unit.error = error
    unit.end = _end_of(core, unit)
    if error is None:
        return
    if not core.isolate(error):
        core.fail(error)  # on_device_error="stop_all", or an internal_error
        return
    if unit.ended_at is not None:
        unit.failure = DeviceFailed(unit.serial, error, unit.ended_at)
    if core.all_failed():
        core.fail(core.failures[0])  # the first device's error is raised
    # Last, and best effort: a logging handler that raises must not keep the
    # reader from queueing its end.
    with contextlib.suppress(Exception):
        _LOG.warning(
            "%s failed (%s: %s); with on_device_error='continue' only this device ends",
            unit.serial,
            error.code,
            error.message,
        )


def _ending(unit: _Unit) -> list[object]:
    """What a reader queues when it ends: the gap of a resume check that was
    still open, its `DeviceFailed` record when the other devices went on, then
    the device's end."""
    records = [unit.last_gap, unit.failure, _DeviceEnded(unit.serial)]
    return [record for record in records if record is not None]


def _reader(core: _Core, unit: _Unit) -> None:
    """Read one device's logcat until the stream stops or it cannot go on.

    When the loop ends the connection is closed, the first error (if any) stops
    the other readers, and the end of this device is queued.
    """
    error: LogprobeError | None = None
    try:
        _arm_start_marker(unit)
        error = _serve(core, unit)
    except Exception as failure:  # noqa: BLE001  (every failure ends the stream)
        error = _failure_of(unit, failure)
    finally:
        if unit.conn is not None:
            unit.conn.close()
        if unit.attributor is not None:
            error = _settle_listing(core, unit, error)
        _drop_listing(unit)  # not waited for: `LogStream.join` does that
        _finish(core, unit, error)
        core.outbox.put(_ending(unit), 0, unit.serial)
        core.readers_done.append(unit)
        if len(core.readers_done) >= len(core.units):
            # A killed queue drops what ends the consumer. Only the last reader
            # wakes it: by now every error is recorded.
            core.outbox.wake_consumers()


# What iteration skips and items() yields in place, besides the entries.
_RECORDS = (Gap, DeviceFailed)


def _consume(core: _Core, on_entry: Callable[[LogEntry], object]) -> None:
    """The consumer thread: call ``on_entry`` for each entry, one at a time."""
    outbox = core.outbox
    try:
        while core.ended_seen < core.expected:
            chunk = outbox.take(TICK)
            if chunk is None:
                if outbox.killed:
                    return
                continue
            for segment in chunk:
                if type(segment) is list:
                    for entry in segment:
                        if outbox.killed:
                            return
                        _count_handed(core, entry)
                        core.in_callback = True
                        try:
                            on_entry(entry)
                        finally:
                            core.in_callback = False
                elif type(segment) is _DeviceEnded:
                    core.ended_seen += 1
    except BaseException as error:  # noqa: BLE001  (kept, re-raised by join)
        core.consumer_failed(error)


def _unpack(
    core: _CoreBase[Any], buf: list[LogEntry | Gap | DeviceFailed], chunk: Sequence[Any]
) -> None:
    """Move the items of one queue chunk to ``buf``; count the device ends in it."""
    for segment in chunk:
        if type(segment) is list:
            buf.extend(segment)
        elif type(segment) is _DeviceEnded:
            core.ended_seen += 1
        else:
            buf.append(segment)


class _Iteration:
    """One pass over a stream's output, in the caller's thread."""

    def __init__(self, owner: LogStream, *, gaps: bool) -> None:
        self._owner = owner  # keeps the stream alive while it is iterated
        self._core = owner._core
        self._gaps = gaps
        self._done = False

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> LogEntry | Gap | DeviceFailed:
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
            elif not self._refill():
                break
        self.close()
        error = core.error
        if error is not None:
            core.give_error(error)
        raise StopIteration

    def _refill(self) -> bool:
        """Wait for the next chunk; False when there will be no more."""
        core = self._core
        outbox = core.outbox
        buf = core.rest = []
        core.rest_pos = 0
        try:
            while not buf:
                if core.drained:
                    return False
                chunk = outbox.take(TICK)
                if chunk is not None:
                    _unpack(core, buf, chunk)
        except KeyboardInterrupt:
            outbox.request_kill()
            self.close()
            core.wake_readers()  # as `kill` does: the caller may go on from here
            raise
        return True

    def close(self) -> None:
        """End this iteration, so that another one may start."""
        if not self._done:
            self._done = True
            self._core.iterating = False

    def __del__(self) -> None:
        self.close()


def _start_failure(
    core: _CoreBase[Any], error: BaseException, unit: _Unit
) -> BaseException:
    """Record that the start failed on ``unit`` with ``error``; return what to raise.

    A timeout becomes the ``adb_error`` the stream reports for a server that did
    not answer. The error is the stream's error, and every device has ended.
    """
    reported = error
    if isinstance(error, TimeoutError):
        reported = LogprobeError(
            "adb_error",
            f"the adb server did not answer in time while starting {unit.serial}",
            {"serial": unit.serial},
        )
    if isinstance(reported, LogprobeError):
        unit.error = reported
    core.record_error(reported)
    core.outbox.request_stop()
    for each in core.units:
        each.ended_at = datetime.now(UTC)
        if not isinstance(reported, Exception):
            each.end = "killed"  # Ctrl-C or a cancellation, not a device's error
        elif each is unit:
            each.end = "failed"
        else:
            each.end = "stopped_by_other_device"
    return reported


def _end_of(core: _CoreBase[Any], unit: _Unit) -> DeviceEnd:
    """How ``unit`` ended, once its reader finished (its error is set)."""
    if unit.error is not None:
        return "failed"
    error = core.error
    if error is not None and any(
        other.error is error for other in core.units if other is not unit
    ):
        return "stopped_by_other_device"  # even if a kill followed the failure
    if core.outbox.killed or error is not None:
        # An error that is not a device's: on_entry raised, or the start was
        # interrupted; either kills the stream.
        return "killed"
    return "stopped"


def _end_early_all(core: _CoreBase[Any]) -> None:
    """Every device ends: a stop or kill came before the start connected them."""
    end: DeviceEnd = "killed" if core.outbox.killed else "stopped"
    now = datetime.now(UTC)
    # A flush with a deadline asked for during the start ends here too; one
    # without keeps its result as before (not_requested).
    flush = core.flush
    bounded = flush is not None and flush.deadline_at is not None
    timed_out = core.past_deadline()
    for unit in core.units:
        unit.ended_at = now
        unit.end = end
        unit.marks.end_unfinished(requested=bounded, past_deadline=timed_out)


def _count_handed(core: _CoreBase[Any], entry: LogEntry) -> None:
    """Count ``entry`` as handed to the caller, for its device's summary."""
    serial = entry.serial
    unit = core.by_serial.get(serial) if serial is not None else None
    if unit is not None:
        unit.handed += 1
