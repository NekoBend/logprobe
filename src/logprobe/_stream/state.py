"""The shared state of a stream's devices, and the helpers every reader uses."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

import logging
import sys
from collections import deque
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import Enum, auto
from time import monotonic, perf_counter
from typing import TYPE_CHECKING, Any, NoReturn

from .._adb import RECV_SIZE, ShellStream, ShellV2Decoder
from .._attribution import PackageAttributor
from .._errors import STDERR_LINES as _STDERR_LINES
from .._errors import LogprobeError
from .._feed import Feeder
from .._marks import FlushRequest, Marks
from .._outbox import Outbox, _Ledger
from .._records import DeviceEnd, DeviceFailed, DeviceSummary, Gap
from .._resume import SDK_COMMAND, t_arg

if TYPE_CHECKING:
    import socket
    import threading
    from collections.abc import Callable, Sequence

    from .._conditions import Condition
    from .._device import Device
    from .._entry import LogEntry
    from .._identity import Seen
    from .._resume import (
        ResumeCheck,
    )
    from .listing import _Listing


# The longest line kept whole; a longer one is cut and counted as truncated.
MAX_LINE_BYTES = 64 * 1024

_MIN_BUFFER_BYTES = 65536
_STDERR_LINE_BYTES = 1024
_STDERR_LOG_RATE = 10  # lines per second
_SDK_COMMAND = SDK_COMMAND
_BOUNDARY_COMMAND = ("date", "+%s")
_LOG = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _DeviceEnded:
    """Queue element: the reader of ``serial`` put its last chunk before this."""

    serial: str


class _Phase(Enum):
    NEW = auto()
    STARTING = auto()
    RUNNING = auto()
    ENDED_EARLY = auto()  # stop() or kill() came first: nothing was connected
    FAILED = auto()  # start() raised


class _Unit:
    """One device of a stream: its feeder, connection, thread and summary fields."""

    __slots__ = (
        "attributor",
        "boot_id",
        "buffers",
        "conn",
        "delivered",
        "device",
        "end",
        "ended_at",
        "error",
        "failure",
        "feeder",
        "handed",
        "idle_after",
        "known",
        "last_gap",
        "left_listing",
        "list_wait_read",
        "list_waited",
        "list_waits",
        "listing",
        "marks",
        "reconnect",
        "seen",
        "serial",
        "stall_after",
        "started_at",
        "t_arg",
        "thread",
    )

    def __init__(
        self,
        device: Device,
        condition: Condition | None,
        reconnect: float,
        since: datetime | None = None,
    ) -> None:
        """``since``: the start time of ``since`` given as a datetime (aware)."""
        self.device = device
        self.reconnect = reconnect
        self.serial = device.serial
        self.feeder = Feeder(
            device.serial,
            condition=condition,
            max_line_bytes=MAX_LINE_BYTES,
            since=since,
        )
        self.started_at = datetime.now(UTC)
        self.ended_at: datetime | None = None
        self.error: LogprobeError | None = None
        # How this device ended (None while it runs), set when its reader ends.
        self.end: DeviceEnd | None = None
        # Entries handed to the caller: yielded by a loop or given to on_entry.
        self.handed = 0
        # With on_device_error="continue": the record of this device's failure
        # while the others go on, queued before its end.
        self.failure: DeviceFailed | None = None
        # The gap of a resume check that was open when the reader ended, queued
        # before the failure and the end.
        self.last_gap: Gap | None = None
        # Who the device is, from the first connection that said it. Until one
        # has (``known``), no line was taken either.
        self.seen: Seen | None = None
        self.known = False
        # The boot id of the device that the current connection reads, or "".
        self.boot_id = ""
        self.conn: ShellStream | None = None
        self.thread: threading.Thread | None = None
        self.marks = Marks(device.serial)
        # The ``-T`` value of the first connection: it starts the backlog
        # read of ``since="now"`` (set when the device clock is read) or the
        # read from ``since`` given as a time, and is used again when a
        # reconnect has no line to resume from.
        self.t_arg: str | None = None if since is None else t_arg(since)
        # Seconds the reader may wait for room before it closes its connection
        # itself (``detect_skips`` on an older logd); None: as long as it takes.
        self.stall_after: float | None = None
        # Seconds without any data after which the reader closes its connection
        # and connects again (``idle_timeout``); None: no limit.
        self.idle_after: float | None = None
        # The log buffers to read (``-b``); None: the device's default ones.
        self.buffers: tuple[str, ...] | None = None
        # Decides the lines of a condition on the app; the feeder then passes
        # every line, and the entries it delivers are counted here.
        self.attributor = (
            PackageAttributor(condition, serial=device.serial)
            if condition is not None and condition._has_package()
            else None
        )
        if self.attributor is not None and self.attributor.reporting:
            self.attributor.use_sizes(self.feeder.line_sizes)
        self.delivered = 0
        # The regular package list while it runs beside the reader.
        self.listing: _Listing | None = None
        # A regular list the reader told to give up when it ended; its thread
        # may still be running (`LogStream.join` waits for it).
        self.left_listing: _Listing | None = None
        # The network reads that waited for a package list (each at most
        # once, also when several of its parts waited), the seconds all those
        # waits took (the reader received nothing meanwhile), and when the
        # last counted read arrived (``perf_counter``).
        self.list_waits = 0
        self.list_waited = 0.0
        self.list_wait_read: float | None = None

    def count_list_wait(self, received: float) -> None:
        """A part of the read that arrived at ``received`` waits for a list."""
        if self.list_wait_read != received:
            self.list_wait_read = received
            self.list_waits += 1

    def summary(self, waited: float = 0.0) -> DeviceSummary:
        """This device's summary; ``waited`` comes from the queue's ledger."""
        handed = self.handed  # first, so that a live copy keeps it <= entries
        feeder = self.feeder
        attributor = self.attributor
        return DeviceSummary(
            serial=self.serial,
            started_at=self.started_at,
            ended_at=self.ended_at,
            lines=feeder.lines,
            entries=feeder.entries - self.marks.dropped
            if attributor is None
            else self.delivered,
            unparsed=feeder.unparsed,
            truncated=feeder.truncated,
            gaps=feeder.gaps,
            lost=feeder.lost,
            reconnects=feeder.reconnects,
            unattributed=0 if attributor is None else attributor.unattributed,
            flush=self.marks.state,
            error=self.error,
            delivered=handed,
            end=self.end,
            waited=waited,
            isolated=0 if attributor is None else attributor.isolated,
            list_waits=self.list_waits,
            list_waited=self.list_waited,
            reports_cut=feeder.reports_cut
            + (0 if attributor is None else attributor.reports_cut),
        )


class _CoreBase[O: _Ledger]:
    """The state the readers, the consumer and the public stream share.

    The blocking stream's `_Core` and the asyncio stream's core differ only in
    the queue (``O``) and in whether the writes below need a lock.
    """

    __slots__ = (
        "by_serial",
        "continue_on_error",
        "ended_seen",
        "error_given",
        "errors",
        "expected",
        "failures",
        "flush",
        "iterating",
        "outbox",
        "rest",
        "rest_pos",
        "units",
    )

    def __init__(self, units: Sequence[_Unit], outbox: O) -> None:
        self.units = units
        self.by_serial = {unit.serial: unit for unit in units}
        self.outbox = outbox
        # on_device_error="continue": a device's failure ends only that device.
        self.continue_on_error = False
        self.failures: list[LogprobeError] = []  # the devices' errors, in order
        # The first element is the stream's error and never changes.
        self.errors: list[BaseException] = []
        # True once the loop (iteration) raised the stream's error to the caller:
        # the end of the with block then does not raise it a second time.
        self.error_given = False
        # The entries taken from the queue and not yet handed to the caller.
        self.rest: list[LogEntry | Gap | DeviceFailed] = []
        self.rest_pos = 0
        self.expected = 0  # device ends the consumer waits for (readers started)
        self.ended_seen = 0  # written by the consumer only
        self.iterating = False
        # Set once by the first stop(flush=).
        self.flush: FlushRequest | None = None

    def give_error(self, error: BaseException) -> NoReturn:
        """Raise ``error`` from the loop and remember that the caller got it.

        The end of the with block does not raise an error the loop raised. The
        mark is set only while ``error`` itself is leaving this function, so a
        Ctrl-C that replaces it leaves the mark unset (the exit still raises
        ``error``), and a mark from an earlier raise is never taken back.
        """
        try:
            raise error
        finally:
            if sys.exception() is error:
                self.error_given = True

    def cancelled(self) -> bool:
        self.outbox.stop_if_due()  # a flush deadline cancels as a stop does
        return self.outbox.stopping

    def isolate(self, error: LogprobeError) -> bool:
        """With ``on_device_error="continue"``: whether a device's failure with
        ``error`` ends only that device (anything but an ``internal_error``).

        Called once per failed device. The failure is counted; see
        `all_failed`.
        """
        if not self.continue_on_error or error.code == "internal_error":
            return False
        self.failures.append(error)
        return True

    def all_failed(self) -> bool:
        """True once every device failed (each was counted by `isolate`).

        Two readers that fail at once may both see it; failing the stream with
        the first failure is the same for both.
        """
        return len(self.failures) >= len(self.units)

    def fail(self, error: BaseException, *, kill: bool = False) -> None:
        """Remember ``error`` (the first one wins) and stop the stream."""
        self.record_error(error)
        if kill:
            self.outbox.request_kill()
        else:
            self.outbox.request_stop()

    def request_flush(self, seconds: float, deadline_at: float | None = None) -> None:
        """Ask every reader to flush within ``seconds``, unless already stopping.

        Does nothing after a stop or kill and after an earlier flush request.
        The moment and the readers' queue waits are copied in one step, so no
        wait is counted twice or missed. ``deadline_at`` (``perf_counter``):
        see `FlushRequest`; the queue then stops by itself at that time.
        """
        outbox = self.outbox
        if self.flush is None and not outbox.stopping:
            now = perf_counter()
            self.flush = FlushRequest(seconds, now, outbox._totals(now), deadline_at)
            if deadline_at is not None:
                outbox.stop_at(deadline_at)
                outbox.stop_if_due()
            outbox.interrupt_waiters()  # a reader in a put notices at once

    def past_deadline(self) -> bool:
        """True when the flush deadline stopped the stream (now or before).

        False without a deadline, before it, and when a stop or kill came
        first. The queue stops at the deadline by itself while it waits; this
        makes it stop for a reader that is not waiting for it.
        """
        return self.outbox.stop_if_due()

    def record_error(self, error: BaseException) -> None:
        """Keep ``error`` as the stream's error unless there is one already."""
        if not self.errors:
            self.errors.append(error)

    @property
    def error(self) -> BaseException | None:
        return self.errors[0] if self.errors else None

    @property
    def drained(self) -> bool:
        """True when the consumer has taken everything there will ever be."""
        return self.ended_seen >= self.expected or self.outbox.killed


class _Core(_CoreBase[Outbox]):
    """The blocking stream's shared state: the base, with the outbox's lock.

    The first error and the flush request are written by many threads, so those
    two writes are made under the outbox's condition (the first error wins).
    """

    __slots__ = (
        "callback_abandoned",
        "consumer",
        "consumer_detached",
        "in_callback",
        "readers_done",
    )

    def __init__(self, units: list[_Unit], outbox: Outbox) -> None:
        super().__init__(units, outbox)
        self.consumer: threading.Thread | None = None
        # kill(wait_callback=False) was called: join() and the with exit do not
        # wait for the consumer thread (a running on_entry) any more.
        self.callback_abandoned = False
        # join() returned while the consumer was still running: an exception
        # from on_entry after that is logged, not kept as the stream's error.
        self.consumer_detached = False
        # True while the consumer thread is inside an on_entry call.
        self.in_callback = False
        # The devices whose reader has recorded everything, in that order.
        self.readers_done: list[_Unit] = []

    def wake_readers(self) -> None:
        """Let the readers see a stop or kill at once, not at their next check.

        Call it after the request: a reader looks for that before each receive, so
        one that is not waiting now, or that connects later, sees it anyway. Takes
        no lock and does not wait.
        """
        for unit in self.units:
            conn = unit.conn
            if conn is not None:
                conn.wake()

    def fail(self, error: BaseException, *, kill: bool = False) -> None:
        super().fail(error, kill=kill)
        self.wake_readers()

    def settle(self) -> BaseException | None:
        """The stream's error as join() reports it, decided under the lock.

        After kill(wait_callback=False), a consumer that is still running is
        detached in the same step: an on_entry exception from now on is
        logged, not kept. So an exception is either raised by this join()
        (it came first) or logged (it came after), never both or neither.
        """
        with self.outbox._space:
            if self.callback_abandoned:
                consumer = self.consumer
                if consumer is not None and consumer.is_alive():
                    self.consumer_detached = True
            return self.error

    def consumer_failed(self, error: BaseException) -> None:
        """``on_entry`` raised: keep it as the stream's error, or log it.

        After join() stopped waiting for the callback, the exception is logged
        on this module's logger and not kept, so a later join() returns the
        same result as the one that returned.
        """
        with self.outbox._space:
            detached = self.consumer_detached
            if not detached:
                super().record_error(error)
        self.outbox.request_kill()
        self.wake_readers()
        if detached:
            _LOG.error(
                "on_entry raised after join() stopped waiting for it "
                "(kill(wait_callback=False)); join() does not raise it",
                exc_info=(type(error), error, error.__traceback__),
            )

    def request_flush(self, seconds: float, deadline_at: float | None = None) -> None:
        with self.outbox._space:
            super().request_flush(seconds, deadline_at)

    def record_error(self, error: BaseException) -> None:
        with self.outbox._space:
            super().record_error(error)


class _StderrTail:
    """The last lines a command wrote to stderr; logs them at a limited rate.

    With ``held`` it logs nothing before `release`.
    """

    def __init__(
        self,
        serial: str,
        clock: Callable[[], float] = monotonic,
        *,
        held: bool = False,
    ) -> None:
        self._held = held
        self._serial = serial
        self._clock = clock
        self._lines: deque[str] = deque(maxlen=_STDERR_LINES)
        self._partial = b""
        self._window = -1.0e9
        self._logged = 0

    def feed(self, data: bytes) -> None:
        *complete, self._partial = (self._partial + data).split(b"\n")
        self._partial = self._partial[:_STDERR_LINE_BYTES]
        for raw in complete:
            line = raw[:_STDERR_LINE_BYTES].decode("utf-8", "replace").rstrip("\r")
            if not line:
                continue
            self._lines.append(line)
            if not self._held:
                self._log(line)

    def release(self) -> None:
        """Log the lines kept so far, and every later one as it comes."""
        if self._held:
            self._held = False
            for line in self._lines:
                self._log(line)

    def _log(self, line: str) -> None:
        now = self._clock()
        if now - self._window >= 1.0:
            self._window = now
            self._logged = 0
        if self._logged < _STDERR_LOG_RATE:
            self._logged += 1
            _LOG.warning("logcat on %s wrote to stderr: %s", self._serial, line)

    def lines(self) -> list[str]:
        partial = self._partial.decode("utf-8", "replace").rstrip("\r")
        if not partial:
            return list(self._lines)
        return [*list(self._lines)[1 - _STDERR_LINES :], partial]


def _internal_error(serial: str, cause: Exception) -> LogprobeError:
    error = LogprobeError(
        "internal_error",
        f"the reader of {serial} failed: {cause!r}",
        {"serial": serial},
    )
    error.__cause__ = cause
    return error


def _receive(sock: socket.socket) -> bytes | None:
    """Receive from ``sock``: None when the timeout passed, ``b""`` at the end."""
    try:
        return sock.recv(RECV_SIZE)
    except TimeoutError:
        return None
    except OSError:
        return b""  # the connection broke: no exit packet


class _RunBase:
    """What one connection of a device knows, whatever it is read with."""

    __slots__ = (
        "check",
        "exit_status",
        "foreign",
        "gone",
        "head",
        "idle",
        "opened_at",
        "opened_perf",
        "output_since",
        "silent",
        "stalled",
        "tail",
    )

    def __init__(self, serial: str, check: ResumeCheck | None) -> None:
        # Held until the device is known to be the same.
        self.tail = _StderrTail(serial, held=True)
        self.check = check
        self.opened_at = monotonic()
        # The same moment on the fine clock that times the waits for room.
        self.opened_perf = perf_counter()
        self.output_since: float | None = None  # when the first stdout arrived
        self.exit_status: int | None = None
        # The reader closed the connection because it waited too long for room.
        self.stalled = False
        # Seconds of receive waits without any data since the last data (waits
        # for room in the queue do not count), and whether the reader closed
        # the connection because they reached ``idle_timeout``.
        self.silent = 0.0
        self.idle = False
        # The output before logcat's, which says who the device is; None once it
        # was taken off (`_identity`).
        self.head: bytes | None = b""
        # Whether the device may have been away before this connection, and the
        # error when it is not known to be the same.
        self.gone = False
        self.foreign: LogprobeError | None = None

    def pending(self) -> ResumeCheck | None:
        """The resume check while it waits for lines, else None."""
        if self.head is not None:
            return None
        check = self.check
        return check if check is not None and not check.finished else None


class _Run(_RunBase):
    """One connection of the blocking reader: socket stream and decoder."""

    __slots__ = ("conn", "decoder")

    def __init__(
        self, conn: ShellStream, serial: str, check: ResumeCheck | None
    ) -> None:
        super().__init__(serial, check)
        self.conn = conn
        self.decoder = ShellV2Decoder()

    def stall(self) -> None:
        """Close the connection: the reader waited too long for room."""
        self.stalled = True
        self.conn.close()


def _time_left(
    core: _CoreBase[Any], unit: _Unit, now: float | None = None
) -> float | None:
    """The seconds until the device's nearest deadline, or None when it has none.

    The deadlines are the flush budget and the start marker's time (see
    `Marks.nearest`). Zero or less means one has passed; a flush whose budget is
    used up has ended as ``timed_out`` (``unit.marks.over``).
    """
    return _time_left_owner(core, unit, now)[0]


def _time_left_owner(
    core: _CoreBase[Any], unit: _Unit, now: float | None = None
) -> tuple[float | None, bool]:
    """`_time_left`, and whether the flush budget is that deadline
    (`Marks.nearest_owner`)."""
    marks = unit.marks
    waited = 0.0
    if core.flush is not None:
        marks.adopt(core.flush)
        waited = core.outbox.backpressure().get(unit.serial, 0.0)
    return marks.nearest_owner(perf_counter() if now is None else now, waited)


def _failure_of(unit: _Unit, failure: Exception) -> LogprobeError:
    """The error a reader that failed ends the stream with."""
    if isinstance(failure, LogprobeError):  # the decoder: a broken packet
        failure.details.setdefault("serial", unit.serial)
        return failure
    return _internal_error(unit.serial, failure)  # a bug; end the stream
