"""Records that describe what a stream could not deliver, and how it ended.

A ``Gap`` marks a place where log lines may be missing or repeated. A
``DeviceSummary`` counts what one device's stream read and delivered, and a
``StreamSummary`` collects the summaries of all devices.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from ._entry import LogEntry
from ._errors import LogprobeError

GAP_SCHEMA = "logprobe.gap/1"
DEVICE_FAILED_SCHEMA = "logprobe.device_failed/1"
SUMMARY_SCHEMA = "logprobe.summary/1"
SNAPSHOT_SCHEMA = "logprobe.snapshot/1"

GapReason = Literal["ring_rotated", "continuity_unknown", "device_reported"]
GapCause = Literal["released", "disconnected", "stalled", "idle", "notice"]
FlushState = Literal["not_requested", "done", "timed_out", "failed", "cancelled"]
DeviceEnd = Literal["stopped", "killed", "failed", "stopped_by_other_device"]

_INCOMPLETE_FLUSH = frozenset({"timed_out", "failed", "cancelled"})


@dataclass(frozen=True, slots=True)
class Gap:
    """A place in a device's stream where lines may be missing or repeated.

    Attributes:
        serial: The device the gap belongs to.
        reason: ``ring_rotated`` (lines read before a reconnect were not
            replayed in time, so the device probably no longer has them),
            ``continuity_unknown`` (it could not be verified that the new
            connection continues the old one; lines may be missing or
            repeated) or ``device_reported`` (the device itself reported
            dropped lines).
        cause: How the connection ended (``released``, ``disconnected``,
            ``stalled``, ``idle``), or ``notice`` for ``device_reported``.
        detected_at: By the host clock (aware UTC): when the ``chatty``
            notice was read, or, for the other reasons, when the reconnect was
            planned.
        start_at: Roughly where in the device's time the gap lies, by the
            device clock; a hint, not a guaranteed bound. None when unknown.
        lost: The number of lost lines, when the device says so.
    """

    serial: str
    reason: GapReason
    cause: GapCause
    detected_at: datetime
    start_at: datetime | None
    lost: int | None = None

    def to_dict(self) -> dict[str, Any]:
        """The gap as a dict that ``json.dumps`` accepts.

        Always present: ``schema`` (``"logprobe.gap/1"``), ``serial``,
        ``reason``, ``cause`` and ``detected_at``. ``start_at`` and ``lost``
        are present only when not None. Datetimes are ``isoformat()`` strings.
        """
        data: dict[str, Any] = {
            "schema": GAP_SCHEMA,
            "serial": self.serial,
            "reason": self.reason,
            "cause": self.cause,
            "detected_at": self.detected_at.isoformat(),
        }
        if self.start_at is not None:
            data["start_at"] = self.start_at.isoformat()
        if self.lost is not None:
            data["lost"] = self.lost
        return data


@dataclass(frozen=True, slots=True)
class DeviceFailed:
    """One device of a stream failed, and the others went on.

    Yielded by `LogStream.items` (and `AsyncLogStream.items`) in place, after
    the device's last entries, with ``on_device_error="continue"``. Plain
    iteration skips it, as it skips `Gap`. The device's summary has the same
    error, and ``end`` ``"failed"``.

    Attributes:
        serial: The device that failed.
        error: Why it failed (see `logprobe.stream` for the codes).
        detected_at: When its reader ended (host clock, aware UTC).

    Records that carry an error compare equal only when they share the same
    error object, because ``LogprobeError`` compares by identity.
    """

    serial: str
    error: LogprobeError
    detected_at: datetime

    def to_dict(self) -> dict[str, Any]:
        """The record as a dict that ``json.dumps`` accepts.

        ``schema`` (``"logprobe.device_failed/1"``), ``serial``,
        ``detected_at`` (an ``isoformat()`` string) and ``error`` as
        ``{"code": ..., "message": ...}``, as in a summary.
        """
        return {
            "schema": DEVICE_FAILED_SCHEMA,
            "serial": self.serial,
            "detected_at": self.detected_at.isoformat(),
            "error": {"code": self.error.code, "message": self.error.message},
        }


@dataclass(frozen=True, slots=True)
class DeviceSummary:
    """What one device's stream read and delivered.

    Attributes:
        serial: The device.
        started_at: When the stream started.
        ended_at: When it ended; None while it is still running.
        lines: Physical lines read, including lines the condition removed
            (replayed duplicates and markers excluded).
        entries: Entries that passed the condition and were handed to the
            output queue, including those that a kill or an exception of
            ``on_entry`` dropped before they were delivered.
        unparsed: Lines that could not be parsed, including lines the
            condition removed afterwards.
        truncated: Lines that were cut short at the line length limit,
            including lines the condition removed afterwards.
        gaps: Number of gaps reported.
        lost: Total of the lost-line counts that are known.
        reconnects: Number of reconnections.
        unattributed: With a condition on the app, lines whose app could not
            be determined, plus lines that may have been judged with an
            outdated package list (see `logprobe.Package`); 0 without one.
        flush: Outcome of the flush request: ``not_requested``, ``done``,
            ``timed_out``, ``failed`` or ``cancelled``.
        error: The error that ended this device (its reader, or the start
            while this device was being prepared or connected), or None. A
            device that was only stopped because another device failed has
            None (and ``end`` is ``"stopped_by_other_device"``); iteration and
            ``join()`` raise the stream's error, and so does the ``with`` exit
            unless the loop raised it already.
        delivered: Entries handed to your code: yielded by a loop over the
            stream (or `LogStream.items`), or given to ``on_entry``. It is
            ``entries`` minus those a kill, an early exit or a failing
            ``on_entry`` dropped, and those still queued while the stream runs.
        end: How this device ended, or None while it runs: ``"stopped"`` (a
            ``stop()``, ``stop(flush=...)`` or the end of the ``with`` block
            after the loop ended), ``"killed"`` (``kill()``, an early exit, a
            failing ``on_entry`` or Ctrl-C: the queue was dropped),
            ``"failed"`` (this device's own error, in ``error``) or
            ``"stopped_by_other_device"`` (another device failed, so the
            whole stream ended).
        waited: Seconds this device's reader waited for room in the full
            queue in all, because your code took entries more slowly than the
            device logged them.
        isolated: With a condition on the app, lines of isolated processes
            (app ids 90000 to 99999 of any user, such as a WebView renderer),
            including lines the condition removed afterwards; 0 without one.
            No package owns such a line, so a `Package` term never accepts
            it; the count shows how many there were. It does not affect
            ``complete``.
        list_waits: With a condition on the app, the network reads with a line
            that needed a newer package list, so that the reader waited for
            one before it received more; 0 without one. A read counts once,
            also when several of its parts (chunks of 2,048 lines, or the
            asyncio stream's parts of about 8 KiB) waited, and also when it
            gave up at once, with too little of its time left for a list, or
            was cancelled during the wait. The list taken at the start is not
            counted. It does not affect ``complete``.
        list_waited: The seconds all those waits took in all (a float; each
            waiting part adds its own wait).
        reports_cut: With a ``Crash(report=True)`` or ``Anr(report=True)``
            term, the crash and ANR reports longer than 2,000 lines, whose
            rest was not delivered (see `logprobe.Crash`); 0 without one.
            Each report counts once. It does not affect ``complete``: what
            the device logged was read, and the condition chose to leave the
            rest out.

    Summaries that carry an error compare equal only when they share the
    same error object, because ``LogprobeError`` compares by identity;
    compare ``error.code``, ``error.message`` and ``error.details`` instead.
    """

    serial: str
    started_at: datetime
    ended_at: datetime | None
    lines: int
    entries: int
    unparsed: int
    truncated: int
    gaps: int
    lost: int
    reconnects: int
    unattributed: int
    flush: FlushState
    error: LogprobeError | None
    delivered: int = 0
    end: DeviceEnd | None = None
    waited: float = 0.0
    isolated: int = 0
    list_waits: int = 0
    list_waited: float = 0.0
    reports_cut: int = 0

    @property
    def complete(self) -> bool:
        """True when nothing is known to be missing, uncertain or failed.

        That means no gaps, no unattributed lines, no unparsed lines, no
        truncated lines, a flush that did not time out, fail or get
        cancelled, and no error. It describes what the stream read: entries
        that a kill, an early exit or a failing ``on_entry`` dropped do not
        make it False; compare ``delivered`` with ``entries``, and look at
        ``end``, for what reached your code and how the device ended.
        """
        return (
            self.gaps == 0
            and self.unattributed == 0
            and self.unparsed == 0
            and self.truncated == 0
            and self.flush not in _INCOMPLETE_FLUSH
            and self.error is None
        )

    def to_dict(self) -> dict[str, Any]:
        """The summary as a dict that ``json.dumps`` accepts.

        The counts are always written, even when 0, as are ``flush``,
        ``complete``, ``delivered``, ``waited`` (seconds, a float),
        ``isolated``, ``list_waits``, ``list_waited`` (seconds, a float) and
        ``reports_cut``.
        ``ended_at`` and ``end`` are written only once the device has
        ended, and ``error`` only when there is one, as
        ``{"code": ..., "message": ...}``. Datetimes are ``isoformat()``
        strings.
        """
        data: dict[str, Any] = {
            "schema": SUMMARY_SCHEMA,
            "serial": self.serial,
            "started_at": self.started_at.isoformat(),
            "lines": self.lines,
            "entries": self.entries,
            "unparsed": self.unparsed,
            "truncated": self.truncated,
            "gaps": self.gaps,
            "lost": self.lost,
            "reconnects": self.reconnects,
            "unattributed": self.unattributed,
            "flush": self.flush,
            "complete": self.complete,
            "delivered": self.delivered,
            "waited": self.waited,
            "isolated": self.isolated,
            "list_waits": self.list_waits,
            "list_waited": self.list_waited,
            "reports_cut": self.reports_cut,
        }
        if self.ended_at is not None:
            data["ended_at"] = self.ended_at.isoformat()
        if self.end is not None:
            data["end"] = self.end
        if self.error is not None:
            data["error"] = {
                "code": self.error.code,
                "message": self.error.message,
            }
        return data


@dataclass(frozen=True, slots=True)
class StreamSummary:
    """The summaries of all devices of a stream.

    Attributes:
        devices: One summary per device.
    """

    devices: tuple[DeviceSummary, ...]

    @property
    def complete(self) -> bool:
        """True when every device's summary is complete (see `DeviceSummary`).

        It tells whether the stream noticed nothing missing, uncertain or
        failed in what it read, not whether your code received every entry.
        """
        return all(device.complete for device in self.devices)

    def to_dict(self) -> list[dict[str, Any]]:
        """One summary dict per device, in order.

        Each element is a complete summary record, so serialize them as one
        JSON line per device.
        """
        return [device.to_dict() for device in self.devices]


@dataclass(frozen=True, slots=True)
class DumpResult:
    """What `Device.snapshot` (or `Device.asnapshot`) read, and how it ended.

    A snapshot never raises for what happens on the device or the adb server:
    the error is here instead, with the entries read before it.

    Attributes:
        serial: The device.
        entries: The matching entries in log order (at most ``max_entries``).
        ended: True when logcat finished and everything it printed was read.
            False when the read stopped early: an error, the timeout, or the
            read stopped at ``max_entries`` with ``keep="oldest"``.
        limited: True when ``max_entries`` cut the list: more entries matched
            than it keeps (``keep="newest"``), or the read stopped once it
            had them (``keep="oldest"``, so more may have matched; this is
            also so when exactly that many matched before the end). False
            when the read went on to the end and every matching entry is in
            the list.
        error: Why the read failed: a `LogprobeError` (as `Device.dump`
            raises it), a `DumpTimeoutError` (the timeout, or 30 seconds
            without output), or a ``TimeoutError``; None when it did not
            fail.
        reports_cut: With a ``Crash(report=True)`` or ``Anr(report=True)``
            term, the crash and ANR reports longer than 2,000 lines, whose
            rest was left out (see `logprobe.Crash`); 0 without one. It does
            not affect ``complete``. It is counted as the lines are read,
            before ``max_entries`` chooses the entries to keep, so it may
            count a report none of whose lines are in ``entries``.

    Results that carry an error compare equal only when they share the same
    error object, because the errors compare by identity.
    """

    serial: str
    entries: tuple[LogEntry, ...]
    ended: bool
    limited: bool
    error: LogprobeError | TimeoutError | None
    reports_cut: int = 0

    @property
    def complete(self) -> bool:
        """True when these are all the matching entries of what logcat printed
        (with ``tail``, of its last records only).

        That means logcat finished (``ended``), ``max_entries`` did not cut
        the list (not ``limited``) and there was no error.
        """
        return self.ended and not self.limited and self.error is None

    def to_dict(self) -> dict[str, Any]:
        """The result without its entries, as a dict that ``json.dumps`` accepts.

        ``schema`` (``"logprobe.snapshot/1"``), ``serial``, ``count`` (the
        number of entries), ``ended``, ``limited``, ``complete`` and
        ``reports_cut``, always;
        ``error`` only when there is one, as ``{"code": ..., "message":
        ...}``, with the code ``"timeout"`` for a timeout. Write the entries
        themselves with `export_logs`.
        """
        data: dict[str, Any] = {
            "schema": SNAPSHOT_SCHEMA,
            "serial": self.serial,
            "count": len(self.entries),
            "ended": self.ended,
            "limited": self.limited,
            "complete": self.complete,
            "reports_cut": self.reports_cut,
        }
        error = self.error
        if isinstance(error, LogprobeError):
            data["error"] = {"code": error.code, "message": error.message}
        elif error is not None:
            data["error"] = {"code": "timeout", "message": str(error)}
        return data
