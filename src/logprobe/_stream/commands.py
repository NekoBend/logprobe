"""Markers, one-shot device commands and the steps before the first read."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

from time import perf_counter
from typing import TYPE_CHECKING, Any

from .. import _adb, _marks
from .._adb import TICK, ShellStream, logcat_argv
from .._errors import LogprobeError
from .._errors import command_failed as _command_failed
from .._feed import new_marker
from .._identity import READ_IDENTITY, read_seen
from .._marks import Act, Phase, Step
from .._parse.uid import isolated_start
from .._resume import (
    read_sdk,
    skips_silently,
    stall_limit,
)
from .list_rules import _sample_clock, _set_boundary, _start_list_late
from .listing import _take_list
from .state import _BOUNDARY_COMMAND, _LOG, _SDK_COMMAND

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from .._adb import ShellResult
    from .state import _Core, _CoreBase, _Unit


_STOPPED = Step(Act.END)


def _marking_step(core: _CoreBase[Any], unit: _Unit) -> Step:
    """The next thing the device's markers ask for; ``END`` once the stream stops.

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    outbox = core.outbox
    marks = unit.marks
    if core.flush is not None:
        marks.adopt(core.flush)
        core.past_deadline()  # the stream stops then, as after stop()
    if outbox.stopping:
        return _STOPPED
    waited = 0.0
    if marks.request is not None:
        waited = outbox.backpressure().get(unit.serial, 0.0)
    step = marks.step(perf_counter(), waited)
    if step.act is Act.LATE:
        raise _start_marker_late(unit)
    return step


def _read_limit(step: Step) -> float | None:
    """The longest the next receive may wait after ``step``; None: read no more."""
    if step.act is Act.END:
        return None
    return TICK if step.limit is None else min(TICK, step.limit)


def _marking(core: _Core, unit: _Unit) -> float | None:
    """Do what the markers ask before the next receive.

    Returns the longest the receive may wait, or None when this connection is
    not to be read any more (the flush is over, or the stream stopped).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    while True:
        step = _marking_step(core, unit)
        if step.act is not Act.WRITE:
            return _read_limit(step)
        _write_marker(core, unit, step)


def _start_marker_late(unit: _Unit) -> LogprobeError:
    argv = _marks.marker_argv(unit.marks.start_token or "")
    return LogprobeError(
        "device_command_failed",
        f"the start marker written on {unit.serial} did not come back within "
        f"{_marks.START_WAIT:g} seconds",
        {"serial": unit.serial, "command": argv, "exit_status": 0, "stderr": []},
    )


def _marker_command(unit: _Unit, step: Step) -> tuple[list[str], float]:
    """The command that writes the flush marker of ``step``, and its time limit.

    The reader remembers the marker before writing it, so a marker that comes
    back before the command returns is not missed.
    """
    unit.feeder.expect(step.token)
    limit = _marks.COMMAND_LIMIT if step.limit is None else step.limit
    return _marks.marker_argv(step.token), limit


def _write_marker(core: _Core, unit: _Unit, step: Step) -> None:
    """Write the flush marker of ``step``; its outcome goes to the unit's marks.

    A command that stops because the stream stopped leaves no outcome, and
    neither does one that ended while the stream stopped: the stop wins, and
    the caller sees the flag.
    """
    argv, limit = _marker_command(unit, step)
    try:
        result = unit.device._run_command(argv, limit, core.cancelled)
    except _adb.Cancelled:
        return
    except (TimeoutError, LogprobeError, OSError):  # no exit status
        unit.marks.command_done(None)
        return
    if core.cancelled():  # a stop that came while the command ended wins
        return
    unit.marks.command_done(result.exit_status)


def _command_timed_out(unit: _Unit, argv: list[str]) -> LogprobeError:
    """The error for a command the start needs that took longer than the limit."""
    outcome = f"did not finish within {_marks.COMMAND_LIMIT:g} seconds"
    return _command_failed(unit.serial, argv, None, outcome=outcome)


def _succeeded(unit: _Unit, argv: list[str], result: ShellResult) -> ShellResult:
    """``result`` when the command exited with status 0, else the error."""
    if result.exit_status != 0:
        raise _command_failed(unit.serial, argv, result.exit_status, result.stderr)
    return result


def _one_shot(core: _Core, unit: _Unit, argv: list[str]) -> ShellResult:
    """Run a command the start needs; return its result (exit status 0 only).

    Raises:
        LogprobeError: ``device_command_failed`` when the command exits with a
            non-zero status, ends without one or takes longer than the limit.
    """
    try:
        result = unit.device._run_command(argv, _marks.COMMAND_LIMIT, core.cancelled)
    except TimeoutError:
        raise _command_timed_out(unit, argv) from None
    return _succeeded(unit, argv, result)


def _device_clock(unit: _Unit, argv: list[str], result: ShellResult) -> int:
    """The device clock in whole seconds from the result of ``date +%s``."""
    clock = _marks.parse_clock(result.stdout)
    if clock is None:
        shown = result.stdout[:80].decode("utf-8", "replace").strip()
        outcome = f"did not print a time (it printed {shown!r})"
        raise _command_failed(unit.serial, argv, 0, result.stderr, outcome=outcome)
    return clock


def _begin_start_marker(unit: _Unit, clock: int) -> list[str]:
    """Remember the start marker, and return the command that writes it.

    The marker is remembered before it is written. The first connection starts
    one second before the clock, so that the marker is replayed even when the
    time stamp the device gives it is a little earlier than the clock read.
    """
    token = new_marker("start")
    unit.feeder.expect(token)
    unit.marks.skip_until(token)
    unit.t_arg = _marks.since_t_arg(clock)
    return _marks.marker_argv(token)


def _prepare_since(core: _Core, unit: _Unit) -> None:
    """Read the device clock and write the start marker, for ``since="now"``."""
    argv = list(_BOUNDARY_COMMAND)
    before = perf_counter()
    result = _one_shot(core, unit, argv)
    clock = _device_clock(unit, argv, result)
    _sample_clock(unit, clock, before)
    _one_shot(core, unit, _begin_start_marker(unit, clock))


def _judge_logd(unit: _Unit, result: ShellResult | None) -> None:
    """Set the device's stall limit from the result of ``getprop ro.build.version.sdk``.

    ``result`` is None when the command took longer than its limit. A level that
    cannot be read counts as an older logd, and a WARNING says why. A newer
    logd cuts slow readers off itself and needs no limit: an INFO says that
    ``detect_skips`` is ignored there.
    """
    sdk, reason = read_sdk(result)
    if sdk is None:
        _LOG.warning(
            "could not read the API level of %s (%s); detect_skips treats its "
            "logd as one that skips lines silently",
            unit.serial,
            reason,
        )
    elif not skips_silently(sdk):
        _LOG.info(
            "logd on %s (API level %d) cuts slow readers off itself; "
            "detect_skips is not needed there and is ignored",
            unit.serial,
            sdk,
        )
    unit.stall_after = stall_limit(sdk)


def _use_sdk(unit: _Unit, result: ShellResult | None, *, detect_skips: bool) -> None:
    """Read isolated uid names as the result of ``getprop ro.build.version.sdk``
    says (None: timed out).

    The level sets the start of isolated uids for the device's entries
    (`isolated_start`). A level that cannot be read keeps the reading of
    Android 10 and later; a DEBUG line says so, unless ``detect_skips`` makes
    `_judge_logd` log it already.
    """
    sdk, reason = read_sdk(result)
    unit.feeder.use_isolated_start(isolated_start(sdk))
    if sdk is None and not detect_skips:
        _LOG.debug(
            "could not read the API level of %s (%s); isolated uid names are "
            "read as on Android 10 and later",
            unit.serial,
            reason,
        )


def _check_sdk(core: _Core, unit: _Unit, *, detect_skips: bool) -> None:
    """Read the device's API level once, for its isolated uids and ``detect_skips``.

    A command that fails or takes too long leaves the level unread; an error of
    the adb server or the device fails the start, as in the other start steps.

    Raises:
        LogprobeError: The device or the adb server failed.
    """
    try:
        result = unit.device._run_command(
            _SDK_COMMAND, _marks.COMMAND_LIMIT, core.cancelled
        )
    except TimeoutError:
        result = None
    _use_sdk(unit, result, detect_skips=detect_skips)
    if detect_skips:
        _judge_logd(unit, result)


def _read_boundary(core: _Core, unit: _Unit) -> None:
    """Read the device clock that tells the backlog from new lines.

    For ``since`` None or a time: both read a backlog (from ``since`` on),
    whose lines of removed apps the package list taken next cannot name.

    A command that fails or takes too long leaves the boundary unset; an error
    of the adb server or the device fails the start.

    Raises:
        LogprobeError: The device or the adb server failed.
    """
    before = perf_counter()
    try:
        result = unit.device._run_command(
            _BOUNDARY_COMMAND, _marks.COMMAND_LIMIT, core.cancelled
        )
    except TimeoutError:
        result = None
    _set_boundary(unit, result, before)


def _prepare(core: _Core, unit: _Unit, *, since: bool, detect_skips: bool) -> None:
    """Step one of the start for one device: the checks, the API level, the
    package list and the start marker.

    ``since`` is True for ``since="now"`` (a start marker), False for None or
    a time. The API level is read once, also without ``detect_skips``: it
    tells how isolated uid names are read. With ``detect_skips`` it is read
    first; without it, `_start_steps` reads it once every device is
    prepared, so that no device's clock and start marker wait for it.
    With a condition on the app, the device clock
    (unless ``since``) and the package list come before the start marker. A
    list that fails or takes longer than its limit leaves the device without
    one for a while (a WARNING says so); an adb error fails the start. No line
    is parsed before step two, so the API level is known in time.
    """
    unit.device._require_shell_v2(core.cancelled)
    if detect_skips:
        _check_sdk(core, unit, detect_skips=True)
    if unit.attributor is not None:
        if not since:
            _read_boundary(core, unit)
        deadline = perf_counter() + _marks.COMMAND_LIMIT
        late = _start_list_late()
        _take_list(core, unit, deadline, core.cancelled, late=late, starting=True)
    if since:
        _prepare_since(core, unit)


def _note_identity(unit: _Unit, result: ShellResult | None) -> None:
    """Keep who the device is at the start; a reconnect compares with it."""
    unit.seen = read_seen(result)
    if unit.seen is None:
        _LOG.warning(
            "could not read which device %s is; when it goes away, its stream ends, "
            "since another device could come back with this serial",
            unit.serial,
        )


def _read_identity(core: _Core, unit: _Unit) -> None:
    """The last command of the start, for `_same_device` after a reconnect.

    Raises:
        LogprobeError: The device or the adb server failed.
    """
    try:
        result = unit.device._run_command(
            READ_IDENTITY, _marks.COMMAND_LIMIT, core.cancelled
        )
    except TimeoutError:
        result = None
    _note_identity(unit, result)


type _Step = Callable[[_Core, _Unit], None]


def _start_steps(
    units: Sequence[_Unit], *, since: bool, detect_skips: bool
) -> list[tuple[_Unit, _Step]]:
    """The start's steps before any logcat connection, in order, with the
    device each one is for.

    Every device is prepared (`_prepare`) in turn. Without ``detect_skips``
    each device's API level is read after that, once every start marker is
    written, so that no device's clock and marker wait for another device's
    ``getprop``. Who each device is (`_read_identity`) comes last.
    """

    def prepare(core: _Core, unit: _Unit) -> None:
        _prepare(core, unit, since=since, detect_skips=detect_skips)

    def read_level(core: _Core, unit: _Unit) -> None:
        _check_sdk(core, unit, detect_skips=False)

    steps: list[tuple[_Unit, _Step]] = [(unit, prepare) for unit in units]
    if not detect_skips:
        steps += [(unit, read_level) for unit in units]
    steps += [(unit, _read_identity) for unit in units]
    return steps


def _first_argv(unit: _Unit) -> list[str]:
    """The command line of the device's first logcat connection."""
    return logcat_argv(dump=False, tail=None, t=unit.t_arg, buffers=unit.buffers)


def _arm_start_marker(unit: _Unit) -> None:
    """The reader starts: an awaited start marker must come back in time.

    Not from when the connection opened: the reader starts only once every
    device is connected, and the time another device takes is not this one's.
    """
    if unit.marks.phase is Phase.SKIPPING:
        unit.marks.arm(perf_counter() + _marks.START_WAIT)


def _open_first(core: _Core, unit: _Unit) -> ShellStream:
    """Step two of the start for one device: open its first logcat connection."""
    unit.conn = unit.device._open_logcat(_first_argv(unit), core.cancelled)
    return unit.conn
