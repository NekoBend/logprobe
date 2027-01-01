"""Markers, one-shot device commands and the steps before the first read."""

# ruff: noqa: SLF001  (the stream, its iteration and its devices share internals)

from __future__ import annotations

from time import perf_counter
from typing import TYPE_CHECKING

from .. import _adb, _marks
from .._aadb import AsyncShellStream, arequire_shell_v2
from .._errors import LogprobeError
from .._identity import READ_IDENTITY
from .._marks import Act, Step
from .._stream import (
    _BOUNDARY_COMMAND,
    _SDK_COMMAND,
    _begin_start_marker,
    _command_timed_out,
    _device_clock,
    _first_argv,
    _judge_logd,
    _marker_command,
    _marking_step,
    _note_identity,
    _read_limit,
    _sample_clock,
    _set_boundary,
    _start_list_late,
    _succeeded,
    _Unit,
    _use_sdk,
)
from .listing import _take_list
from .state import _cancellable, _open_logcat, _run_command

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from .._adb import ShellResult
    from .state import _ACore, _AUnit


async def _marking(core: _ACore, unit: _Unit) -> float | None:
    """Do what the markers ask before the next read (see the blocking `_marking`).

    Raises:
        LogprobeError: The start marker did not come back in time.
    """
    while True:
        step = _marking_step(core, unit)
        if step.act is not Act.WRITE:
            return _read_limit(step)
        await _write_marker(core, unit, step)


async def _write_marker(core: _ACore, unit: _Unit, step: Step) -> None:
    """Write the flush marker of ``step``; its outcome goes to the unit's marks.

    A command that stops because the stream stopped leaves no outcome, and
    neither does one that ended while the stream stopped: the stop wins, and
    the caller sees the flag.
    """
    argv, limit = _marker_command(unit, step)
    try:
        result = await _run_command(core, unit, argv, limit)
    except _adb.Cancelled:
        return
    except (TimeoutError, LogprobeError, OSError):  # no exit status
        unit.marks.command_done(None)
        return
    if core.cancelled():  # a stop that came while the command ended wins
        return
    unit.marks.command_done(result.exit_status)


# -- starting ----------------------------------------------------------------------


async def _one_shot(core: _ACore, unit: _Unit, argv: list[str]) -> ShellResult:
    """Run a command the start needs; return its result (exit status 0 only).

    Raises:
        LogprobeError: ``device_command_failed`` when the command exits with a
            non-zero status, ends without one or takes longer than the limit.
    """
    try:
        result = await _run_command(core, unit, argv, _marks.COMMAND_LIMIT)
    except TimeoutError:
        raise _command_timed_out(unit, argv) from None
    return _succeeded(unit, argv, result)


async def _check_sdk(core: _ACore, unit: _Unit, *, detect_skips: bool) -> None:
    """Read the device's API level once, for its isolated uids and
    ``detect_skips`` (see the blocking `_check_sdk`).

    Raises:
        LogprobeError: The device or the adb server failed.
    """
    try:
        result = await _run_command(
            core, unit, list(_SDK_COMMAND), _marks.COMMAND_LIMIT
        )
    except TimeoutError:
        result = None
    _use_sdk(unit, result, detect_skips=detect_skips)
    if detect_skips:
        _judge_logd(unit, result)


async def _read_boundary(core: _ACore, unit: _Unit) -> None:
    """Read the device clock that tells the backlog from new lines (as blocking).

    Raises:
        LogprobeError: The device or the adb server failed.
    """
    before = perf_counter()
    try:
        result = await _run_command(core, unit, _BOUNDARY_COMMAND, _marks.COMMAND_LIMIT)
    except TimeoutError:
        result = None
    _set_boundary(unit, result, before)


async def _prepare(
    core: _ACore, unit: _Unit, *, since: bool, detect_skips: bool
) -> None:
    """Step one of the start for one device: the checks, the API level, the
    package list and the start marker (see the blocking `_prepare`)."""
    await _cancellable(
        arequire_shell_v2(unit.device._address, unit.serial), core.cancelled
    )
    if detect_skips:
        await _check_sdk(core, unit, detect_skips=True)
    if unit.attributor is not None:
        if not since:
            await _read_boundary(core, unit)
        deadline = perf_counter() + _marks.COMMAND_LIMIT
        late = _start_list_late()
        await _take_list(core, unit, deadline, core.cancelled, late=late, starting=True)
    if since:
        argv = list(_BOUNDARY_COMMAND)
        before = perf_counter()
        result = await _one_shot(core, unit, argv)
        clock = _device_clock(unit, argv, result)
        _sample_clock(unit, clock, before)
        await _one_shot(core, unit, _begin_start_marker(unit, clock))


async def _read_identity(core: _ACore, unit: _AUnit) -> None:
    """The last command of the start (see the blocking `_read_identity`)."""
    try:
        result = await _run_command(core, unit, READ_IDENTITY, _marks.COMMAND_LIMIT)
    except TimeoutError:
        result = None
    _note_identity(unit, result)


type _Step = Callable[[_ACore, _AUnit], Awaitable[None]]


def _start_steps(
    units: Sequence[_AUnit], *, since: bool, detect_skips: bool
) -> list[tuple[_AUnit, _Step]]:
    """The start's steps before any logcat connection, in order, with the
    device each one is for (see the blocking `_start_steps`)."""

    async def prepare(core: _ACore, unit: _AUnit) -> None:
        await _prepare(core, unit, since=since, detect_skips=detect_skips)

    async def read_level(core: _ACore, unit: _AUnit) -> None:
        await _check_sdk(core, unit, detect_skips=False)

    steps: list[tuple[_AUnit, _Step]] = [(unit, prepare) for unit in units]
    if not detect_skips:
        steps += [(unit, read_level) for unit in units]
    steps += [(unit, _read_identity) for unit in units]
    return steps


async def _open_first(core: _ACore, unit: _AUnit) -> AsyncShellStream:
    """Step two of the start for one device: open its first logcat connection."""
    stream = await _open_logcat(unit, _first_argv(unit), core.cancelled)
    unit.stream = stream
    return stream
