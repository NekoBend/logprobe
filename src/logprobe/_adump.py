"""Read what a device's logcat holds right now, on asyncio.

The counterpart of :mod:`logprobe._dump` for code that runs on an event loop.
It feeds the same :class:`~logprobe._dump.Collector`, so both keep the same
entries and map the exit status to the same error. No thread, executor or
process is started.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from logprobe import _aadb, _adb, _astream, _dump, _marks, _resume
from logprobe._adb.limits import DEFAULT_TIMEOUT
from logprobe._attribution import ListJob
from logprobe._errors import DumpTimeoutError, LogprobeError

if TYPE_CHECKING:
    from datetime import datetime

    from logprobe._adb import ShellResult
    from logprobe._conditions import Condition
    from logprobe._entry import LogEntry


async def _open(
    address: _adb.ServerAddress, serial: str, argv: list[str]
) -> _aadb.AsyncShellStream:
    """Open the shell connection that runs ``argv`` on the device."""
    return await _aadb.aopen_shell(address, serial, argv)


async def _read_isolated_start(
    address: _adb.ServerAddress, serial: str, deadline: _dump.Deadline
) -> int:
    """Read the device's API level (the blocking `_dump._read_isolated_start`).

    When the dump's time left is what limits the command, its timeout is the
    dump's: an asyncio timer may fire a little before the deadline, so
    ``deadline.passed()`` alone could miss it.
    """
    result: ShellResult | None
    by_deadline = _dump.deadline_limits(deadline, _marks.COMMAND_LIMIT)
    try:
        result = await _aadb.arun_shell(
            address,
            serial,
            _resume.SDK_COMMAND,
            deadline.cap(_marks.COMMAND_LIMIT),
            max_output=_adb.COMMAND_OUTPUT_LIMIT,
        )
    except TimeoutError:
        if by_deadline or deadline.passed():
            raise _dump.overall_timeout(deadline.seconds or 0.0) from None
        result = None
    return _dump.isolated_start_of(serial, result)


async def _take_list(
    address: _adb.ServerAddress, serial: str, deadline: _dump.Deadline
) -> ListJob:
    """Read the device's package list (the blocking `_dump._take_list`)."""
    job = ListJob()
    while not job.finished:
        if deadline.passed():
            raise _dump.overall_timeout(deadline.seconds or 0.0)
        ran: ShellResult | TimeoutError
        try:
            ran = await _aadb.arun_shell(
                address,
                serial,
                job.argv,
                deadline.cap(_marks.COMMAND_LIMIT),
                max_output=_adb.COMMAND_OUTPUT_LIMIT,
            )
        except TimeoutError as error:
            if deadline.passed():
                raise _dump.overall_timeout(deadline.seconds or 0.0) from None
            ran = error
        _dump.take_ran(job, ran)
    return job


async def _set_up(
    address: _adb.ServerAddress,
    serial: str,
    condition: Condition | None,
    deadline: _dump.Deadline,
) -> tuple[_dump.Keep | None, int]:
    """Check the device, read its API level and the package list if needed
    (see the blocking `_dump._set_up`).

    Raises:
        DumpTimeoutError: The dump's ``timeout`` ran out meanwhile.
        LogprobeError: As :func:`logprobe._dump.run_dump`.
    """
    keep: _dump.Keep | None = None
    scope = asyncio.timeout(deadline.left())  # None: no overall limit
    try:
        async with scope:
            await _aadb.arequire_shell_v2(
                address, serial, deadline.cap(DEFAULT_TIMEOUT)
            )
        start = await _read_isolated_start(address, serial, deadline)
        if condition is not None and _dump.needs_list(condition):
            job = await _take_list(address, serial, deadline)
            keep = _dump.package_filter(serial, condition, job)
    except (LogprobeError, TimeoutError) as error:
        # Whatever failed as the time ran out is the dump's timeout; the
        # loop's timer may fire a little early, so its own word counts too.
        late = scope.expired() or deadline.passed()
        if late and not isinstance(error, DumpTimeoutError):
            raise _dump.overall_timeout(deadline.seconds or 0.0) from error
        raise
    return keep, start


async def _open_within(
    address: _adb.ServerAddress,
    serial: str,
    argv: list[str],
    deadline: _dump.Deadline,
) -> _aadb.AsyncShellStream:
    """Open logcat; the handshake keeps its own limits, within the time left.

    Raises:
        DumpTimeoutError: The dump's ``timeout`` ran out meanwhile.
    """
    scope = asyncio.timeout(deadline.left())
    try:
        async with scope:
            return await _open(address, serial, argv)
    except TimeoutError:
        if scope.expired() or deadline.passed():
            raise _dump.overall_timeout(deadline.seconds or 0.0) from None
        raise


async def arun_dump(
    address: _adb.ServerAddress,
    serial: str,
    condition: Condition | None,
    tail: int | None,
    *,
    deadline: _dump.Deadline | None = None,
    max_entries: int | None = None,
    newest: bool = False,
    since: datetime | None = None,
    buffers: tuple[str, ...] | None = None,
    collector: _dump.Collector | None = None,
) -> list[LogEntry]:
    """Run ``logcat -d`` on the device and return the entries ``condition`` keeps.

    Each network read waits at most ``_dump.IDLE_TIMEOUT`` seconds for bytes,
    as in the blocking dump, and the whole dump at most until ``deadline``.
    Output is taken as the asyncio stream takes it: what one network read
    brought, up to about 8 KiB, is fed in one piece, and then the task lets
    the event loop run other tasks. A batch can exceed that by less than the
    part of one packet that one network read brought (up to 64 KiB), which is
    never split. The API level and, with a condition on the app, the package
    list are read first, as in the blocking dump. ``max_entries``, ``newest``
    and ``since`` work as in the blocking dump, and so do the entries an error
    carries. Cancelling the task closes the connection (also that of a list
    command) and lets ``CancelledError`` pass.

    Raises:
        DumpTimeoutError: As :func:`logprobe._dump.run_dump`.
        LogprobeError: As :func:`logprobe._dump.run_dump`.
    """
    deadline = _dump.Deadline(None) if deadline is None else deadline
    seconds = deadline.seconds or 0.0
    argv = _dump.dump_argv(tail, since, buffers)
    keep, start = await _set_up(address, serial, condition, deadline)
    collector = collector or _dump.Collector(
        serial, condition, max_entries=max_entries, newest=newest, since=since
    )
    collector.use_filter(keep)
    collector.use_isolated_start(start)
    try:
        stream = await _open_within(address, serial, argv, deadline)
        async with stream:
            stream.set_timeout(_dump.IDLE_TIMEOUT)
            if deadline.at is not None:
                # No new network read starts past the deadline, also while
                # data keeps arriving; what is decoded still comes first.
                stream.set_cancelled(deadline.passed)
            while True:
                left = deadline.left()
                # The limit covers the whole batch, every network read in it;
                # decoded output and a known end come first, even past it.
                batch = await _astream.gather(stream, left)
                for data in batch.err:
                    collector.take("stderr", data)
                if batch.out:
                    collector.take("stdout", b"".join(batch.out))
                if collector.full:
                    return collector.cut()  # the connection is closed on leaving
                if batch.broken is not None:
                    raise batch.broken
                if batch.ended:
                    break
                if not batch:
                    entries = collector.collected()
                    # The idle limit cannot run out first when less time was
                    # left than it allows.
                    if left is not None and (
                        left < _dump.IDLE_TIMEOUT or deadline.passed()
                    ):
                        raise _dump.overall_timeout(seconds, entries)
                    raise _dump.idle_timeout(entries)
                await asyncio.sleep(0)
            status = stream.exit_status
        return collector.finish(status)
    except LogprobeError as error:
        error.entries = collector.collected()
        raise
    finally:
        collector.tell_later_gaps()  # also when the dump failed or was cancelled
