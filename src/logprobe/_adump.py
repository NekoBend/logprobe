"""Read what a device's logcat holds right now, on asyncio.

The counterpart of :mod:`logprobe._dump` for code that runs on an event loop.
It feeds the same :class:`~logprobe._dump.Collector`, so both keep the same
entries and map the exit status to the same error. No thread, executor or
process is started.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from logprobe import _aadb, _adb, _astream, _dump, _marks
from logprobe._adb.limits import DEFAULT_TIMEOUT
from logprobe._attribution import ListJob
from logprobe._errors import DumpTimeoutError, LogprobeError

if TYPE_CHECKING:
    from logprobe._adb import ShellResult
    from logprobe._conditions import Condition
    from logprobe._entry import LogEntry


async def _open(
    address: _adb.ServerAddress, serial: str, argv: list[str]
) -> _aadb.AsyncShellStream:
    """Open the shell connection that runs ``argv`` on the device."""
    return await _aadb.aopen_shell(address, serial, argv)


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
    argv: list[str],
    condition: Condition | None,
    deadline: _dump.Deadline,
) -> tuple[_dump.Keep | None, _aadb.AsyncShellStream]:
    """Check the device, read the package list if needed, and open logcat.

    Raises:
        DumpTimeoutError: The dump's ``timeout`` ran out meanwhile.
        LogprobeError: As :func:`logprobe._dump.run_dump`.
    """
    keep: _dump.Keep | None = None
    try:
        async with asyncio.timeout(deadline.left()):  # None: no overall limit
            await _aadb.arequire_shell_v2(
                address, serial, deadline.cap(DEFAULT_TIMEOUT)
            )
        if condition is not None and _dump.needs_list(condition):
            job = await _take_list(address, serial, deadline)
            keep = _dump.package_filter(serial, condition, job)
        async with asyncio.timeout(deadline.left()):
            stream = await _open(address, serial, argv)
    except (LogprobeError, TimeoutError) as error:
        # Whatever failed as the time ran out is the dump's timeout.
        if deadline.passed() and not isinstance(error, DumpTimeoutError):
            raise _dump.overall_timeout(deadline.seconds or 0.0) from error
        raise
    return keep, stream


async def arun_dump(
    address: _adb.ServerAddress,
    serial: str,
    condition: Condition | None,
    tail: int | None,
    *,
    timeout: float | None = None,
    max_entries: int | None = None,
    newest: bool = False,
) -> list[LogEntry]:
    """Run ``logcat -d`` on the device and return the entries ``condition`` keeps.

    Each network read waits at most ``_dump.IDLE_TIMEOUT`` seconds for bytes,
    as in the blocking dump, and the whole dump at most ``timeout``. Output is
    taken as the asyncio stream takes it: what one network read brought, up
    to about 8 KiB, is fed in one piece, and then the task lets the event
    loop run other tasks. A batch can exceed that by less than the part of one
    packet that one network read brought (up to 64 KiB), which is never
    split. A condition on the app reads the package list first, as in the
    blocking dump. ``max_entries`` and ``newest`` work as in the blocking
    dump, and so do the entries an error carries. Cancelling the task closes
    the connection (also that of a list command) and lets ``CancelledError``
    pass.

    Raises:
        DumpTimeoutError: As :func:`logprobe._dump.run_dump`.
        LogprobeError: As :func:`logprobe._dump.run_dump`.
    """
    deadline = _dump.Deadline(timeout)
    argv = _adb.logcat_argv(dump=True, tail=tail, t=None)
    keep, stream = await _set_up(address, serial, argv, condition, deadline)
    collector = _dump.Collector(
        serial, condition, keep, max_entries=max_entries, newest=newest
    )
    try:
        async with stream:
            stream.set_timeout(_dump.IDLE_TIMEOUT)
            while True:
                if deadline.passed():
                    raise _dump.overall_timeout(timeout or 0.0, collector.collected())
                # The limit covers the whole batch, every network read in it.
                batch = await _astream.gather(stream, deadline.left())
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
                    if deadline.passed():
                        raise _dump.overall_timeout(timeout or 0.0, entries)
                    raise _dump.idle_timeout(entries)
                await asyncio.sleep(0)
            status = stream.exit_status
        return collector.finish(status)
    except LogprobeError as error:
        error.entries = collector.collected()
        raise
    finally:
        collector.tell_later_gaps()  # also when the dump failed or was cancelled
