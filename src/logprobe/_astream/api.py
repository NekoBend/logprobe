"""`astream()`."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from typing import Literal

from .._conditions import Condition
from .._device import Device
from .._entry import LogLevel
from .._stream import (
    _check_arguments,
    _check_on_device_error,
    _devices,
)
from .logstream import AsyncLogStream


def astream(
    devices: Iterable[Device | str],
    where: Condition | None = None,
    *,
    level: LogLevel | None = None,
    tag: str | list[str] | tuple[str, ...] | None = None,
    message: str | None = None,
    package: str | list[str] | tuple[str, ...] | None = None,
    pid: int | list[int] | tuple[int, ...] | None = None,
    since: Literal["now"] | datetime | None = None,
    reconnect: float = 60.0,
    idle_timeout: float | None = None,
    detect_skips: bool = False,
    on_device_error: Literal["stop_all", "continue"] = "stop_all",
    buffers: list[str] | tuple[str, ...] | None = None,
    buffer_lines: int = 10_000,
    buffer_bytes: int = 4 * 1024 * 1024,
) -> AsyncLogStream:
    """Read the log of one or more devices live, on asyncio.

    The stream is returned without being started: use ``async with`` or
    ``await stream.start()``. This is `logprobe.stream` for code that runs on an
    event loop: every argument means the same, and so do the entries, the `Gap`
    records, the counters in ``summary`` and the errors, except that there is no
    ``on_entry``. See `logprobe.stream` for them.

    This function is not a coroutine, and it does not wait for the device: but
    a serial given as a string becomes ``Device(serial)`` here, and that
    constructor is blocking (it talks to the adb server and may start it). In an
    async program, create the `Device` objects beforehand, before the event
    loop runs, and pass them instead of serial strings.

    Raises:
        TypeError: An argument has the wrong type (a bool is not a number).
        ValueError: A value is out of range (``reconnect`` is NaN or negative,
            ``idle_timeout`` is NaN, 0 or negative, ``since`` is a string
            other than ``"now"`` or a naive datetime), ``devices`` is empty or
            repeats a serial, or a shortcut value is invalid.
        LogprobeError: A serial string names no usable device (see `Device`).
    """
    condition, budget, idle, chosen = _check_arguments(
        where,
        level=level,
        tag=tag,
        message=message,
        package=package,
        pid=pid,
        since=since,
        reconnect=reconnect,
        buffer_lines=buffer_lines,
        buffer_bytes=buffer_bytes,
        detect_skips=detect_skips,
        idle_timeout=idle_timeout,
        buffers=buffers,
    )
    go_on = _check_on_device_error(on_device_error)
    return AsyncLogStream(
        _devices(devices),
        condition,
        budget,
        buffer_lines,
        buffer_bytes,
        since,
        detect_skips=detect_skips,
        idle_timeout=idle,
        continue_on_error=go_on,
        buffers=chosen,
    )
