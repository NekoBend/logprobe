"""The argument list of the ``logcat`` command."""

from __future__ import annotations

import re

_LOGCAT_FORMAT_WORDS = ("threadtime", "year", "usec", "zone", "uid")
#: The log buffers that ``buffers=`` accepts. "all" is left out: it failed on
#: API 24, and it would include buffers a caller did not name.
BUFFERS = ("main", "system", "crash", "radio", "events", "kernel")


def check_buffers(value: object) -> tuple[str, ...] | None:
    """Return ``buffers=`` as a tuple of names without repeats, or None.

    Raises:
        TypeError: If it is a single string, not a list or tuple, or holds
            something that is not a string.
        ValueError: If it is empty or names a buffer not in `BUFFERS`.
    """
    if value is None:
        return None
    if isinstance(value, str) or not isinstance(value, (list, tuple)):
        msg = (
            "buffers must be a list or tuple of buffer names such as "
            f"('main', 'crash'), or None, not {type(value).__name__}"
        )
        raise TypeError(msg)
    names: list[str] = []
    for name in value:
        if not isinstance(name, str):
            msg = f"buffers must hold strings, not {type(name).__name__}"
            raise TypeError(msg)
        if name not in BUFFERS:
            known = ", ".join(repr(each) for each in BUFFERS)
            msg = f"unknown log buffer {name!r}; use {known}"
            raise ValueError(msg)
        if name not in names:
            names.append(name)
    if not names:
        msg = "buffers must name at least one buffer, or be None"
        raise ValueError(msg)
    return tuple(names)


def without_main(buffers: tuple[str, ...] | None) -> bool:
    """Whether ``buffers`` leaves out ``main``, where logprobe writes its markers."""
    return buffers is not None and "main" not in buffers


_EPOCH = re.compile(r"[0-9]+\.[0-9]+")


def logcat_argv(
    *,
    dump: bool,
    tail: int | None,
    t: str | None,
    buffers: tuple[str, ...] | None = None,
) -> list[str]:
    """Build the device-side ``logcat`` command for reading entries.

    The output format is ``threadtime`` plus the ``year``, ``usec``, ``zone``
    and ``uid`` modifiers, each as its own ``-v`` option. ``dump`` adds ``-d``
    (print what the buffer holds and exit), ``tail`` adds ``-t N`` (the last N
    log records of the buffers read, before any filter; a record with
    several lines counts once; logcat itself treats this as a dump), ``t``
    adds ``-T t`` (start at that time) and ``buffers`` adds ``-b name`` for
    each buffer (checked by `check_buffers`; None reads the device's default
    buffers).

    Args:
        dump: Whether to add ``-d``.
        tail: A positive count of log records, or None.
        t: A time as epoch seconds with a fractional part, such as
            ``"1700000000.123"``, or None. A number without a dot is a record
            count to logcat, so it is rejected.

    Raises:
        TypeError: If an argument has the wrong type.
        ValueError: If ``tail`` is below 1 or ``t`` is not an epoch with a dot.
    """
    if not isinstance(dump, bool):
        msg = f"dump must be a bool, not {type(dump).__name__}"
        raise TypeError(msg)
    if tail is not None:
        if not isinstance(tail, int) or isinstance(tail, bool):
            msg = f"tail must be an int or None, not {type(tail).__name__}"
            raise TypeError(msg)
        if tail < 1:
            msg = f"tail must be at least 1, got {tail}"
            raise ValueError(msg)
    if t is not None:
        if not isinstance(t, str):
            msg = f"t must be a string or None, not {type(t).__name__}"
            raise TypeError(msg)
        if _EPOCH.fullmatch(t) is None:
            msg = (
                "t must be epoch seconds with a decimal point such as "
                f"'1700000000.000' (logcat reads a number without a dot as a line "
                f"count), got {t!r}"
            )
            raise ValueError(msg)
    argv = ["logcat"]
    for word in _LOGCAT_FORMAT_WORDS:
        argv += ["-v", word]
    for name in () if buffers is None else buffers:
        argv += ["-b", name]
    if dump:
        argv.append("-d")
    if tail is not None:
        argv += ["-t", str(tail)]
    if t is not None:
        argv += ["-T", t]
    return argv
