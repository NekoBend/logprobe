"""The fast way to make the entry of a threadtime line.

`LogEntry` is frozen, so its constructor sets each field through
``object.__setattr__``, which takes about a third of the time of a whole line.
`_switched_entry` fills an object that is not frozen and has the same slots, and then
makes it a `LogEntry` by assigning ``__class__``. Python allows that between
classes with the same slots. Nothing is copied, and the result cannot be told from
an entry of the constructor.

To go back to the constructor everywhere, set `device_entry` to `LogEntry` at the end of
this module: it takes the same positional arguments, and no other module of the
library knows of the draft.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING, cast

from .._entry import LogEntry

if TYPE_CHECKING:
    from datetime import datetime

    from .._entry import LogLevel

__all__ = ["device_entry"]


class _Draft:
    """The slots of `LogEntry`, without its lock."""

    __slots__ = LogEntry.__slots__

    def __init__(
        self,
        logged_at: datetime,
        pid: int,
        tid: int,
        level: LogLevel,
        tag: str,
        message: str,
        raw: str,
        uid: int | None,
        uid_raw: str | None,
        serial: str | None,
    ) -> None:
        self.logged_at = logged_at
        self.pid = pid
        self.tid = tid
        self.level = level
        self.tag = tag
        self.message = message
        self.raw = raw
        self.uid = uid
        self.uid_raw = uid_raw
        self.serial = serial
        # The defaults of LogEntry, written out: every slot needs a value.
        self.package = None
        self.parsed = True
        self.truncated = False
        self.time_source = "device"
        self.owners = None
        self.ownership = None


def _switched_entry(
    logged_at: datetime,
    pid: int,
    tid: int,
    level: LogLevel,
    tag: str,
    message: str,
    raw: str,
    uid: int | None,
    uid_raw: str | None,
    serial: str | None,
) -> LogEntry:
    """``LogEntry(...)`` with the same ten arguments, in less than half the time."""
    draft = _Draft(logged_at, pid, tid, level, tag, message, raw, uid, uid_raw, serial)
    try:
        draft.__class__ = LogEntry
    except Exception:  # noqa: BLE001
        # An audit hook can refuse the change, with any exception it likes, and so
        # could a later Python. The line is a good one all the same.
        return LogEntry(
            logged_at, pid, tid, level, tag, message, raw, uid, uid_raw, serial
        )
    return cast("LogEntry", draft)


# A build without the interpreter lock may have to stop all other threads to change
# the class of an object, which could cost them more than this thread gains.
_FREE_THREADED = "free-threading" in sys.version

device_entry = LogEntry if _FREE_THREADED else _switched_entry
