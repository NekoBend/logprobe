"""A save format that survives interruption: ``logprobe.capture/1``.

A capture is a JSON Lines file (UTF-8, LF): a header line, then one line per
record (entries, gaps and device failures, in the order written), then an end
line. Every record reaches the operating system before `CaptureWriter.write`
returns, so a process that is killed leaves every record but possibly a torn
last line, which `read_capture` reports.
"""

from __future__ import annotations

import json
import math
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic
from types import TracebackType
from typing import Any, Self, TextIO

from ._entry import LogEntry, escape_unsafe
from ._errors import LogprobeError
from ._records import DeviceFailed, Gap

#: The schema of the header line, which names the format.
CAPTURE_SCHEMA = "logprobe.capture/1"
#: The schema of the end line.
END_SCHEMA = "logprobe.capture_end/1"

_ENCODER = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"))


def _encode(data: object) -> str:
    """One JSON line, as `LogEntry.to_json` writes it (unsafe characters escaped)."""
    return escape_unsafe(_ENCODER.encode(data))


def _check_seconds(name: str, value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        msg = f"{name} must be a number of seconds, not {type(value).__name__}"
        raise TypeError(msg)
    try:
        seconds = float(value)
    except OverflowError:  # an int beyond the range of a float
        seconds = math.inf
    if not math.isfinite(seconds) or seconds <= 0:
        msg = f"{name} must be a finite number of seconds above 0, got {value}"
        raise ValueError(msg)
    return seconds


def _error_dict(error: BaseException, *, describe: bool) -> dict[str, Any]:
    """An error as a record field: its code, and its message only with ``describe``."""
    if isinstance(error, LogprobeError):
        data: dict[str, Any] = {"code": error.code}
        message = error.message
    else:
        data = {"code": type(error).__name__}
        message = str(error)
    if describe:
        data["message"] = message
    return data


def _without_details(data: Any, *, describe: bool) -> Any:  # noqa: ANN401
    """``data`` with every ``error`` reduced to its code, unless ``describe``."""
    if describe:
        return data
    if isinstance(data, list):
        return [_without_details(each, describe=describe) for each in data]
    if isinstance(data, dict):
        out: dict[str, Any] = {}
        for key, value in data.items():
            if key == "error" and isinstance(value, dict) and "code" in value:
                out[key] = {"code": value["code"]}
            else:
                out[key] = _without_details(value, describe=describe)
        return out
    return data


class CaptureWriter:
    """Write entries, gaps and device failures to a capture file as they come.

    Use it as a context manager. Each `write` sends its line to the operating
    system before it returns, so what was written survives a crash or a kill
    of the process, except possibly a torn last line. The file is synced to
    the disk (``os.fsync``) when it is closed, and every ``fsync_every``
    seconds if given; without that, a power loss can lose what the operating
    system had not written yet.

    Leaving the ``with`` block ends the file with an end line: ``finished``
    (after `finish`, or a block that ended normally), ``error`` (an exception
    left the block; its code is recorded) or ``interrupted`` (Ctrl-C). The
    file is kept in every case.

    Args:
        path: The file to create.
        source: What the records come from, for the header: such as
            ``"stream"``, ``"astream"``, ``"dump"``, ``"snapshot"``, ``"file"``
            or ``"custom"`` (the default).
        serials: The devices, for the header.
        condition: The condition the records were filtered with. Written to
            the header only with ``describe``.
        options: Other settings worth keeping (a dict of JSON values). Written
            to the header only with ``describe``.
        describe: Also write the condition, the options and the messages of
            errors. Off by default: they may hold app names, filter text or a
            device's own output, and a capture file is easily shared. Without
            it every error is written as its code only.
        overwrite: Replace a file that exists. Off by default: an existing
            file raises ``FileExistsError``. Appending is not supported.
        fsync_every: Also sync the file to the disk this many seconds after
            the last sync, when a record is written. None (the default): only
            when the file is closed.

    Raises:
        FileExistsError: ``path`` exists and ``overwrite`` is False.
        TypeError: An argument has the wrong type, or ``options`` holds a value
            JSON cannot write.
        ValueError: ``fsync_every`` is not a finite number above 0.
    """

    def __init__(
        self,
        path: str | os.PathLike[str],
        *,
        source: str = "custom",
        serials: tuple[str, ...] | list[str] = (),
        condition: object = None,
        options: dict[str, Any] | None = None,
        describe: bool = False,
        overwrite: bool = False,
        fsync_every: float | None = None,
    ) -> None:
        if not isinstance(source, str):
            msg = f"source must be a str, not {type(source).__name__}"
            raise TypeError(msg)
        if not all(isinstance(serial, str) for serial in serials):
            msg = "serials must be strings"
            raise TypeError(msg)
        self._fsync_every = _check_seconds("fsync_every", fsync_every)
        self._describe = bool(describe)
        header: dict[str, Any] = {
            "schema": CAPTURE_SCHEMA,
            "created_at": datetime.now(UTC).isoformat(),
            "logprobe": _version(),
            "source": source,
            "serials": list(serials),
            # The host's UTC offset now, to read naive device-local times.
            "utc_offset": _utc_offset_seconds(),
        }
        if self._describe:
            if condition is not None:
                header["condition"] = repr(condition)
            if options is not None:
                header["options"] = dict(options)
        line = _encode(header)  # before the file is made: a bad option leaves none
        self._path = Path(path)
        self._file: TextIO | None = self._path.open(
            "w" if overwrite else "x",
            encoding="utf-8",
            errors="backslashreplace",
            newline="",
        )
        self._count = 0
        self._ended = False
        self._synced = monotonic()
        try:
            self._put(line)
        except BaseException:
            self._close()
            raise

    @property
    def path(self) -> Path:
        """The capture file."""
        return self._path

    @property
    def count(self) -> int:
        """Records written so far (the header and the end line not counted)."""
        return self._count

    def write(self, item: LogEntry | Gap | DeviceFailed) -> None:
        """Write one record: an entry (with its ``raw`` line), a gap or a failure.

        Raises:
            TypeError: ``item`` is something else.
            ValueError: The capture has ended or is closed.
        """
        if isinstance(item, LogEntry):
            data = item.to_dict()
            data["raw"] = item.raw
        elif isinstance(item, Gap):
            data = item.to_dict()
        elif isinstance(item, DeviceFailed):
            data = item.to_dict()
            data["error"] = _error_dict(item.error, describe=self._describe)
        else:
            kind = type(item).__name__
            msg = f"a capture takes LogEntry, Gap or DeviceFailed, not {kind}"
            raise TypeError(msg)
        self._check_open()
        self._put(_encode(data))
        self._count += 1

    def finish(self, result: Any = None) -> None:  # noqa: ANN401  (anything with to_dict)
        """Write the end line as ``finished``, with ``result`` if given.

        ``result`` is what the source reported: a `StreamSummary`, a
        ``DumpResult``, or anything else with a ``to_dict()``; it is written
        as that dict, with every error reduced to its code unless
        ``describe``. The writer stays open until it is closed; nothing more
        can be written.

        Raises:
            TypeError: ``result`` has no ``to_dict()``.
            ValueError: The capture has ended or is closed.
        """
        summary = None
        if result is not None:
            to_dict = getattr(result, "to_dict", None)
            if not callable(to_dict):
                msg = f"result needs a to_dict(), not {type(result).__name__}"
                raise TypeError(msg)
            summary = _without_details(to_dict(), describe=self._describe)
        self._check_open()
        self._end("finished", summary=summary)

    def close(self) -> None:
        """Sync and close the file; a capture not ended yet ends as ``finished``."""
        if self._file is None:
            return
        try:
            if not self._ended:
                self._end("finished")
        finally:
            self._close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._file is None:
            return
        try:
            if not self._ended:
                if exc is None:
                    self._end("finished")
                elif isinstance(exc, KeyboardInterrupt):
                    self._end("interrupted")
                else:
                    self._end("error", error=_error_dict(exc, describe=self._describe))
        finally:
            self._close()

    # -- internals ------------------------------------------------------------------

    def _check_open(self) -> None:
        if self._file is None or self._ended:
            msg = "the capture has ended"
            raise ValueError(msg)

    def _put(self, line: str) -> None:
        file = self._file
        assert file is not None  # noqa: S101
        file.write(line + "\n")
        file.flush()  # to the operating system before write() returns
        every = self._fsync_every
        if every is not None and monotonic() - self._synced >= every:
            os.fsync(file.fileno())
            self._synced = monotonic()

    def _end(
        self,
        end: str,
        *,
        summary: Any = None,  # noqa: ANN401
        error: dict[str, Any] | None = None,
    ) -> None:
        data: dict[str, Any] = {
            "schema": END_SCHEMA,
            "end": end,
            "count": self._count,
            "ended_at": datetime.now(UTC).isoformat(),
        }
        if summary is not None:
            data["summary"] = summary
        if error is not None:
            data["error"] = error
        self._ended = True
        self._put(_encode(data))

    def _close(self) -> None:
        file, self._file = self._file, None
        if file is None:
            return
        try:
            file.flush()
            os.fsync(file.fileno())
        finally:
            file.close()


@dataclass(frozen=True, slots=True)
class Capture:
    """What `read_capture` read from a capture file.

    Attributes:
        header: The header line as a dict (``schema``, ``created_at``,
            ``logprobe``, ``source``, ``serials``, ``utc_offset``, and with
            ``describe`` ``condition`` and ``options``).
        entries: The entries, in the order written.
        gaps: The gaps, in the order written.
        failures: The device failures, as their dicts (``serial``,
            ``detected_at``, ``error``), in the order written.
        end: How the writer ended: ``"finished"``, ``"error"`` or
            ``"interrupted"``; None when the file has no end line (the process
            stopped before it could write one).
        summary: The ``result`` given to `CaptureWriter.finish`, as written
            (a dict or a list of dicts); None without one.
        error: The error the writer ended with (its ``code``, and with
            ``describe`` its ``message``); None without one.
        torn: True when the last line was cut off (the process stopped while
            writing it); that line is left out.
        skipped: Lines of a kind this version does not know, left out.
    """

    header: dict[str, Any]
    entries: tuple[LogEntry, ...]
    gaps: tuple[Gap, ...]
    failures: tuple[dict[str, Any], ...]
    end: str | None
    summary: Any
    error: dict[str, Any] | None
    torn: bool
    skipped: int

    @property
    def complete(self) -> bool:
        """True when the writer finished normally and nothing is missing.

        That is: an end line ``finished``, no torn line and no line skipped.
        It says nothing about what the source itself missed: look at
        ``summary`` for that.
        """
        return self.end == "finished" and not self.torn and self.skipped == 0


def read_capture(path: str | os.PathLike[str]) -> Capture:
    """Read a capture file written by `CaptureWriter`.

    Every `LogEntry` field reads back as it was written: a naive time stays
    naive, an aware one keeps its offset, and characters such as lone
    surrogates come back as they were.

    Raises:
        ValueError: The first line is not a ``logprobe.capture/1`` header, or
            a line other than the last is not valid JSON or not a valid
            record (the message names its line number).
        OSError: The file cannot be read.
    """
    with Path(path).open(encoding="utf-8", newline="") as file:
        lines = file.read().split("\n")
    complete_last = lines[-1] == ""
    if complete_last:
        lines.pop()
    if not lines:
        msg = "line 1 is not a logprobe.capture/1 header: the file is empty"
        raise ValueError(msg)
    torn = False
    if not complete_last:
        # The last line has no line feed: the writer stopped while writing it.
        lines.pop()
        torn = True
    if not lines:
        msg = "line 1 is not a logprobe.capture/1 header: it is cut off"
        raise ValueError(msg)
    header = _parse(lines[0], 1)
    if header.get("schema") != CAPTURE_SCHEMA:
        msg = f"line 1 is not a {CAPTURE_SCHEMA} header"
        raise ValueError(msg)
    reader = _Reader()
    for number, line in enumerate(lines[1:], start=2):
        reader.take(_parse(line, number), number)
    return Capture(
        header=header,
        entries=tuple(reader.entries),
        gaps=tuple(reader.gaps),
        failures=tuple(reader.failures),
        end=reader.end,
        summary=reader.summary,
        error=reader.error,
        torn=torn,
        skipped=reader.skipped,
    )


class _Reader:
    """The records of a capture, taken line by line."""

    def __init__(self) -> None:
        self.entries: list[LogEntry] = []
        self.gaps: list[Gap] = []
        self.failures: list[dict[str, Any]] = []
        self.end: str | None = None
        self.summary: Any = None
        self.error: dict[str, Any] | None = None
        self.skipped = 0

    def take(self, data: dict[str, Any], number: int) -> None:
        schema = data.get("schema")
        try:
            if schema == "logprobe.entry/1":
                self.entries.append(_entry(data))
            elif schema == "logprobe.gap/1":
                self.gaps.append(_gap(data))
            elif schema == "logprobe.device_failed/1":
                self.failures.append(data)
            elif schema == END_SCHEMA:
                self.end = str(data["end"])
                self.summary = data.get("summary")
                self.error = data.get("error")
            else:
                self.skipped += 1
        except (KeyError, TypeError, ValueError) as error:
            msg = f"line {number} is not a valid {schema} record: {error}"
            raise ValueError(msg) from error


def _parse(line: str, number: int) -> dict[str, Any]:
    try:
        data = json.loads(line)
    except json.JSONDecodeError as error:
        msg = f"line {number} is not valid JSON: {error}"
        raise ValueError(msg) from error
    if not isinstance(data, dict):
        msg = f"line {number} is not a JSON object"
        raise ValueError(msg)
    return data


def _optional_int(data: dict[str, Any], key: str) -> int | None:
    value = data.get(key)
    return None if value is None else int(value)


def _optional_str(data: dict[str, Any], key: str) -> str | None:
    value = data.get(key)
    return None if value is None else str(value)


def _entry(data: dict[str, Any]) -> LogEntry:
    return LogEntry(
        logged_at=datetime.fromisoformat(data["logged_at"]),
        pid=int(data["pid"]),
        tid=int(data["tid"]),
        level=data["level"],
        tag=str(data["tag"]),
        message=str(data["message"]),
        raw=str(data["raw"]),
        uid=_optional_int(data, "uid"),
        uid_raw=_optional_str(data, "uid_raw"),
        serial=_optional_str(data, "serial"),
        package=_optional_str(data, "package"),
        parsed=bool(data["parsed"]),
        truncated=bool(data["truncated"]),
    )


def _gap(data: dict[str, Any]) -> Gap:
    start_at = data.get("start_at")
    return Gap(
        serial=str(data["serial"]),
        reason=data["reason"],
        cause=data["cause"],
        detected_at=datetime.fromisoformat(data["detected_at"]),
        start_at=None if start_at is None else datetime.fromisoformat(start_at),
        lost=_optional_int(data, "lost"),
    )


def _version() -> str:
    # Imported here: the package's __init__ imports this module.
    import logprobe

    return logprobe.__version__


def _utc_offset_seconds() -> int:
    offset = datetime.now().astimezone().utcoffset()
    return 0 if offset is None else int(offset.total_seconds())


__all__ = ["CAPTURE_SCHEMA", "END_SCHEMA", "Capture", "CaptureWriter", "read_capture"]
