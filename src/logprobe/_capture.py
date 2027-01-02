"""A save format that survives interruption: ``logprobe.capture/1``.

A capture is a JSON Lines file (UTF-8, LF): a header line, then one line per
record (entries, gaps and device failures, in the order written), then an end
line. Every record reaches the operating system before `CaptureWriter.write`
returns, so a process that is killed leaves every record but possibly a torn
last line, which `read_capture` and `CaptureReader` report.
"""

from __future__ import annotations

import contextlib
import json
import math
import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import monotonic
from types import TracebackType
from typing import Any, BinaryIO, Self, cast, get_args

from ._entry import LogEntry, LogLevel, Ownership, TimeSource, escape_unsafe
from ._errors import LogprobeError
from ._paths import check_names_file
from ._records import DeviceFailed, Gap, GapCause, GapReason

#: The schema of the header line, which names the format.
CAPTURE_SCHEMA = "logprobe.capture/1"
#: The schema of the end line.
END_SCHEMA = "logprobe.capture_end/1"

_ENDS = ("finished", "error", "interrupted")
_LEVELS = frozenset(get_args(LogLevel))
_TIME_SOURCES = frozenset(get_args(TimeSource))
_OWNERSHIPS = frozenset(get_args(Ownership))
_REASONS = frozenset(get_args(GapReason))
_CAUSES = frozenset(get_args(GapCause))

_ENCODER = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def _encode(data: object) -> bytes:
    """One JSON line as bytes, as `LogEntry.to_json` writes it.

    Unsafe characters are escaped, and a lone surrogate becomes its ``\\uXXXX``
    escape, which JSON reads back as the same character.
    """
    text = escape_unsafe(_ENCODER.encode(data)) + "\n"
    return text.encode("utf-8", "backslashreplace")


def _check_bool(name: str, value: object) -> bool:
    if type(value) is not bool:
        msg = f"{name} must be a bool, not {type(value).__name__}"
        raise TypeError(msg)
    return value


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


def _plain(value: object) -> object:
    """``value`` as JSON values; what JSON cannot hold becomes its ``repr``."""
    return json.loads(json.dumps(value, default=repr, allow_nan=False))


def _error_dict(error: BaseException, *, describe: bool) -> dict[str, Any]:
    """An error as a record field: its code, and its message and details only
    with ``describe``."""
    if isinstance(error, LogprobeError):
        data: dict[str, Any] = {"code": error.code}
    else:
        data = {"code": type(error).__name__}
    if describe:
        try:
            data["message"] = (
                error.message if isinstance(error, LogprobeError) else str(error)
            )
        except Exception:  # noqa: BLE001  (an exception whose str() fails)
            data["message"] = f"<{type(error).__name__}>"
        if isinstance(error, LogprobeError) and error.details:
            try:
                data["details"] = _plain(error.details)
            except Exception:  # noqa: BLE001  (details JSON cannot hold, NaN say)
                try:
                    data["details"] = repr(error.details)
                except Exception:  # noqa: BLE001  (a repr that fails: no details)
                    data.pop("details", None)
    return data


def _without_details(data: Any) -> Any:  # noqa: ANN401  (any JSON value)
    """``data`` with every ``error`` reduced to its code, at any depth.

    An ``error`` that has no string ``code`` is left out entirely.
    """
    if isinstance(data, list | tuple):
        return [_without_details(each) for each in data]
    if isinstance(data, dict):
        out: dict[Any, Any] = {}
        for key, value in data.items():
            if key == "error":
                code = value.get("code") if isinstance(value, dict) else None
                if isinstance(code, str):
                    out[key] = {"code": code}
            else:
                out[key] = _without_details(value)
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
    left the block, or a write failed; its code is recorded) or
    ``interrupted`` (Ctrl-C). The file is kept in every case. After a failed
    write the file is cut back to the last complete line before the end line
    is added, if the file can still be written.

    Args:
        path: The file to create.
        source: What the records come from, for the header: such as
            ``"stream"``, ``"astream"``, ``"dump"``, ``"snapshot"``, ``"file"``
            or ``"custom"`` (the default).
        serials: The devices, for the header.
        condition: The condition the records were filtered with. Written to
            the header (as its ``repr``) only with ``describe``.
        options: Other settings worth keeping (a dict of JSON values). Written
            to the header only with ``describe``.
        describe: Also write the condition, the options, and the messages and
            details of errors. Off by default: they may hold app names, filter
            text or a device's own output, and a capture file is easily
            shared. Without it every error is written as its code only.
        overwrite: Replace a file that exists. Off by default: an existing
            file raises ``FileExistsError`` and is left as it is. Appending is
            not supported.
        fsync_every: Also sync the file to the disk this many seconds after
            the last sync, when a record is written. None (the default): only
            when the file is closed.

    Raises:
        FileExistsError: ``path`` exists and ``overwrite`` is False.
        IsADirectoryError: ``path`` ends in a slash or in a part ``.`` or
            ``..``: it names a directory.
        TypeError: An argument has the wrong type (``describe`` and
            ``overwrite`` must be bools), or ``options`` holds a value JSON
            cannot write.
        ValueError: ``fsync_every`` is not a finite number above 0, or
            ``options`` holds NaN or an infinity.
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
        serial_list = list(serials)
        if not all(isinstance(serial, str) for serial in serial_list):
            msg = "serials must be strings"
            raise TypeError(msg)
        self._describe = _check_bool("describe", describe)
        replace = _check_bool("overwrite", overwrite)
        self._fsync_every = _check_seconds("fsync_every", fsync_every)
        header: dict[str, Any] = {
            "schema": CAPTURE_SCHEMA,
            "created_at": datetime.now(UTC).isoformat(),
            "logprobe": _version(),
            "source": source,
            "serials": serial_list,
            # The host's offset from UTC when the file was made (host metadata).
            "utc_offset": _utc_offset_seconds(),
        }
        if self._describe:
            if condition is not None:
                header["condition"] = repr(condition)
            if options is not None:
                header["options"] = dict(options)
        line = _encode(header)  # before the file is made: a bad option leaves none
        given = check_names_file(path)
        self._path = Path(given)
        self._count = 0
        self._good = 0  # the file's length after the last complete line
        self._ended = False
        self._failure: BaseException | None = None
        self._synced = monotonic()
        # Unbuffered: a failed write leaves nothing pending in Python, so the
        # file can be cut back at once.
        # The path as given: `Path` drops parts of it that can make it invalid.
        self._file: BinaryIO | None = open(  # noqa: PTH123, SIM115
            given, "wb" if replace else "xb", buffering=0
        )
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
            ValueError: The capture has ended, is closed, or a write failed.
            OSError: The file could not be written; the capture then ends as
                ``error``.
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
        line = _encode(data)
        self._check_open()
        self._put(line, record=True)

    def finish(self, result: Any = None) -> None:  # noqa: ANN401  (anything with to_dict)
        """Write the end line as ``finished``, with ``result`` if given.

        ``result`` is what the source reported: a `StreamSummary`, or anything
        else with a ``to_dict()``; it is written as that dict, with every error
        reduced to its code unless ``describe``. The writer stays open until it
        is closed; nothing more can be written.

        Raises:
            TypeError: ``result`` has no ``to_dict()``, or its dict holds a
                value JSON cannot write; nothing is written then.
            ValueError: The capture has ended, is closed, or a write failed.
        """
        summary = None
        if result is not None:
            to_dict = getattr(result, "to_dict", None)
            if not callable(to_dict):
                msg = f"result needs a to_dict(), not {type(result).__name__}"
                raise TypeError(msg)
            summary = to_dict()
            if not self._describe:
                summary = _without_details(summary)
        self._check_open()
        self._end("finished", summary=summary)

    def close(self) -> None:
        """End the capture if it has not ended, then sync and close the file.

        A capture not ended yet ends as ``finished``, or as ``error`` after a
        failed write.

        Raises:
            OSError: The final sync or close failed (the end line may be on the
                disk or not).
        """
        if self._file is None:
            return
        try:
            if not self._ended:
                self._end_for(None)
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
        if exc is None:
            self.close()  # a failure to end the file is raised
            return
        # The exception leaving the block is the one to see.
        with contextlib.suppress(Exception):
            try:
                if not self._ended:
                    self._end_for(exc)
            finally:
                self._close()

    # -- internals ------------------------------------------------------------------

    def _check_open(self) -> None:
        if self._file is None or self._ended:
            msg = "the capture has ended"
            raise ValueError(msg)
        if self._failure is not None:
            msg = "the capture cannot be written after a failed write"
            raise ValueError(msg)

    def _put(self, line: bytes, *, record: bool = False) -> None:
        """Write one whole line and flush it; record the new good length.

        A ``record`` line counts once it is complete. A failure marks the
        writer failed: the line may be cut off in the file.
        """
        file = self._file
        assert file is not None  # noqa: S101
        try:
            view = memoryview(line)
            while view:  # to the operating system before write() returns
                written = file.write(view)
                if not written:
                    msg = "the file took none of the line"
                    raise OSError(msg)
                view = view[written:]
        except BaseException as error:
            self._failure = error
            raise
        self._good += len(line)
        if not record:
            return  # the header and the end line are synced when the file closes
        self._count += 1
        every = self._fsync_every
        if every is not None and monotonic() - self._synced >= every:
            try:
                os.fsync(file.fileno())
            except BaseException as error:
                self._failure = error
                raise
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
        line = _encode(data)  # before anything changes: a bad summary raises here
        if self._failure is not None:
            self._cut_back()
        self._put(line)
        self._ended = True

    def _end_for(self, exc: BaseException | None) -> None:
        """End the capture as the block or the writer's own failure says."""
        failure = self._failure
        if isinstance(exc, KeyboardInterrupt):
            kind, cause = "interrupted", None
        elif exc is not None:
            kind, cause = "error", exc
        elif failure is not None:
            kind, cause = "error", failure
        else:
            kind, cause = "finished", None
        error = None if cause is None else _error_dict(cause, describe=self._describe)
        self._end(kind, error=error)

    def _cut_back(self) -> None:
        """After a failed write, drop a line that may be cut off."""
        file = self._file
        assert file is not None  # noqa: S101
        file.seek(self._good)
        file.truncate(self._good)
        self._failure = None  # the file ends with a complete line again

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
        written: The number of records the end line says were written; None
            without an end line.
        summary: The ``result`` given to `CaptureWriter.finish`, as written
            (a dict or a list of dicts); None without one.
        error: The error the writer ended with (its ``code``, and with
            ``describe`` its ``message`` and ``details``); None without one.
        torn: True when the last line was cut off (the process stopped while
            writing it); that line is left out.
        skipped: Lines of a ``logprobe.`` kind this version does not know,
            left out.
    """

    header: dict[str, Any]
    entries: tuple[LogEntry, ...]
    gaps: tuple[Gap, ...]
    failures: tuple[dict[str, Any], ...]
    end: str | None
    written: int | None
    summary: Any
    error: dict[str, Any] | None
    torn: bool
    skipped: int

    @property
    def complete(self) -> bool:
        """True when the writer finished normally and every record is here.

        That is: an end line ``finished`` whose count matches the records read,
        no torn line and no line skipped. It says nothing about what the
        source itself missed: look at ``summary`` for that.
        """
        return _complete(
            self.end,
            self.written,
            len(self.entries) + len(self.gaps) + len(self.failures),
            torn=self.torn,
            skipped=self.skipped,
        )


def _complete(
    end: str | None, written: int | None, records: int, *, torn: bool, skipped: int
) -> bool:
    return end == "finished" and written == records and not torn and skipped == 0


def read_capture(path: str | os.PathLike[str]) -> Capture:
    """Read a capture file written by `CaptureWriter`.

    Every `LogEntry` field reads back as it was written: a naive time stays
    naive, an aware one keeps its offset, and characters such as lone
    surrogates come back as they were (two lone surrogates in a row that
    form a pair come back as the one character they form).

    A last line without a line feed is accepted when it is a complete record,
    and otherwise reported as ``torn`` and left out.

    Raises:
        ValueError: The first line is not a ``logprobe.capture/1`` header, or
            a line other than the last is not UTF-8, not JSON, not a valid
            record, or comes after the end line (the message names its line
            number).
        OSError: The file cannot be read.
    """
    raw = Path(path).read_bytes()
    pieces = raw.split(b"\n")
    tail = pieces.pop()  # b"" when the file ends with a line feed
    torn = False
    if tail:
        if _is_torn(tail):
            torn = True
        else:
            pieces.append(tail)  # complete, only its line feed is missing
    if not pieces:
        raise _no_header(torn=torn)
    header = _parse(pieces[0], 1)
    _check_header(header)
    reader = _Reader()
    entries: list[LogEntry] = []
    gaps: list[Gap] = []
    failures: list[dict[str, Any]] = []
    for number, line in enumerate(pieces[1:], start=2):
        record = reader.take(_parse(line, number), number)
        if isinstance(record, LogEntry):
            entries.append(record)
        elif isinstance(record, Gap):
            gaps.append(record)
        elif record is not None:
            failures.append(record)
    return Capture(
        header=header,
        entries=tuple(entries),
        gaps=tuple(gaps),
        failures=tuple(failures),
        end=reader.end,
        written=reader.written,
        summary=reader.summary,
        error=reader.error,
        torn=torn,
        skipped=reader.skipped,
    )


class CaptureReader:
    """Read a capture file record by record, without loading it whole.

    The memory used does not grow with the number of records: the file is read
    line by line, and no record is kept. It depends on the longest line, such as
    an end line with a large summary. The lines are checked as
    `read_capture` checks them, and a record comes out before the lines after
    it are looked at: a faulty line raises only when it is reached.

    The constructor opens the file and reads the header. Iterate the reader for
    the entries, or `items` for the gaps and device failures too. There is one
    pass over the file: every iterator goes on from where the file stands.
    Once the file has been read to its end, iterating gives nothing more.

    Use it as a context manager, or call `close`. The file is also closed when
    its end is reached and when reading a line raises. Iterating on after such
    an error raises ``ValueError`` with the text of the error, and iterating a
    reader that was closed before the end raises ``ValueError`` ("the capture
    reader is closed"). So neither looks like the end of the file. When an
    interrupt arrives while such an error is handled, the text can be less exact
    and the file can stay open until `close`; reading on raises all the same.

    After an interrupt, such as Ctrl+C, read the file again with a new reader:
    one that arrives just as a record is handed out can lose that record.

    A reader is not for use from several threads or tasks at once.

    A file that is still being written is read up to its present end: then
    `exhausted` is True, `end` is None, and `torn` is True if the last line was
    only half there. What is written later is not read.

    Args:
        path: The capture file.

    Attributes:
        header: The header line as a dict, as `Capture.header`.

    Raises:
        ValueError: The first line is not a ``logprobe.capture/1`` header.
        OSError: The file cannot be opened or read.
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self._reader = _Reader()
        self._number = 1  # of the last line read
        self._records = 0
        self._torn = False
        self._last = False  # the last line was read, and it had no line feed
        self._exhausted = False
        # Why reading cannot go on. It is set while a record is being read, so that
        # an interrupt leaves it behind wherever it arrives.
        self._fault: str | None = None
        self._file: BinaryIO | None = Path(path).open("rb")  # noqa: SIM115
        try:
            line = self._file.readline()
            whole = line.endswith(b"\n")
            if not line or (not whole and _is_torn(line)):
                raise _no_header(torn=bool(line))
            header = _parse(line.removesuffix(b"\n"), 1)
            _check_header(header)
        except BaseException:
            self.close()
            raise
        self.header: dict[str, Any] = header
        if not whole:  # the header is the last line
            self._exhausted = True
            self.close()

    @property
    def exhausted(self) -> bool:
        """True once the end of the file was reached without an error.

        After the last record this can take one more read, as a loop does it.
        """
        return self._exhausted

    @property
    def end(self) -> str | None:
        """As `Capture.end`; None until the reader is `exhausted`."""
        return self._reader.end if self._exhausted else None

    @property
    def written(self) -> int | None:
        """As `Capture.written`; None until the reader is `exhausted`."""
        return self._reader.written if self._exhausted else None

    @property
    def summary(self) -> Any:  # noqa: ANN401  (any JSON value)
        """As `Capture.summary`; None until the reader is `exhausted`."""
        return self._reader.summary if self._exhausted else None

    @property
    def error(self) -> dict[str, Any] | None:
        """As `Capture.error`; None until the reader is `exhausted`."""
        return self._reader.error if self._exhausted else None

    @property
    def torn(self) -> bool:
        """As `Capture.torn`; False until the reader is `exhausted`."""
        return self._torn and self._exhausted

    @property
    def skipped(self) -> int:
        """As `Capture.skipped`, counting the lines read so far."""
        return self._reader.skipped

    @property
    def complete(self) -> bool:
        """As `Capture.complete`; False until the reader is `exhausted`."""
        return _complete(
            self.end,  # None until the end of the file
            self.written,
            self._records,
            torn=self.torn,
            skipped=self.skipped,
        )

    def __iter__(self) -> Iterator[LogEntry]:
        """Iterate the entries; gaps and device failures are passed over.

        Raises:
            ValueError: A line is not valid (as for `read_capture`, with its
                line number), or an earlier error or `close` ended the reading
                before the end.
            OSError: The file cannot be read.
        """
        return cast("Iterator[LogEntry]", _Records(self, entries=True))

    def items(self) -> Iterator[LogEntry | Gap | DeviceFailed]:
        """Like iterating, but also yields the `Gap` and `DeviceFailed` records
        in place.

        The error of a `DeviceFailed` is a `LogprobeError` made from what the
        file holds: its code, and its message and details. A file written
        without ``describe`` has neither: the message is then the code, and
        there are no details. Details that the file holds as text (the writer
        does that when JSON cannot hold them) are left out.

        Raises:
            ValueError: As for iterating.
            OSError: As for iterating.
        """
        return _Records(self, entries=False)

    def close(self) -> None:
        """Close the file. It may be called more than once."""
        file, self._file = self._file, None
        if file is not None:
            file.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    # -- internals ------------------------------------------------------------------

    def _open_file(self) -> BinaryIO:
        if self._fault is not None:
            msg = f"reading the capture stopped at an error: {self._fault}"
            raise ValueError(msg)
        if self._file is None:
            msg = "the capture reader is closed"
            raise ValueError(msg)
        return self._file

    def _next_record(self, file: BinaryIO) -> LogEntry | Gap | DeviceFailed | None:
        """The next record of the open file; None at its end, which closes it."""
        if not self._last:
            while (line := file.readline()).endswith(b"\n"):
                record = self._take(line[:-1])
                if record is not None:
                    return record
            # The end of the file; ``line`` is what follows the last line feed.
            if line:
                self._last = True
                if _is_torn(line):
                    self._torn = True
                else:
                    record = self._take(line)
                    if record is not None:
                        return record
        self.close()  # before the end is told: closing can fail too
        self._exhausted = True
        self._fault = None
        return None

    def _stop_at(self, error: BaseException) -> None:
        """End the reading: a record may be lost, and reading on would hide that."""
        if not self._exhausted:
            self._fault = str(error) or type(error).__name__
            self.close()

    def _take(self, line: bytes) -> LogEntry | Gap | DeviceFailed | None:
        self._number += 1
        record = self._reader.take(_parse(line, self._number), self._number)
        if record is not None:
            self._records += 1
        return _device_failed(record) if isinstance(record, dict) else record


class _Records:
    """Iterates the records of a `CaptureReader`.

    Not a generator: one that has raised once would then just stop, which looks
    like the end of the file. And not ``iter(read, None)``, which compares each
    record with None after it was read: an interrupt there would lose the record
    unnoticed. So a record is returned from inside the ``try``.
    """

    def __init__(self, reader: CaptureReader, *, entries: bool) -> None:
        self._reader = reader
        self._entries = entries  # only the entries

    def __iter__(self) -> Self:
        return self

    def __next__(self) -> LogEntry | Gap | DeviceFailed:
        reader = self._reader
        if reader._exhausted:  # noqa: SLF001
            raise StopIteration
        file = reader._open_file()  # noqa: SLF001
        reader._fault = "it was interrupted"  # noqa: SLF001
        try:
            while (record := reader._next_record(file)) is not None:  # noqa: SLF001
                if not self._entries or isinstance(record, LogEntry):
                    reader._fault = None  # noqa: SLF001
                    return record
        except BaseException as error:
            reader._stop_at(error)  # noqa: SLF001
            raise
        raise StopIteration


def _device_failed(record: dict[str, Any]) -> DeviceFailed:
    """The record of a checked ``logprobe.device_failed/1`` line."""
    error = record["error"]
    code = error["code"]
    message = error.get("message")
    details = error.get("details")
    return DeviceFailed(
        record["serial"],
        LogprobeError(
            code,
            message if isinstance(message, str) else code,
            details if isinstance(details, dict) else None,
        ),
        datetime.fromisoformat(record["detected_at"]),
    )


def _is_torn(tail: bytes) -> bool:
    """Whether a last line without a line feed was cut off while being written.

    It was not when it is a complete JSON value: only its line feed is missing.
    """
    try:
        _decode(tail.decode("utf-8"))
    except ValueError:  # UnicodeDecodeError too
        return True
    return False


def _no_header(*, torn: bool) -> ValueError:
    what = "it is cut off" if torn else "the file is empty"
    return ValueError(f"line 1 is not a {CAPTURE_SCHEMA} header: {what}")


def _no_constant(name: str) -> object:
    msg = f"{name} is not a JSON value"
    raise ValueError(msg)


#: One for all lines: ``json.loads`` with an option makes a new one each time.
_DECODER = json.JSONDecoder(parse_constant=_no_constant)


def _decode(text: str) -> Any:  # noqa: ANN401  (any JSON value)
    if text.startswith("\ufeff"):
        return json.loads(text)  # raises, and its error names the byte order mark
    return _DECODER.decode(text)


def _parse(line: bytes, number: int) -> dict[str, Any]:
    try:
        text = line.decode("utf-8")
    except UnicodeDecodeError as error:
        msg = f"line {number} is not valid UTF-8: {error}"
        raise ValueError(msg) from error
    text = text.removesuffix("\r")
    try:
        data = _decode(text)
    except ValueError as error:
        msg = f"line {number} is not valid JSON: {error}"
        raise ValueError(msg) from error
    if not isinstance(data, dict):
        msg = f"line {number} is not a JSON object"
        raise ValueError(msg)
    return data


def _is_time(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        datetime.fromisoformat(value)
    except ValueError:
        return False
    return True


def _is_utc_time(value: object) -> bool:
    if not _is_time(value):
        return False
    assert isinstance(value, str)  # noqa: S101
    return datetime.fromisoformat(value).utcoffset() == timedelta(0)


def _check_header(header: dict[str, Any]) -> None:
    if header.get("schema") != CAPTURE_SCHEMA:
        msg = f"line 1 is not a {CAPTURE_SCHEMA} header"
        raise ValueError(msg)
    serials = header.get("serials")
    if (
        not _is_utc_time(header.get("created_at"))
        or not isinstance(header.get("logprobe"), str)
        or not isinstance(header.get("source"), str)
        or not isinstance(serials, list)
        or not all(isinstance(serial, str) for serial in serials)
        or type(header.get("utc_offset")) is not int
    ):
        msg = f"line 1 is not a valid {CAPTURE_SCHEMA} header"
        raise ValueError(msg)


class _Reader:
    """The lines of a capture after the header, taken one by one.

    It keeps what the end line says and counts the skipped lines; the records
    are handed back and not kept.
    """

    def __init__(self) -> None:
        self.end: str | None = None
        self.written: int | None = None
        self.summary: Any = None
        self.error: dict[str, Any] | None = None
        self.skipped = 0

    def take(
        self, data: dict[str, Any], number: int
    ) -> LogEntry | Gap | dict[str, Any] | None:
        """Check one line and return its record (a device failure as its dict),
        or None for the end line and for a line that is skipped."""
        schema = data.get("schema")
        if self.end is not None:
            msg = f"line {number} comes after the end line"
            raise ValueError(msg)
        if not isinstance(schema, str):
            msg = f"line {number} has no schema"
            raise ValueError(msg)
        if schema == CAPTURE_SCHEMA:
            msg = f"line {number} is a second header"
            raise ValueError(msg)
        if schema == END_SCHEMA:
            self._checked(number, schema, self._take_end, data)
        elif schema == "logprobe.entry/1":
            return self._checked(number, schema, _entry, data)
        elif schema == "logprobe.gap/1":
            return self._checked(number, schema, _gap, data)
        elif schema == "logprobe.device_failed/1":
            return self._checked(number, schema, _failure, data)
        elif schema.startswith("logprobe."):
            self.skipped += 1
        else:
            msg = f"line {number} is not a logprobe record ({schema!r})"
            raise ValueError(msg)
        return None

    @staticmethod
    def _checked[T](
        number: int,
        schema: str,
        make: Callable[[dict[str, Any]], T],
        data: dict[str, Any],
    ) -> T:
        try:
            return make(data)
        except (KeyError, TypeError, ValueError) as error:
            msg = f"line {number} is not a valid {schema} record: {error}"
            raise ValueError(msg) from error

    def _take_end(self, data: dict[str, Any]) -> None:
        end = data["end"]
        if end not in _ENDS:
            msg = f"unknown end {end!r}"
            raise ValueError(msg)
        written = _int(data, "count")
        if not _is_time(data.get("ended_at")):
            msg = "ended_at is not a time"
            raise ValueError(msg)
        error = data.get("error")
        if error is not None and (
            not isinstance(error, dict) or not isinstance(error.get("code"), str)
        ):
            msg = "error has no code"
            raise TypeError(msg)
        self.written = written
        self.summary = data.get("summary")
        self.error = error
        self.end = end


def _int(data: dict[str, Any], key: str) -> int:
    value = data[key]
    if type(value) is not int:
        msg = f"{key} is not an integer"
        raise TypeError(msg)
    return value


def _str(data: dict[str, Any], key: str) -> str:
    value = data[key]
    if not isinstance(value, str):
        msg = f"{key} is not a string"
        raise TypeError(msg)
    return value


def _bool(data: dict[str, Any], key: str) -> bool:
    value = data[key]
    if type(value) is not bool:
        msg = f"{key} is not a boolean"
        raise TypeError(msg)
    return value


def _optional_int(data: dict[str, Any], key: str) -> int | None:
    return None if data.get(key) is None else _int(data, key)


def _optional_str(data: dict[str, Any], key: str) -> str | None:
    return None if data.get(key) is None else _str(data, key)


def _entry(data: dict[str, Any]) -> LogEntry:
    level = data["level"]
    if level not in _LEVELS:
        msg = f"unknown level {level!r}"
        raise ValueError(msg)
    return LogEntry(
        logged_at=datetime.fromisoformat(_str(data, "logged_at")),
        pid=_int(data, "pid"),
        tid=_int(data, "tid"),
        level=level,
        tag=_str(data, "tag"),
        message=_str(data, "message"),
        raw=_str(data, "raw"),
        uid=_optional_int(data, "uid"),
        uid_raw=_optional_str(data, "uid_raw"),
        serial=_optional_str(data, "serial"),
        package=_optional_str(data, "package"),
        parsed=_bool(data, "parsed"),
        truncated=_bool(data, "truncated"),
        time_source=_time_source(data),
        owners=_owners(data),
        ownership=_ownership(data),
    )


def _time_source(data: dict[str, Any]) -> TimeSource:
    """The entry's time source; a line written before the field existed has
    none and is read as ``"device"``."""
    value = data.get("time_source", "device")
    if value not in _TIME_SOURCES:
        msg = f"unknown time_source {value!r}"
        raise ValueError(msg)
    return value


def _owners(data: dict[str, Any]) -> tuple[str, ...] | None:
    """The entry's owners: a list of package names, or None when absent."""
    value = data.get("owners")
    if value is None:
        return None
    if not isinstance(value, list) or not all(isinstance(n, str) for n in value):
        msg = "owners is not a list of strings"
        raise TypeError(msg)
    return tuple(value)


def _ownership(data: dict[str, Any]) -> Ownership | None:
    value = data.get("ownership")
    if value is None:
        return None
    if value not in _OWNERSHIPS:
        msg = f"unknown ownership {value!r}"
        raise ValueError(msg)
    return value


def _gap(data: dict[str, Any]) -> Gap:
    reason, cause = data["reason"], data["cause"]
    if reason not in _REASONS or cause not in _CAUSES:
        msg = f"unknown reason or cause {reason!r}, {cause!r}"
        raise ValueError(msg)
    start_at = _optional_str(data, "start_at")
    return Gap(
        serial=_str(data, "serial"),
        reason=reason,
        cause=cause,
        detected_at=datetime.fromisoformat(_str(data, "detected_at")),
        start_at=None if start_at is None else datetime.fromisoformat(start_at),
        lost=_optional_int(data, "lost"),
    )


def _failure(data: dict[str, Any]) -> dict[str, Any]:
    _str(data, "serial")
    datetime.fromisoformat(_str(data, "detected_at"))
    error = data["error"]
    if not isinstance(error, dict) or not isinstance(error.get("code"), str):
        msg = "error has no code"
        raise TypeError(msg)
    return data


def _version() -> str:
    # Imported here: the package's __init__ imports this module.
    import logprobe

    return logprobe.__version__


def _utc_offset_seconds() -> int:
    offset = datetime.now().astimezone().utcoffset()
    return 0 if offset is None else int(offset.total_seconds())


__all__ = [
    "CAPTURE_SCHEMA",
    "END_SCHEMA",
    "Capture",
    "CaptureReader",
    "CaptureWriter",
    "read_capture",
]
