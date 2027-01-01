"""Read a capture both ways and check that they agree."""

from __future__ import annotations

import json
from datetime import datetime
from typing import TYPE_CHECKING, Any

from logprobe import (
    Capture,
    CaptureReader,
    DeviceFailed,
    Gap,
    LogEntry,
    read_capture,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

_KINDS = {
    "logprobe.entry/1": LogEntry,
    "logprobe.gap/1": Gap,
    "logprobe.device_failed/1": DeviceFailed,
}


def _kinds_in_file(path: Path) -> list[type]:
    """The kind of every record line of a valid capture, in file order."""
    kinds = []
    for line in path.read_bytes().split(b"\n"):
        try:
            schema = json.loads(line)["schema"]
        except ValueError:  # the empty piece at the end, or a torn line
            continue
        if schema in _KINDS:
            kinds.append(_KINDS[schema])
    return kinds


def _failure_fields(failed: DeviceFailed) -> tuple[Any, ...]:
    error = failed.error
    return (
        failed.serial,
        failed.detected_at,
        error.code,
        error.message,
        error.details,
    )


def _expected_fields(record: dict[str, Any]) -> tuple[Any, ...]:
    error = record["error"]
    details = error.get("details")
    return (
        record["serial"],
        datetime.fromisoformat(record["detected_at"]),
        error["code"],
        error.get("message", error["code"]),
        details if isinstance(details, dict) else {},
    )


def _fault(read: Callable[[Path], object], path: Path) -> str | None:
    """The text of the ``ValueError`` that ``read`` raises, or None."""
    try:
        read(path)
    except ValueError as error:
        return str(error)
    return None


def _drain(path: Path) -> None:
    with CaptureReader(path) as reader:
        list(reader.items())


def read_both(path: Path) -> Capture:
    """`read_capture`, after checking that `CaptureReader` gives the same.

    When only one of them refuses the file it is an ``AssertionError``, which a
    test that expects a ``ValueError`` does not take for one.
    """
    assert _fault(_drain, path) == _fault(read_capture, path)
    capture = read_capture(path)
    with CaptureReader(path) as reader:
        records = list(reader.items())
    assert [type(record) for record in records] == _kinds_in_file(path)
    assert tuple(r for r in records if isinstance(r, LogEntry)) == capture.entries
    assert tuple(r for r in records if isinstance(r, Gap)) == capture.gaps
    assert [_failure_fields(r) for r in records if isinstance(r, DeviceFailed)] == [
        _expected_fields(record) for record in capture.failures
    ]
    assert reader.exhausted
    for name in (
        "header",
        "end",
        "written",
        "summary",
        "error",
        "torn",
        "skipped",
        "complete",
    ):
        assert getattr(reader, name) == getattr(capture, name), name
    with CaptureReader(path) as plain:
        assert tuple(plain) == capture.entries
        assert plain.complete == capture.complete
    return capture
