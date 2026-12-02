"""Shared helpers of the export tests in `tests/test_export*.py`.

It holds no tests."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Literal

from logprobe import LogEntry

ExportFormat = Literal["json", "jsonl", "csv", "text"]
FORMATS: tuple[ExportFormat, ...] = ("json", "jsonl", "csv", "text")


# The fields every entry needs, for a subclass's constructor.
_FIELDS: dict[str, Any] = {
    "logged_at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
    "pid": 1,
    "tid": 2,
    "level": "I",
    "tag": "T",
    "message": "m",
    "raw": "m",
}


def _entry(message: str = "m", **fields: Any) -> LogEntry:  # noqa: ANN401
    values: dict[str, Any] = {**_FIELDS, "message": message, "raw": message, **fields}
    return LogEntry(**values)
