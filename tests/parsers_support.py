"""Shared helpers of the parser tests in `tests/test_parsers*.py`.

It holds no tests."""

from __future__ import annotations

from typing import TYPE_CHECKING

from logprobe._parse import (
    LogParser,
    ParseContext,
)

if TYPE_CHECKING:
    from logprobe import LogEntry


def _ctx(year: int = 2026) -> ParseContext:
    return ParseContext(year=year)


def _parse(parser: LogParser, line: str, ctx: ParseContext | None = None) -> LogEntry:
    entry = parser.parse(line, ctx or _ctx())
    assert entry is not None, f"{type(parser).__name__} rejected {line!r}"
    return entry
