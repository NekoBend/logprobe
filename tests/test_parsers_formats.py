"""Tests for log parsers: the brief, process, tag and raw formats, edge cases
shared by the formats, and the device serial of a session."""

from __future__ import annotations

import sys
import time
from datetime import UTC, datetime

import pytest

from logprobe._parse import (
    BriefLogParser,
    LogParser,
    ParseContext,
    ProcessLogParser,
    RawLogParser,
    TagLogParser,
    ThreadTimeLogParser,
)
from logprobe._parse.fallback import unparsed_entry
from tests.parsers_support import _ctx, _parse

# -- Brief / Process / Tag / Raw -----------------------------------------------------


def test_brief_log_parser_success() -> None:
    """Test parsing a valid brief log line."""
    entry = _parse(BriefLogParser(), "D/HeadsetProfile( 2034): routeCall()")

    assert entry.level == "D"
    assert entry.tag == "HeadsetProfile"
    assert entry.pid == 2034
    assert entry.message == "routeCall()"
    assert entry.parsed is True
    assert isinstance(entry.logged_at, datetime)


def test_brief_log_parser_fallback() -> None:
    """Test fallback for brief log parser."""
    assert BriefLogParser().parse("Invalid format", _ctx()) is None


def test_brief_ambiguity_documented() -> None:
    """BriefLogParser documents how a tag containing '( <pid>): ' splits."""
    doc = BriefLogParser.__doc__ or ""

    assert "Ambiguity:" in doc
    assert "( <digits>): " in doc
    entry = _parse(BriefLogParser(), "D/Odd( 7): tag( 100): message")
    assert (entry.tag, entry.pid, entry.message) == ("Odd", 7, "tag( 100): message")


@pytest.mark.parametrize(
    ("line", "uid_raw", "uid", "pid", "tag", "message"),
    [
        pytest.param(
            "D/Tag(10064:  123): hello",
            "10064",
            10064,
            123,
            "Tag",
            "hello",
            id="number",
        ),
        pytest.param(
            "D/Tag(u0_a6:  123): hello",
            "u0_a6",
            10006,
            123,
            "Tag",
            "hello",
            id="app-name",
        ),
        pytest.param(
            "I/Tag( root:    1): hello",
            "root",
            0,
            1,
            "Tag",
            "hello",
            id="platform-name",
        ),
        pytest.param(
            "D/Tag(        123): hello", None, None, 123, "Tag", "hello", id="blank"
        ),
        pytest.param(
            "D/Tag(u0_a6:  123): see foo(    7): done",
            "u0_a6",
            10006,
            123,
            "Tag",
            "see foo(    7): done",
            id="message-with-paren-digits",
        ),
        pytest.param(
            "D/Tag(u0_a6:  123): see foo(u0_a1:    7): done",
            "u0_a6",
            10006,
            123,
            "Tag",
            "see foo(u0_a1:    7): done",
            id="message-with-uid-column",
        ),
        pytest.param(
            "W/Foo(Bar)(oem99:    5): x",
            "oem99",
            None,
            5,
            "Foo(Bar)",
            "x",
            id="unknown",
        ),
    ],
)
def test_brief_parser_reads_the_uid_column(
    line: str, uid_raw: str | None, uid: int | None, pid: int, tag: str, message: str
) -> None:
    """-v uid prints ``<uid:5>:`` before the pid inside the parentheses."""
    entry = _parse(BriefLogParser(), line)

    assert (entry.uid_raw, entry.uid) == (uid_raw, uid)
    assert (entry.pid, entry.tag, entry.message) == (pid, tag, message)


def test_brief_parser_without_uid_column_leaves_the_uid_empty() -> None:
    """A brief line printed without -v uid has no uid."""
    entry = _parse(BriefLogParser(), "D/Tag( 123): hello")

    assert (entry.uid_raw, entry.uid) == (None, None)


def test_process_log_parser_success() -> None:
    """Test parsing a valid process log line."""
    entry = _parse(ProcessLogParser(), "I(  596) System.exit called, status: 0")

    assert entry.level == "I"
    assert entry.pid == 596
    assert entry.message == "System.exit called, status: 0"
    assert entry.tag == ""
    assert entry.parsed is True
    assert isinstance(entry.logged_at, datetime)


@pytest.mark.parametrize(
    ("line", "tag", "message"),
    [
        pytest.param(
            "I( 1599) Killing 2271:com.google.android.deskclock/u0a64 (adj 906): "
            "empty #18  (ActivityManager)",
            "ActivityManager",
            "Killing 2271:com.google.android.deskclock/u0a64 (adj 906): empty #18",
            id="logcat-shape",
        ),
        pytest.param(
            "W( 42) a  (b) c  (Tag)", "Tag", "a  (b) c", id="message-with-parens"
        ),
        pytest.param("E( 1234)   (MyTag)", "MyTag", "", id="empty-message"),
        pytest.param("I( 1) x  ()", "", "x", id="empty-tag"),
    ],
)
def test_process_parser_takes_the_tag_from_the_suffix(
    line: str, tag: str, message: str
) -> None:
    """-v process ends with two spaces and (tag): the last such group."""
    entry = _parse(ProcessLogParser(), line)

    assert (entry.tag, entry.message) == (tag, message)


@pytest.mark.parametrize(
    ("line", "uid_raw", "uid", "pid", "tag", "message"),
    [
        pytest.param(
            "I(10064:  596) hello  (Tag)",
            "10064",
            10064,
            596,
            "Tag",
            "hello",
            id="number",
        ),
        pytest.param(
            "I(u0_a6:  596) hello  (Tag)",
            "u0_a6",
            10006,
            596,
            "Tag",
            "hello",
            id="app-name",
        ),
        pytest.param(
            "E( root:    1) hello  (Tag)", "root", 0, 1, "Tag", "hello", id="platform"
        ),
        pytest.param(
            "I(        596) hello  (Tag)", None, None, 596, "Tag", "hello", id="blank"
        ),
        pytest.param(
            "I(u0_a6:  596) call(    7): x",
            "u0_a6",
            10006,
            596,
            "",
            "call(    7): x",
            id="message-with-paren-digits",
        ),
    ],
)
def test_process_parser_reads_the_uid_column(
    line: str, uid_raw: str | None, uid: int | None, pid: int, tag: str, message: str
) -> None:
    """-v uid prints ``<uid:5>:`` before the pid inside the parentheses."""
    entry = _parse(ProcessLogParser(), line)

    assert (entry.uid_raw, entry.uid) == (uid_raw, uid)
    assert (entry.pid, entry.tag, entry.message) == (pid, tag, message)


def test_process_log_parser_fallback() -> None:
    """Test fallback for process log parser."""
    assert ProcessLogParser().parse("Invalid format", _ctx()) is None


def test_tag_log_parser_success() -> None:
    """Test parsing a valid tag log line."""
    entry = _parse(TagLogParser(), "D/HeadsetProfile: routeCall()")

    assert entry.level == "D"
    assert entry.tag == "HeadsetProfile"
    assert entry.message == "routeCall()"
    assert entry.pid == 0
    assert entry.parsed is True
    assert isinstance(entry.logged_at, datetime)


def test_tag_log_parser_fallback() -> None:
    """Test fallback for tag log parser."""
    assert TagLogParser().parse("Invalid format", _ctx()) is None


def test_raw_log_parser_success() -> None:
    """Test parsing a raw log line."""
    entry = _parse(RawLogParser(), "  routeCall()  \n")

    assert entry.message == "  routeCall()  "
    assert entry.raw == "  routeCall()  "
    assert entry.level == "I"
    assert entry.pid == 0
    assert entry.tag == ""
    assert entry.parsed is True
    assert isinstance(entry.logged_at, datetime)


@pytest.mark.parametrize(
    ("parser_cls", "line", "fields"),
    [
        pytest.param(
            BriefLogParser, "E/MyTag   ( 1234): ", ("E", "MyTag", 1234), id="brief"
        ),
        pytest.param(
            BriefLogParser, "E/MyTag( 1234):", ("E", "MyTag", 1234), id="brief-"
        ),
        pytest.param(ProcessLogParser, "E( 1234) ", ("E", "", 1234), id="process"),
        pytest.param(ProcessLogParser, "E( 1234)", ("E", "", 1234), id="process-"),
        pytest.param(TagLogParser, "E/MyTag   : ", ("E", "MyTag", 0), id="tag"),
        pytest.param(TagLogParser, "E/MyTag:", ("E", "MyTag", 0), id="tag-"),
    ],
)
def test_empty_message_keeps_fields(
    parser_cls: type[LogParser], line: str, fields: tuple[str, str, int]
) -> None:
    """Empty messages parse, with or without the trailing space."""
    entry = _parse(parser_cls(), line)

    assert (entry.level, entry.tag, entry.pid, entry.message) == (*fields, "")


def test_brief_log_parser_non_brief_prefix_fallback() -> None:
    """Brief parser rejects a line whose level is not VDIWEF."""
    assert BriefLogParser().parse("X/not-brief( 2034): routeCall()", _ctx()) is None


def test_thread_time_parser_missing_colon_separator_fallback() -> None:
    """Date-like lines without a tag/message separator are not parsed."""
    line = "11-19 12:34:56.789  1234  5678 D MyTag Hello World"

    assert ThreadTimeLogParser().parse(line, _ctx()) is None


def test_brief_log_parser_missing_open_paren_fallback() -> None:
    """Brief parser rejects a line without the opening parenthesis."""
    assert BriefLogParser().parse("D/HeadsetProfile 2034): routeCall()", _ctx()) is None


def test_process_log_parser_missing_close_paren_fallback() -> None:
    """Process parser rejects a line without the closing parenthesis."""
    assert (
        ProcessLogParser().parse("I(  596 System.exit called, status: 0", _ctx())
        is None
    )


@pytest.mark.parametrize(
    "line",
    [
        "D/" + " " * 50_000,
        "11-19 12:34:56.789  1  1 D " + " " * 50_000,
        " " * 50_000,
        "D(" + " " * 50_000,
        "D/(" + " (" * 25_000,
    ],
    # Short ids: pytest puts the test id in PYTEST_CURRENT_TEST, and Windows
    # rejects an environment variable longer than 32767 characters.
    ids=["brief-tag", "threadtime-header", "spaces-only", "brief-paren", "paren-runs"],
)
@pytest.mark.parametrize(
    "parser_cls", [ThreadTimeLogParser, BriefLogParser, ProcessLogParser, TagLogParser]
)
def test_long_runs_of_spaces_parse_in_linear_time(
    parser_cls: type[LogParser], line: str
) -> None:
    """No pattern backtracks quadratically on a long run of spaces."""
    start = time.perf_counter()
    parser_cls().parse(line, _ctx())
    assert time.perf_counter() - start < 0.5


def test_first_feb29_line_looks_back_past_a_century_without_leap_day() -> None:
    """2100 is no leap year: the latest Feb 29 before 2101-03-01 is in 2096."""
    line = "02-29 12:00:00.000  1  1 I T: x"

    entry = ThreadTimeLogParser().parse(line, ParseContext(anchor=datetime(2101, 3, 1)))  # noqa: DTZ001

    assert entry is not None
    assert entry.logged_at == datetime(2096, 2, 29, 12)  # noqa: DTZ001


def test_epoch_line_whose_zone_passes_year_9999_is_rejected() -> None:
    """The UTC moment fits, its wall clock at +0100 does not: no entry, no raise."""
    line = "253402300799.999999 +0100  1  1 I T: x"

    assert ThreadTimeLogParser().parse(line, ParseContext()) is None


@pytest.mark.parametrize(
    ("zone", "anchor"),
    [
        ("EST5", datetime.min.replace(tzinfo=UTC)),
        ("XXX-14", datetime.max.replace(tzinfo=UTC)),
    ],
    ids=["min-west", "max-east"],
)
def test_explicit_year_ignores_an_anchor_the_host_zone_cannot_hold(
    monkeypatch: pytest.MonkeyPatch, zone: str, anchor: datetime
) -> None:
    """year= decides the first line, so the anchor is never converted."""
    if sys.platform == "win32":
        pytest.skip(
            "time.tzset() is POSIX-only; the Windows jobs have no in-process TZ check"
        )
    else:
        try:
            monkeypatch.setenv("TZ", zone)
            time.tzset()
            ctx = ParseContext(year=2026, anchor=anchor)
            entry = ThreadTimeLogParser().parse("06-01 12:00:00.000  1  1 I T: x", ctx)
            fallback = ctx.anchor
        finally:
            monkeypatch.undo()
            time.tzset()

        assert entry is not None
        assert entry.logged_at == datetime(2026, 6, 1, 12)  # noqa: DTZ001
        assert fallback == anchor.replace(tzinfo=None)


# -- the device serial of a session --------------------------------------------------

_SERIAL_LINES = [
    (ThreadTimeLogParser(), "06-01 12:00:00.000  10  11 D Tag: msg"),
    (
        ThreadTimeLogParser(),
        "2026-11-04 04:41:08.753289 +0000 shell  3805  3805 I Tag: live",
    ),
    (BriefLogParser(), "D/Tag( 10): msg"),
    (ProcessLogParser(), "D( 10) msg  (Tag)"),
    (TagLogParser(), "D/Tag: msg"),
    (RawLogParser(), "any text"),
]
_SERIAL_IDS = ["threadtime", "live", "brief", "process", "tag", "raw"]


@pytest.mark.parametrize(("parser", "line"), _SERIAL_LINES, ids=_SERIAL_IDS)
def test_parsers_put_the_session_serial_into_entries(
    parser: LogParser, line: str
) -> None:
    """Every format copies ``ctx.serial`` into the entry."""
    entry = _parse(parser, line, ParseContext(serial="emulator-5554", year=2026))

    assert entry.parsed is True
    assert entry.serial == "emulator-5554"


@pytest.mark.parametrize(("parser", "line"), _SERIAL_LINES, ids=_SERIAL_IDS)
def test_serial_defaults_to_none(parser: LogParser, line: str) -> None:
    """A session without a serial (files, text) gives entries without one."""
    assert ParseContext().serial is None
    assert _parse(parser, line, _ctx()).serial is None


def test_unparsed_entry_carries_the_session_serial() -> None:
    """The fallback entry of an unrecognised line has the serial too."""
    assert unparsed_entry("junk", ParseContext(serial="R5CT1234")).serial == "R5CT1234"
    assert unparsed_entry("junk", ParseContext()).serial is None


def test_serial_is_per_session() -> None:
    """One parser serves two devices at once; each entry has its own serial."""
    parser = ThreadTimeLogParser()
    a, b = ParseContext(serial="A", year=2026), ParseContext(serial="B", year=2026)
    line = "06-01 12:00:00.000  10  11 D Tag: msg"

    serials = [_parse(parser, line, ctx).serial for ctx in (a, b, a, b)]

    assert serials == ["A", "B", "A", "B"]


@pytest.mark.parametrize("serial", [5, b"abc", ["a"]])
def test_parse_context_rejects_a_serial_that_is_not_a_str(serial: object) -> None:
    with pytest.raises(TypeError, match="serial"):
        ParseContext(serial=serial)  # ty: ignore[invalid-argument-type]
