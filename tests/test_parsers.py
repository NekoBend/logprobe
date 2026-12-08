"""Tests for log parsers."""

from __future__ import annotations

import typing
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING

import pytest

from logprobe import LogEntry
from logprobe._parse import (
    BriefLogParser,
    LogParser,
    ParseContext,
    ProcessLogParser,
    RawLogParser,
    TagLogParser,
    ThreadTimeLogParser,
)
from logprobe._parse.fallback import is_divider, strip_terminator, unparsed_entry
from logprobe._parse.uid import AID_NAMES, parse_uid
from tests.parsers_support import _ctx, _parse

if TYPE_CHECKING:
    from collections.abc import Callable


# -- the protocol and the fallback entry -------------------------------------------


def test_unrecognised_line_becomes_unparsed_entry() -> None:
    """The fallback for an unrecognised line keeps it whole, as an I entry."""
    ctx = _ctx()
    before = datetime.now(UTC).astimezone().replace(tzinfo=None)

    entry = unparsed_entry("some log line\r\n", ctx)

    assert entry.parsed is False
    assert (entry.message, entry.raw) == ("some log line", "some log line")
    assert (entry.level, entry.tag, entry.pid, entry.tid) == ("I", "", 0, 0)
    assert entry.logged_at.tzinfo is None
    assert (
        before - timedelta(seconds=5)
        <= entry.logged_at
        <= before + timedelta(seconds=60)
    )
    assert unparsed_entry("adb: error", ctx, level="E").level == "E"


def test_custom_parser_implements_the_protocol() -> None:
    """Any class with logcat_format and parse(line, ctx) is a parser."""

    class PipeParser:
        logcat_format = "pipe"

        def parse(self, line: str, ctx: ParseContext) -> LogEntry | None:
            text = strip_terminator(line)
            if text.count("|") != 2:
                return None
            tag, level, message = text.split("|")
            if level not in {"V", "D", "I", "W", "E", "F"}:
                return None
            return LogEntry(
                logged_at=ctx.now(),
                pid=0,
                tid=0,
                level=level,
                tag=tag,
                message=message,
                raw=text,
                time_source="host",  # dated with the host clock
            )

    parser: LogParser = PipeParser()
    ctx = _ctx()
    # What a reader does with a line the parser does not recognise.
    entries = [
        parser.parse(line, ctx) or unparsed_entry(line, ctx)
        for line in ("App|E|boom\n", "not a pipe line\n")
    ]

    assert [(e.tag, e.level, e.message, e.parsed) for e in entries] == [
        ("App", "E", "boom", True),
        ("", "I", "not a pipe line", False),
    ]
    assert [e.time_source for e in entries] == ["host", "host"]


def test_logparser_subclass_without_its_members_cannot_be_instantiated() -> None:
    """A subclass that defines neither member raises instead of parsing nothing."""

    class Incomplete(LogParser):
        pass

    with pytest.raises(TypeError, match="abstract"):
        Incomplete()  # ty: ignore[abstract-class-instantiation]


@pytest.mark.parametrize("defined", ["parse", "logcat_format"])
def test_logparser_subclass_with_one_member_cannot_be_instantiated(
    defined: str,
) -> None:
    """Both members are abstract: defining only one still raises TypeError."""
    if defined == "parse":

        class OnlyParse(LogParser):
            def parse(self, line: str, ctx: ParseContext, /) -> LogEntry | None:
                return unparsed_entry(line, ctx)

        incomplete: type = OnlyParse
    else:

        class OnlyFormat(LogParser):
            logcat_format = "brief"

        incomplete = OnlyFormat

    with pytest.raises(TypeError, match="abstract"):
        incomplete()


def test_logparser_subclass_with_both_members_works() -> None:
    """Naming LogParser as the base is allowed when both members are defined."""

    class Upper(LogParser):
        logcat_format = "upper"

        def parse(self, line: str, ctx: ParseContext, /) -> LogEntry | None:
            return unparsed_entry(line.upper(), ctx)

    entry = Upper().parse("x\n", _ctx())

    assert entry is not None
    assert entry.message == "X"


@pytest.mark.parametrize(
    "parse",
    [
        pytest.param(LogParser.parse, id="LogParser"),
        pytest.param(ThreadTimeLogParser.parse, id="ThreadTimeLogParser"),
        pytest.param(BriefLogParser.parse, id="BriefLogParser"),
        pytest.param(ProcessLogParser.parse, id="ProcessLogParser"),
        pytest.param(TagLogParser.parse, id="TagLogParser"),
        pytest.param(RawLogParser.parse, id="RawLogParser"),
    ],
)
def test_parse_type_hints_resolve(parse: Callable[..., object]) -> None:
    """typing.get_type_hints() resolves parse() (ParseContext is a runtime name)."""
    hints = typing.get_type_hints(parse)

    assert hints["ctx"] is ParseContext
    assert hints["line"] is str


def test_logcat_format_names() -> None:
    """Each parser names the ``adb logcat -v`` format it reads."""
    assert [
        p.logcat_format
        for p in (
            ThreadTimeLogParser(),
            BriefLogParser(),
            ProcessLogParser(),
            TagLogParser(),
            RawLogParser(),
        )
    ] == ["threadtime", "brief", "process", "tag", "raw"]


@pytest.mark.parametrize(
    "parser_cls",
    [ThreadTimeLogParser, BriefLogParser, ProcessLogParser, TagLogParser, RawLogParser],
)
def test_parsers_hold_no_state(parser_cls: type[LogParser]) -> None:
    """A parser has no instance state; sessions live in ParseContext."""
    parser = parser_cls()

    assert vars(type(parser))["__slots__"] == ()
    assert not hasattr(parser, "__dict__")


def test_one_parser_serves_independent_sessions() -> None:
    """Two contexts used in turn with one parser keep their own year state."""
    parser = ThreadTimeLogParser()
    a, b = ParseContext(year=2024), ParseContext(year=2030)

    first = [
        _parse(parser, "12-31 23:59:59.000  1  1 D T: x", a),
        _parse(parser, "06-01 00:00:00.000  1  1 D T: x", b),
        _parse(parser, "01-01 00:00:01.000  1  1 D T: x", a),
        _parse(parser, "06-02 00:00:00.000  1  1 D T: x", b),
    ]

    assert [e.logged_at.year for e in first] == [2024, 2030, 2025, 2030]


@pytest.mark.parametrize(
    ("line", "expected"),
    [
        ("text\n", "text"),
        ("text\r\n", "text"),
        ("text", "text"),
        ("a\rb\n", "a\rb"),
        ("text\r", "text\r"),
        ("text\n\n", "text\n"),
        ("", ""),
    ],
)
def test_only_the_terminator_is_stripped(line: str, expected: str) -> None:
    """One LF or CR LF is the terminator; nothing else is removed."""
    assert strip_terminator(line) == expected


def test_divider_lines_are_recognised() -> None:
    """logcat's buffer dividers are told apart from log lines."""
    assert is_divider("--------- beginning of main")
    assert is_divider("--------- switch to crash")
    assert not is_divider("-------- not quite")
    assert not is_divider("11-19 12:34:56.789  1  1 D T: --------- beginning of")
    # The whole line must have the divider shape: a -v raw message that only
    # starts with one is a log line.
    assert not is_divider("--------- beginning of main loop")
    assert not is_divider("--------- switch to crash: x")
    assert not is_divider("--------- beginning of Main")


# -- ThreadTimeLogParser -------------------------------------------------------------


def test_thread_time_parser_success() -> None:
    """Test parsing a valid threadtime log line."""
    line = "11-19 12:34:56.789  1234  5678 D MyTag   : Hello World\n"
    entry = _parse(ThreadTimeLogParser(), line)

    assert (entry.pid, entry.tid, entry.level) == (1234, 5678, "D")
    assert (entry.tag, entry.message) == ("MyTag", "Hello World")
    assert entry.logged_at == datetime(2026, 11, 19, 12, 34, 56, 789000)  # noqa: DTZ001
    assert entry.raw == line.rstrip("\n")
    assert (entry.uid, entry.uid_raw, entry.package) == (None, None, None)
    assert entry.parsed is True
    assert entry.serial is None


def test_thread_time_parser_empty_message() -> None:
    """An empty-message threadtime line keeps its structured fields (not raw)."""
    for line in (
        "11-19 12:34:56.789  1234  5678 D MyTag   : ",
        "11-19 12:34:56.789  1234  5678 D MyTag   :",  # trailing space stripped
    ):
        entry = _parse(ThreadTimeLogParser(), line)

        assert (entry.pid, entry.tid, entry.level) == (1234, 5678, "D")
        assert (entry.tag, entry.message) == ("MyTag", "")
        assert entry.parsed is True


def test_thread_time_parser_oversized_pid_falls_back() -> None:
    """A pathologically long PID must not crash int(); the line is not parsed."""
    line = "11-19 12:34:56.789  " + "9" * 5000 + "  5678 D Tag: msg"

    assert ThreadTimeLogParser().parse(line, _ctx()) is None


def test_thread_time_parser_year_rollover() -> None:
    """The year rolls forward when the month decreases (Dec -> Jan)."""
    parser, ctx = ThreadTimeLogParser(), ParseContext(year=2024)
    dec = _parse(parser, "12-31 23:59:59.000  1  1 D T: end of year", ctx)
    jan = _parse(parser, "01-01 00:00:01.000  1  1 D T: new year", ctx)

    assert dec.logged_at.year == 2024
    assert jan.logged_at.year == 2025
    assert jan.logged_at > dec.logged_at


def test_thread_time_parser_invalid_date_falls_back() -> None:
    """An impossible calendar date (month 13, Feb 30) is not parsed."""
    parser, ctx = ThreadTimeLogParser(), _ctx()

    assert parser.parse("13-01 12:00:00.000  1  1 D T: m", ctx) is None
    assert parser.parse("02-30 12:00:00.000  1  1 D T: m", ctx) is None
    assert parser.parse("2026-02-29 12:00:00.000  1  1 D T: m", ctx) is None
    assert parser.parse("11-19 24:00:00.000  1  1 D T: m", ctx) is None


def test_brief_parser_tag_with_parens() -> None:
    """Brief parser handles a tag that itself contains parentheses."""
    entry = _parse(BriefLogParser(), "D/Foo(Bar)( 2034): routeCall()")

    assert entry.level == "D"
    assert entry.tag == "Foo(Bar)"
    assert entry.pid == 2034
    assert entry.message == "routeCall()"


def test_brief_parser_message_with_paren_digits_does_not_steal_tag() -> None:
    """A message containing '( <digits> ):' must not hijack the tag/pid split.

    Regression: a greedy tag group backtracked to the last '( <digits> ):' in
    the line, mis-splitting tag/pid/message.
    """
    entry = _parse(BriefLogParser(), "D/Tag( 100): calling foo( 200): done")

    assert entry.tag == "Tag"
    assert entry.pid == 100
    assert entry.message == "calling foo( 200): done"


def test_thread_time_parser_fallback() -> None:
    """A line that is not threadtime is not parsed."""
    assert ThreadTimeLogParser().parse("Invalid format line", _ctx()) is None


def test_thread_time_parser_invalid_level_falls_back() -> None:
    """Threadtime parser rejects a level outside VDIWEF."""
    line = "11-19 12:34:56.789  1234  5678 G MyTag   : Hello World"

    assert ThreadTimeLogParser().parse(line, _ctx()) is None


def test_thread_time_parser_invalid_level_does_not_corrupt_year_rollover() -> None:
    """A valid-date line rejected for a bad level must not advance rollover state.

    Regression: the year-rollover state was committed inside _parse_timestamp
    before the level was validated, so a valid-date/invalid-level line would
    mutate _last_month/_year_offset and spuriously roll subsequent accepted lines.
    """
    parser, ctx = ThreadTimeLogParser(), ParseContext(year=2024)
    dec = _parse(parser, "12-31 23:59:59.000  1  1 D T: end of year", ctx)
    # Valid date, invalid level 'G' -> rejected WITHOUT touching the session.
    rejected = parser.parse("01-01 00:00:01.000  1  1 G T: bad level", ctx)
    no_tag = parser.parse("01-01 00:00:01.000  1  1 D no separator", ctx)
    dec2 = _parse(parser, "12-15 12:00:00.000  1  1 D T: still same year", ctx)

    assert dec.logged_at.year == 2024
    assert rejected is None
    assert no_tag is None
    assert dec2.logged_at.year == 2024


def test_rejected_threadtime_lines_do_not_move_the_year_reference() -> None:
    """Lines rejected after their date matched leave the session unchanged.

    The rejected lines are dated mid-year: had either one moved the reference
    to 06-30 (in 2025, the year nearest to Dec 31), the 12-15 line after them
    would be placed in 2025 instead of 2024.
    """
    parser, ctx = ThreadTimeLogParser(), ParseContext(year=2024)
    _parse(parser, "12-31 23:59:59.000  1  1 D T: a", ctx)

    assert parser.parse("06-30 12:00:00.000  1  1 D no separator", ctx) is None
    assert parser.parse("06-30 12:00:00.000 +2400  1  1 D T: x", ctx) is None
    assert _parse(parser, "12-15 12:00:00.000  1  1 D T: b", ctx).logged_at.year == 2024


def test_thread_time_parser_out_of_order_month_does_not_roll_year() -> None:
    """A backward month jump that is not Dec->Jan must not advance the year.

    logcat merges ring buffers and is not strictly month-monotonic; one
    out-of-order line (Jun then May) must not permanently roll the year forward.
    """
    parser, ctx = ThreadTimeLogParser(), ParseContext(year=2024)
    jun = _parse(parser, "06-15 10:00:00.000  1  1 I T: a", ctx)
    may = _parse(parser, "05-15 10:00:00.000  1  1 I T: b", ctx)  # out-of-order
    jun2 = _parse(parser, "06-16 10:00:00.000  1  1 I T: c", ctx)

    assert jun.logged_at.year == 2024
    assert may.logged_at.year == 2024  # not rolled to 2025 by the backward jump
    assert jun2.logged_at.year == 2024  # drift did not become permanent


def test_thread_time_parser_microsecond_precision() -> None:
    """Threadtime lines with 6-digit fractional seconds parse (not raw fallback)."""
    entry = _parse(
        ThreadTimeLogParser(), "11-19 12:34:56.123456  1234  5678 D Tag: msg"
    )

    assert entry.parsed is True
    assert entry.logged_at.microsecond == 123456
    assert entry.tag == "Tag"
    assert entry.message == "msg"


def test_thread_time_parser_tag_with_spaces() -> None:
    """Test parsing a log line where the tag contains spaces."""
    line = "11-19 12:34:56.789  1234  5678 D My Tag With Spaces : Hello World"
    entry = _parse(ThreadTimeLogParser(), line)

    assert entry.tag == "My Tag With Spaces"
    assert entry.message == "Hello World"
    assert entry.pid == 1234
    assert entry.tid == 5678
    assert entry.level == "D"


def test_thread_time_parser_message_with_colons() -> None:
    """Test parsing a log line where the message contains colons."""
    line = "11-19 12:34:56.789  1234  5678 D MyTag   : Message: with: colons"
    entry = _parse(ThreadTimeLogParser(), line)

    assert entry.tag == "MyTag"
    assert entry.message == "Message: with: colons"
    assert entry.pid == 1234
    assert entry.tid == 5678
    assert entry.level == "D"


def test_thread_time_parser_with_wrapped_whitespace() -> None:
    """Leading spaces are accepted; the message keeps its trailing spaces."""
    line = "  11-19 12:34:56.789  1234  5678 D MyTag   : Hello World   "
    entry = _parse(ThreadTimeLogParser(), line)

    assert entry.pid == 1234
    assert entry.tid == 5678
    assert entry.level == "D"
    assert entry.tag == "MyTag"
    assert entry.message == "Hello World   "
    assert entry.raw == line
    assert entry.logged_at.year == 2026


def test_threadtime_message_keeps_leading_whitespace() -> None:
    """Only the one separator space goes: a stack frame keeps its tab."""
    entry = _parse(
        ThreadTimeLogParser(),
        "11-19 12:34:56.789  1234  5678 E AndroidRuntime: \tat com.example.A.b(A:1)",
    )

    assert entry.message == "\tat com.example.A.b(A:1)"


def test_threadtime_bare_cr_stays_in_the_message() -> None:
    """A bare CR inside the line is message text, not a line end."""
    entry = _parse(ThreadTimeLogParser(), "11-19 12:34:56.789  1  1 I T: a\rb\r\n")

    assert entry.message == "a\rb"
    assert entry.raw == "11-19 12:34:56.789  1  1 I T: a\rb"


_UTC = UTC
_IST = timezone(timedelta(hours=5, minutes=30))
_PST = timezone(-timedelta(hours=8))


@pytest.mark.parametrize(
    ("time_column", "expected"),
    [
        pytest.param(
            "11-04 04:22:22.688",
            datetime(2026, 11, 4, 4, 22, 22, 688000),  # noqa: DTZ001
            id="threadtime",
        ),
        pytest.param(
            "11-04 04:22:22.688198",
            datetime(2026, 11, 4, 4, 22, 22, 688198),  # noqa: DTZ001
            id="usec",
        ),
        pytest.param(
            "11-04 04:22:22.688198123",
            datetime(2026, 11, 4, 4, 22, 22, 688198),  # noqa: DTZ001
            id="nsec",
        ),
        pytest.param(
            "11-04 04:22:22.688198999",
            datetime(2026, 11, 4, 4, 22, 22, 688198),  # noqa: DTZ001
            id="nsec-truncated-not-rounded",
        ),
        pytest.param(
            "2025-11-04 04:22:22.688",
            datetime(2025, 11, 4, 4, 22, 22, 688000),  # noqa: DTZ001
            id="year",
        ),
        pytest.param(
            "2025-11-04 04:22:22.688198",
            datetime(2025, 11, 4, 4, 22, 22, 688198),  # noqa: DTZ001
            id="year-usec",
        ),
        pytest.param(
            "11-04 04:22:22.688 +0530",
            datetime(2026, 11, 4, 4, 22, 22, 688000, tzinfo=_IST),
            id="zone",
        ),
        pytest.param(
            "2025-11-04 04:22:22.688 -0800",
            datetime(2025, 11, 4, 4, 22, 22, 688000, tzinfo=_PST),
            id="year-zone",
        ),
        pytest.param(
            "2025-11-04 04:22:22.688198 +0000",
            datetime(2025, 11, 4, 4, 22, 22, 688198, tzinfo=_UTC),
            id="year-usec-zone",
        ),
        pytest.param(
            "         1793766142.688",
            datetime(2026, 11, 4, 4, 22, 22, 688000, tzinfo=_UTC),
            id="epoch",
        ),
        pytest.param(
            "         1793766142.688198",
            datetime(2026, 11, 4, 4, 22, 22, 688198, tzinfo=_UTC),
            id="epoch-usec",
        ),
        pytest.param(
            "    40.123456",
            datetime(1970, 1, 1, 0, 0, 40, 123456, tzinfo=_UTC),
            id="monotonic-usec",
        ),
    ],
)
@pytest.mark.parametrize(
    ("uid_column", "uid", "uid_raw"),
    [
        pytest.param("", None, None, id="no-uid"),
        pytest.param(" 10065", 10065, "10065", id="uid-number"),
        pytest.param("  root", 0, "root", id="uid-name"),
        pytest.param("      ", None, None, id="uid-blank"),
    ],
)
def test_threadtime_parses_every_modifier_combination(
    time_column: str,
    expected: datetime,
    uid_column: str,
    uid: int | None,
    uid_raw: str | None,
) -> None:
    """Every time shape logcat prints, with and without a uid column."""
    line = f"{time_column}{uid_column}  1599  1868 D ActivityManager: msg -- 2710"
    entry = _parse(ThreadTimeLogParser(), line)

    assert entry.logged_at == expected
    assert entry.time_source == "device"  # -v monotonic included
    assert (entry.logged_at.tzinfo is None) == (expected.tzinfo is None)
    if expected.tzinfo is not None:
        assert entry.logged_at.utcoffset() == expected.utcoffset()
    assert (entry.uid, entry.uid_raw) == (uid, uid_raw)
    assert (entry.pid, entry.tid, entry.level) == (1599, 1868, "D")
    assert (entry.tag, entry.message) == ("ActivityManager", "msg -- 2710")


def test_threadtime_parses_the_live_wire_format() -> None:
    """The live wire format: -v threadtime -v year -v usec -v zone -v uid."""
    line = (
        "2026-11-04 04:21:44.870000 +0000  logd  1254  1254 I auditd  : "
        "type=1403 audit(0.0:2): policy loaded"
    )
    entry = _parse(ThreadTimeLogParser(), line)

    assert entry.logged_at == datetime(2026, 11, 4, 4, 21, 44, 870000, tzinfo=UTC)
    assert (entry.uid, entry.uid_raw) == (1036, "logd")
    assert (entry.pid, entry.tid, entry.level) == (1254, 1254, "I")
    assert (entry.tag, entry.message) == (
        "auditd",
        "type=1403 audit(0.0:2): policy loaded",
    )


@pytest.mark.parametrize(
    ("rest", "tag", "message"),
    [
        pytest.param(
            "I         : Linux version 6.6.66 (kleaf@build-host)",
            "",
            "Linux version 6.6.66 (kleaf@build-host)",
            id="empty-tag",
        ),
        pytest.param(
            "I Command line: 8250.nr_uarts=1 clocksource=pit",
            "Command line",
            "8250.nr_uarts=1 clocksource=pit",
            id="tag-with-space",
        ),
    ],
)
def test_threadtime_kernel_lines(rest: str, tag: str, message: str) -> None:
    """Kernel lines (API 36) can have an empty tag or a tag with a space."""
    line = f"2026-11-04 04:21:44.774120 +0000  root     0     0 {rest}"
    entry = _parse(ThreadTimeLogParser(), line)

    assert (entry.tag, entry.message) == (tag, message)
    assert (entry.pid, entry.tid, entry.uid) == (0, 0, 0)


@pytest.mark.parametrize("zone", ["+2400", "-2400", "+0060", "+9999"])
def test_threadtime_rejects_an_impossible_zone(zone: str) -> None:
    """A zone offset no time zone can have makes the line unparsed."""
    line = f"2026-11-04 04:22:22.688 {zone}  1599  1868 D T: m"

    assert ThreadTimeLogParser().parse(line, _ctx()) is None


def test_threadtime_rejects_epoch_beyond_year_9999() -> None:
    """Epoch seconds past datetime's range make the line unparsed, not raise."""
    line = "999999999999.000  1599  1868 D T: m"

    assert ThreadTimeLogParser().parse(line, _ctx()) is None


# -- uid column ----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("token", "uid"),
    [
        ("10065", 10065),
        ("0", 0),
        ("1000", 1000),
        ("4294967295", 4294967295),
        ("4294967296", None),
        ("12345678901", None),
        ("root", 0),
        ("radio", 1001),
        ("media", 1013),
        ("logd", 1036),
        ("shell", 2000),
        ("uwb", 1083),
        ("u0_a65", 10065),
        ("u0_a1", 10001),
        ("u10_a5", 1010005),
        ("u0_i5", 90005),
        ("u2_i0", 290000),
        ("system", None),
        ("oem", None),
        ("u0_x5", None),
        ("u0_a", None),
        ("ua_a5", None),
        ("u0a5", None),
        ("١٢٣", None),
    ],
)
def test_uid_column_rules(token: str, uid: int | None) -> None:
    """Digits, app and isolated names, short AID names; anything else is None."""
    assert parse_uid(token) == uid


def test_aid_table_holds_only_names_logcat_can_print() -> None:
    """logcat prints a uid name only when it has at most 5 characters."""
    assert AID_NAMES
    assert all(len(name) <= 5 for name in AID_NAMES)
    assert len(set(AID_NAMES.values())) == len(AID_NAMES)
    assert all(uid < 10000 for uid in AID_NAMES.values())
