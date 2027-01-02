"""The short way for lines of the live wire format gives what the general one gives."""

from __future__ import annotations

import random
from dataclasses import astuple

import pytest

from logprobe import LogEntry
from logprobe._parse import ParseContext, ThreadTimeLogParser
from logprobe._parse.fallback import strip_terminator
from logprobe._parse.logcat import _short_uid
from logprobe._parse.uid import ISOLATED_START_BEFORE_10, parse_uid
from tests.parsers_support import _ctx

PARSER = ThreadTimeLogParser()
LIVE = "2026-12-14 03:50:59.089552 +0900 u0_a7   575   672 I Some tag: a message: x"

# Lines at the edge of the live format; most of them are not in it.
ODD = [
    LIVE,
    LIVE + "\n",
    LIVE + "\r\n",
    LIVE + "\r",
    " " + LIVE,
    LIVE.replace("2026-12-14", "2026-02-29"),
    LIVE.replace("2026-12-14", "2024-02-29"),
    LIVE.replace("2026-12-14", "2026-13-01"),
    LIVE.replace("2026-12-14", "2026-00-10"),
    LIVE.replace("2026-12-14", "2026-12-00"),
    LIVE.replace("2026-", "0000-"),
    LIVE.replace("2026-", "0001-"),
    LIVE.replace("2026-", "9999-"),
    LIVE.replace("2026-", ""),
    LIVE.replace("2026-12-14 ", "2026-12-14T"),
    LIVE.replace("03:50:59", "23:59:59"),
    LIVE.replace("03:50:59.089552", "24:00:00.000000"),
    LIVE.replace("03:50:59", "24:00:01"),
    LIVE.replace("03:50:59", "03:60:59"),
    LIVE.replace("03:50:59", "03:50:60"),
    LIVE.replace(".089552", ".089"),
    LIVE.replace(".089552", ".0895521"),
    LIVE.replace(".089552", ".089552123"),
    LIVE.replace(".089552", ",089552"),
    LIVE.replace("+0900", "+0000"),
    LIVE.replace("+0900", "-0000"),
    LIVE.replace("+0900", "-0330"),
    LIVE.replace("+0900", "+2359"),
    LIVE.replace("+0900", "+2400"),
    LIVE.replace("+0900", "+0960"),
    LIVE.replace("+0900 ", ""),
    LIVE.replace("+0900", "+09:00"),
    LIVE.replace("u0_a7 ", ""),
    LIVE.replace("u0_a7", "     "),
    LIVE.replace("u0_a7", "1 2"),
    LIVE.replace("u0_a7   575   672", "575"),
    LIVE.replace("u0_a7", "root"),
    LIVE.replace("u0_a7", "u0_i5"),
    LIVE.replace("u0_a7", "oem_x"),
    LIVE.replace("u0_a7", "4294967295"),
    LIVE.replace("u0_a7", "4294967296"),
    LIVE.replace("u0_a7", "00000000001"),
    LIVE.replace("u0_a7", "x" * 5000),
    LIVE.replace("u0_a7", "1000\u00a0"),
    LIVE.replace("u0_a7", "\u3000"),
    LIVE.replace("u0_a7", "\uff11\uff12"),
    LIVE.replace("  575", " 12345678"),
    LIVE.replace("  575", " \uff15"),
    LIVE.replace("2026", "\uff12026"),
    LIVE.replace("+0900", "+\u0660900"),
    LIVE.replace(" I ", " S "),
    LIVE.replace(" I ", " I"),
    LIVE.replace("Some tag: a message: x", ""),
    LIVE.replace("Some tag: a message: x", ": "),
    LIVE.replace("Some tag: a message: x", "tag:"),
    LIVE.replace("Some tag: a message: x", "tag  :\ttext  "),
    LIVE.replace("Some tag: a message: x", "no separator"),
    LIVE.replace("Some tag: a message: x", "tag: \ud83d\x00\u2028 x"),
]


def both_ways(lines, **options):
    """Parse ``lines`` in one session each way, and compare after every line."""
    short, general = (ParseContext(year=2026, **options) for _ in range(2))
    entries = []
    for text in lines:
        entry = PARSER.parse(text, short)
        expected = PARSER._parse_any(strip_terminator(text), general)
        assert type(entry) is type(expected), ascii(text)
        if entry is not None and expected is not None:
            assert astuple(entry) == astuple(expected), ascii(text)
            # Equal moments are not enough: the offset is a part of the field.
            assert repr(entry) == repr(expected), ascii(text)
            entries.append(entry)
        assert short._previous == general._previous, ascii(text)
    return entries


@pytest.mark.parametrize("text", ODD, ids=range(len(ODD)))
def test_a_line_at_the_edge_of_the_format(text):
    both_ways([text])


def test_one_session_with_all_lines_at_the_edge():
    entries = both_ways([*ODD, *reversed(ODD)])
    assert len(entries) > len(ODD)  # more than half of them parse


def test_the_start_of_the_isolated_uids_is_kept_apart():
    """The remembered uids are not mixed up between devices of different age."""
    text = LIVE.replace("u0_a7", "u0_i5")
    (new,) = both_ways([text])
    (old,) = both_ways([text], isolated_start=ISOLATED_START_BEFORE_10)
    assert (new.uid, old.uid) == (90_005, 99_005)


def test_lines_around_new_year():
    """Lines with and without a year, and refused ones, share the state of the year."""
    after = LIVE.replace("2026-12-14", "2027-01-01")
    lines = [
        LIVE.replace("2026-12-14", "2026-12-31"),
        LIVE.replace("2026-12-14", "01-01"),
        LIVE.replace("2026-12-14", "2030-02-30"),  # no such day: changes nothing
        LIVE.replace("2026-12-14", "2030-02-01").replace("+0900", "+2400"),
        LIVE.replace("2026-12-14", "12-31"),
        after,
        LIVE.replace("2026-12-14", "12-31"),
    ]
    years = [entry.logged_at.year for entry in both_ways(lines)]
    assert years == [2026, 2027, 2026, 2027, 2026]


def test_live_lines_take_the_short_way(monkeypatch):
    def general(*_arguments):
        pytest.fail("a live line took the general way")

    monkeypatch.setattr(ThreadTimeLogParser, "_parse_any", general)
    for uid in ("root", "1000", "u0_a7", "4294967295", ""):  # "": an unknown uid
        for end in ("", "\n", "\r\n"):
            entry = PARSER.parse(LIVE.replace("u0_a7", f"{uid:>5}") + end, _ctx())
            assert entry is not None
            assert entry.uid_raw == (uid or None)
    entry = PARSER.parse(LIVE.replace("u0_a7 ", ""), _ctx())  # no uid column at all
    assert entry is not None
    assert entry.uid_raw is None


def test_changed_lines():
    """Live lines with one to three characters replaced, removed or doubled."""
    rng = random.Random(20270103)  # noqa: S311
    signs = "0123456789 :.+-_/VDIWEFuai\t\r\n\u00a0\u0665\uff11\u3042\U0001f600"
    lines = []
    for number in range(20_000):
        text = (
            f"{rng.choice((1999, 2024, 2026))}-{rng.randint(1, 12):02}-"
            f"{rng.randint(1, 31):02} {rng.randint(0, 24):02}:{rng.randint(0, 60):02}:"
            f"{rng.randint(0, 60):02}.{rng.randrange(10**6):06} "
            f"{rng.choice('+-')}{rng.randint(0, 24):02}{rng.choice((0, 30, 60)):02} "
            f"{rng.choice(('root', 'u0_a7', 'u9_i9', '10123', 'logd', 'qwert')):>5} "
            f"{rng.randint(0, 99999):5} {rng.randint(0, 99999):5} "
            f"{rng.choice('VDIWEF')} tag{number % 9:<5}: message {number}"
        )
        for _ in range(number % 4):  # every fourth line stays as it is
            at = rng.randrange(min(len(text), 75))
            text = (
                text[:at]
                + rng.choice(("", text[at] * 2, rng.choice(signs)))
                + (text[at + 1 :])
            )
        lines.append(text)
    entries = both_ways(lines)
    assert 5_000 < len(entries) < 19_000  # both outcomes are well covered


@pytest.mark.parametrize(
    "token", ["root", "u0_a7", "u0_i5", "4294967296", "oem_x", "u_a1", "\uff11"]
)
def test_a_remembered_uid_is_the_parsed_one(token):
    for isolated in (90_000, ISOLATED_START_BEFORE_10):
        for _ in range(2):
            uid, expected = _short_uid(token, isolated), parse_uid(token, isolated)
            assert (type(uid), uid) == (type(expected), expected)


def test_long_uid_tokens_are_not_remembered():
    """A broken line can hold a token as long as the line; keeping it costs memory."""
    _short_uid.cache_clear()
    for length in (11, 60_000):
        text = LIVE.replace("u0_a7", "x" * length)
        entry = PARSER.parse(text, _ctx())
        assert isinstance(entry, LogEntry)
        assert (entry.uid, entry.uid_raw) == (None, "x" * length)
    assert _short_uid.cache_info().currsize == 0
    PARSER.parse(LIVE, _ctx())
    assert _short_uid.cache_info().currsize == 1
