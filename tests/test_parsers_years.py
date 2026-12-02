"""Tests for log parsers: resolving the year of yearless dates, and the host time."""

from __future__ import annotations

import sys
import time
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from logprobe._parse import (
    BriefLogParser,
    ParseContext,
    ThreadTimeLogParser,
)
from logprobe._parse.fallback import unparsed_entry
from tests.parsers_support import _parse


def _years(ctx: ParseContext, *dates: str) -> list[str]:
    """Resolve ``MM-DD`` dates in order; the resolved ``YYYY-MM-DD`` (or None)."""
    out: list[str] = []
    for date in dates:
        month, day = (int(part) for part in date.split("-"))
        ts = ctx.resolve_yearless(month, day, 12, 0, 0, 0)
        out.append("None" if ts is None else ts.date().isoformat())
    return out


# -- Year resolution -----------------------------------------------------------------


@pytest.mark.parametrize(
    ("anchor", "dates", "expected"),
    [
        pytest.param(
            datetime(2026, 1, 2),  # noqa: DTZ001
            ("12-30", "12-31", "01-01", "01-02"),
            ["2025-12-30", "2025-12-31", "2026-01-01", "2026-01-02"],
            id="jan-start-dec-backlog",
        ),
        pytest.param(
            datetime(2025, 12, 31),  # noqa: DTZ001
            ("12-31", "01-01", "12-31", "01-01", "01-02"),
            ["2025-12-31", "2026-01-01", "2025-12-31", "2026-01-01", "2026-01-02"],
            id="dec-jan-interleave",
        ),
        pytest.param(
            datetime(2025, 12, 31),  # noqa: DTZ001
            ("12-31", "02-01"),
            ["2025-12-31", "2026-02-01"],
            id="dec-feb-gap",
        ),
        pytest.param(
            datetime(2025, 12, 31),  # noqa: DTZ001
            ("12-31", "11-30", "01-01"),
            ["2025-12-31", "2025-11-30", "2026-01-01"],
            id="dec-nov-jan",
        ),
        pytest.param(
            datetime(2026, 3, 1),  # noqa: DTZ001
            ("02-28", "02-29", "03-01"),
            ["2026-02-28", "2024-02-29", "2024-03-01"],
            id="feb29-in-a-2026-run",
        ),
        pytest.param(
            datetime(2028, 3, 1),  # noqa: DTZ001
            ("02-28", "02-29", "03-01"),
            ["2028-02-28", "2028-02-29", "2028-03-01"],
            id="feb29-in-a-2028-run",
        ),
        pytest.param(
            datetime(9999, 12, 31),  # noqa: DTZ001
            ("12-31", "01-01"),
            ["9999-12-31", "9999-01-01"],
            id="year-9999-edge",
        ),
        pytest.param(
            datetime(1, 1, 1),  # noqa: DTZ001
            ("12-31",),
            ["0001-12-31"],
            id="year-1-edge",
        ),
        pytest.param(
            datetime(2026, 11, 4),  # noqa: DTZ001
            ("03-15", "03-16"),
            ["2026-03-15", "2026-03-16"],
            id="first-line-before-the-anchor",
        ),
        pytest.param(
            datetime(2026, 11, 4),  # noqa: DTZ001
            ("11-05", "11-06"),
            ["2026-11-05", "2026-11-06"],
            id="first-line-within-two-days-after-the-anchor",
        ),
        pytest.param(
            datetime(2026, 11, 4),  # noqa: DTZ001
            ("11-07",),
            ["2025-11-07"],
            id="first-line-more-than-two-days-after-the-anchor",
        ),
    ],
)
def test_yearless_dates_resolve_against_the_previous_line(
    anchor: datetime, dates: tuple[str, ...], expected: list[str]
) -> None:
    """The nearest-year resolver: prototype cases plus the anchor rule."""
    assert _years(ParseContext(anchor=anchor), *dates) == expected


@pytest.mark.parametrize(
    ("year", "dates", "expected"),
    [
        pytest.param(2024, ("12-31", "01-01"), ["2024-12-31", "2025-01-01"], id="dec"),
        pytest.param(2025, ("01-01",), ["2025-01-01"], id="exact"),
        pytest.param(
            2025, ("02-29", "03-01"), ["2024-02-29", "2024-03-01"], id="feb29"
        ),
        pytest.param(2027, ("02-29",), ["2028-02-29"], id="feb29-next-leap"),
        pytest.param(2026, ("02-29",), ["2024-02-29"], id="feb29-nearer-earlier"),
    ],
)
def test_year_argument_places_the_first_line(
    year: int, dates: tuple[str, ...], expected: list[str]
) -> None:
    """year= is the first line's year; Feb 29 takes the nearest leap year."""
    assert _years(ParseContext(year=year), *dates) == expected


def test_equally_near_years_resolve_to_the_earlier_one() -> None:
    """A real tie: 01-01 00:00 is 182.5 days from 2025-07-02 12:00 both ways."""
    ctx = ParseContext(year=2025)
    ctx.resolve_yearless(7, 2, 12, 0, 0, 0)

    assert ctx.resolve_yearless(1, 1, 0, 0, 0, 0) == datetime(2025, 1, 1)  # noqa: DTZ001


def test_same_year_candidate_over_half_a_year_away_is_not_taken() -> None:
    """From 2024-12-31, 06-15 is 199 days back but 166 days ahead: 2025."""
    ctx = ParseContext(year=2024)
    ctx.resolve_yearless(12, 31, 12, 0, 0, 0)

    assert ctx.resolve_yearless(6, 15, 12, 0, 0, 0) == datetime(2025, 6, 15, 12)  # noqa: DTZ001


def test_unresolvable_date_leaves_the_session_unchanged() -> None:
    """A date with no valid year (02-30) gives None and does not move the reference."""
    ctx = ParseContext(year=2024)

    assert _years(ctx, "12-31", "02-30", "01-01") == [
        "2024-12-31",
        "None",
        "2025-01-01",
    ]


def test_line_with_a_year_moves_the_reference() -> None:
    """A yearless line after a -v year line is placed next to it."""
    parser, ctx = ThreadTimeLogParser(), ParseContext(year=2000)
    _parse(parser, "2031-12-31 23:59:59.000  1  1 D T: dated", ctx)

    entry = _parse(parser, "01-01 00:00:01.000  1  1 D T: yearless", ctx)

    assert entry.logged_at.year == 2032


def test_anchor_defaults_to_the_host_clock() -> None:
    """Without year= or anchor=, the first yearless line is placed before now."""
    now = datetime.now(UTC).astimezone().replace(tzinfo=None)
    ctx = ParseContext()
    entry = _parse(
        ThreadTimeLogParser(), now.strftime("%m-%d %H:%M:%S.000  1  1 D T: x"), ctx
    )

    assert abs(entry.logged_at - now) < timedelta(seconds=5)


def test_aware_anchor_is_converted_to_host_local_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An aware anchor is compared in host-local time, like yearless lines.

    The host zone is set to EST5 (five hours behind UTC, no DST), so the
    conversion shows on a UTC host too, such as a CI runner.
    """
    if sys.platform == "win32":
        pytest.skip(
            "time.tzset() is POSIX-only; the Windows jobs have no in-process TZ check"
        )
    else:
        try:
            monkeypatch.setenv("TZ", "EST5")
            time.tzset()
            ctx = ParseContext(anchor=datetime(2026, 6, 1, 12, 0, tzinfo=UTC))
        finally:
            monkeypatch.undo()
            time.tzset()

        assert ctx.anchor == datetime(2026, 6, 1, 7, 0)  # noqa: DTZ001


@pytest.mark.parametrize("year", [0, -1, 10000])
def test_year_out_of_range_is_rejected(year: int) -> None:
    """year= must be a datetime year (1..9999)."""
    with pytest.raises(ValueError, match="year"):
        ParseContext(year=year)


@pytest.mark.parametrize(
    "kwargs",
    [
        pytest.param({"year": "2024"}, id="year-str"),
        pytest.param({"year": True}, id="year-bool"),
        pytest.param({"anchor": "2024-01-01"}, id="anchor-str"),
    ],
)
def test_context_arguments_are_type_checked(kwargs: dict[str, Any]) -> None:
    """A year or anchor of the wrong type raises TypeError."""
    with pytest.raises(TypeError):
        ParseContext(**kwargs)


# -- host time -----------------------------------------------------------------------


def test_fallback_time_follows_dst(monkeypatch: pytest.MonkeyPatch) -> None:
    """Host time is looked up per call, so a changed UTC offset applies at once.

    A local offset captured at import would leave every host timestamp an hour
    off after a DST change. Switching TZ between two offsets in-process shows
    the per-call lookup.
    """
    if sys.platform == "win32":
        pytest.skip(
            "time.tzset() is POSIX-only; the Windows jobs have no in-process TZ check"
        )
    else:
        ctx = ParseContext()
        try:
            monkeypatch.setenv("TZ", "UTC0")
            time.tzset()
            utc_now = ctx.now()
            monkeypatch.setenv("TZ", "EST5")  # five hours behind UTC
            time.tzset()
            eastern_now = ctx.now()
            fallback = unparsed_entry("not a log line", ctx)
            brief = _parse(BriefLogParser(), "D/Tag( 1): m", ctx)
        finally:
            monkeypatch.undo()
            time.tzset()

        shift = utc_now - eastern_now
        assert timedelta(hours=5) - timedelta(seconds=30) < shift
        assert shift < timedelta(hours=5) + timedelta(seconds=30)
        assert abs(fallback.logged_at - eastern_now) < timedelta(seconds=30)
        assert abs(brief.logged_at - eastern_now) < timedelta(seconds=30)
