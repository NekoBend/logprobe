"""A custom context must still see the original aware timestamp."""

from datetime import UTC, datetime, tzinfo

from logprobe._feed import has_zone
from logprobe._parse import ParseContext, ThreadTimeLogParser

LIVE = "2026-12-31 23:59:59.123456 +0900 u0_a7  121  133 W A: x: y "
YEARLESS = "01-01 00:00:00.100   121   133 W A: x: y "


def test_overridden_observe_receives_aware_time_only_on_success():
    seen = []

    class RecordingContext(ParseContext):
        def observe(self, timestamp):
            seen.append(timestamp)
            super().observe(timestamp)

    ctx = RecordingContext()
    parser = ThreadTimeLogParser()
    first = parser.parse(LIVE, ctx)
    assert first is not None
    assert first.logged_at.astimezone(UTC).hour == 14
    assert parser.parse(LIVE.replace("12-31", "02-30"), ctx) is None
    assert seen == [first.logged_at]
    assert seen[0].tzinfo is first.logged_at.tzinfo
    next_entry = parser.parse(YEARLESS, ctx)
    assert next_entry is not None
    assert next_entry.logged_at.year == 2027


def test_aware_check_falls_back_for_custom_times():
    class NoOffset(tzinfo):
        def dst(self, _dt, /):
            return None

        def tzname(self, _dt, /):
            return None

        def utcoffset(self, _dt, /):
            return None

    class NoOffsetTime(datetime):
        def utcoffset(self):
            return None

    assert has_zone(datetime(2026, 1, 1, tzinfo=UTC))
    assert not has_zone(datetime(2026, 1, 1, tzinfo=NoOffset()))
    assert not has_zone(NoOffsetTime(2026, 1, 1, tzinfo=UTC))
