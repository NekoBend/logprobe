"""Snapshots filter and finish lines without retaining a resume window."""

from datetime import UTC, datetime

import pytest

from logprobe import Crash, Tag
from logprobe._dump import Collector


@pytest.mark.parametrize("condition", [Tag("T"), Crash(report=True) | Tag("T")])
def test_dump_skips_history_but_keeps_since_and_repetitions(condition):
    since = datetime(2026, 11, 4, 4, 21, 1, tzinfo=UTC)
    collector = Collector("emu", condition, since=since)
    before = b"2026-11-04 04:21:00.000000 +0000 root   100   100 I T       : old"
    line = b"2026-11-04 04:21:01.000000 +0000 root   100   100 I T       : same"
    collector.take("stdout", before + b"\n" + line + b"\n" + line[:8])
    assert [entry.raw for entry in collector.collected()] == [line.decode()]
    collector.take("stdout", line[8:])
    assert [entry.raw for entry in collector.finish(0)] == [line.decode()] * 2
    assert collector._feeder.cursor is None
    assert collector._feeder.history_lines == collector._feeder.history_bytes == 0
