"""``LogEntry.time_source``: where ``logged_at`` came from, in every reader."""

from __future__ import annotations

import csv
import dataclasses
import io
import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from logprobe import CaptureWriter, LogEntry, export_logs, parse_lines
from tests.capture_support import read_both

if TYPE_CHECKING:
    from pathlib import Path

#: One line per format, and whether the line itself carries its time.
LINES = [
    ("threadtime", "2026-11-04 04:21:00.000 +0000  100  100 I tag: m", "device"),
    ("threadtime", "11-04 04:21:00.000  100  100 I tag: m", "device"),  # naive
    ("threadtime", "1762230060.000000  100  100 I tag: m", "device"),  # -v epoch
    ("brief", "I/tag     (  100): m", "host"),
    ("process", "I(  100) m  (tag)", "host"),
    ("tag", "I/tag     : m", "host"),
    ("raw", "m", "host"),
    ("threadtime", "not a log line", "host"),  # unparsed
]


@pytest.mark.parametrize(("fmt", "text", "source"), LINES)
def test_each_format_says_where_the_time_came_from(
    fmt: str, text: str, source: str
) -> None:
    before = datetime.now()  # noqa: DTZ005  (the host time is naive local)
    (entry,) = parse_lines([text], format=fmt)
    after = datetime.now()  # noqa: DTZ005
    assert entry.time_source == source
    if source == "host":  # the host clock when the line was parsed
        assert before <= entry.logged_at <= after
    else:  # the line's own time: 2025-11-04 (epoch) or 2026-11-04 (text)
        assert (entry.logged_at.month, entry.logged_at.day) == (11, 4)


def test_an_entry_built_by_hand_is_device_unless_it_says_otherwise() -> None:
    moment = datetime(2026, 1, 2, tzinfo=UTC)
    entry = LogEntry(moment, 1, 2, "I", "t", "m", "m")
    assert entry.time_source == "device"
    host = LogEntry(moment, 1, 2, "I", "t", "m", "m", time_source="host")
    assert host.time_source == "host"
    assert host != entry
    assert dataclasses.replace(host, message="n").time_source == "host"


def test_to_dict_always_writes_it() -> None:
    (device,) = parse_lines(["2026-11-04 04:21:00.000 +0000  100  100 I tag: m"])
    (host,) = parse_lines(["not a log line"])
    assert device.to_dict()["time_source"] == "device"
    assert host.to_dict()["time_source"] == "host"
    assert json.loads(host.to_json())["time_source"] == "host"


def test_exports_carry_it(tmp_path: Path) -> None:
    entries = list(
        parse_lines(["2026-11-04 04:21:00.000 +0000  100  100 I tag: m", "junk"])
    )
    path = tmp_path / "out.csv"
    export_logs(entries, path, format="csv")
    rows = list(csv.DictReader(io.StringIO(path.read_text("utf-8-sig"))))
    assert [row["time_source"] for row in rows] == ["device", "host"]
    assert list(rows[0])[-3:] == ["time_source", "owners", "ownership"]
    path = tmp_path / "out.jsonl"
    export_logs(entries, path, format="jsonl")
    lines = path.read_text("utf-8").splitlines()
    assert [json.loads(each)["time_source"] for each in lines] == ["device", "host"]


def test_a_capture_keeps_it(tmp_path: Path) -> None:
    entries = list(
        parse_lines(["2026-11-04 04:21:00.000 +0000  100  100 I tag: m", "junk"])
    )
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path) as writer:
        for entry in entries:
            writer.write(entry)
    assert read_both(path).entries == tuple(entries)


def test_a_capture_line_without_it_reads_as_device(tmp_path: Path) -> None:
    (entry,) = parse_lines(["2026-11-04 04:21:00.000 +0000  100  100 I tag: m"])
    path = tmp_path / "b.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(entry)
    text = path.read_text("utf-8").replace(',"time_source":"device"', "")
    assert '"time_source"' not in text
    path.write_text(text, "utf-8")
    capture = read_both(path)
    assert capture.entries == (entry,)
    assert capture.complete


def test_a_capture_with_an_unknown_time_source_is_refused(tmp_path: Path) -> None:
    (entry,) = parse_lines(["2026-11-04 04:21:00.000 +0000  100  100 I tag: m"])
    path = tmp_path / "c.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(entry)
    text = path.read_text("utf-8").replace(
        '"time_source":"device"', '"time_source":"x"'
    )
    path.write_text(text, "utf-8")
    with pytest.raises(ValueError, match="line 2"):
        read_both(path)
