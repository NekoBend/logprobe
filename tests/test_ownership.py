"""``LogEntry.owners`` and ``ownership``: their records, and what a dump sets.

The dumps run against the fake adb server, blocking and asyncio (the ``dump``
fixture of `tests/test_dump.py`). A dump judges every line by the list it
read before ``logcat -d``, so a line one package owns is ``"listed"``. The
streams are in `tests/test_stream_packages_owners.py`.
"""

from __future__ import annotations

import csv
import dataclasses
import json
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING

import pytest

from logprobe import (
    CaptureWriter,
    Crash,
    Device,
    DeviceSummary,
    LogEntry,
    Not,
    Package,
    StreamSummary,
    Tag,
    export_logs,
)
from logprobe._attribution import PackageAttributor
from tests.capture_support import read_both
from tests.test_dump import device as device
from tests.test_dump import dump as dump
from tests.test_dump import script
from tests.test_dump import streams as streams

if TYPE_CHECKING:
    from pathlib import Path

    from tests.fake_adb_server import FakeAdbServer
    from tests.test_dump import Dump

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

PM = "pm list packages -U"
SHARED_A, SHARED_B = "com.example.shared", "com.example.sharer"
ALONE = "com.example.alone"
SETTINGS = "com.android.settings"
NFC = "com.android.nfc"
PM_LIST = (
    f"package:{SHARED_A} uid:10146\npackage:{SHARED_B} uid:10146\n"
    f"package:{ALONE} uid:10200\npackage:{SETTINGS} uid:1000\n"
    f"package:android uid:1000\npackage:{NFC} uid:1027\n"
).encode()
MOMENT = datetime(2026, 11, 4, 4, 21, 0, tzinfo=UTC)


def line(n: int, msg: str, uid: int | None, *, tag: str = "T", pid: int = 100) -> str:
    """One line in the live format, ``n`` seconds after a fixed start."""
    column = " " * 6 if uid is None else f"{uid:5d} "
    return (
        f"2026-11-04 04:21:{n:02d}.000000 +0000 {column}{pid:5d} {pid:5d} "
        f"I {tag:<8}: {msg}"
    )


def wire(*lines: str) -> bytes:
    return "".join(f"{each}\n" for each in lines).encode()


def owned(entries: list[LogEntry]) -> list[tuple[str, str | None, object, object]]:
    return [(e.message, e.package, e.owners, e.ownership) for e in entries]


def entry(**fields: object) -> LogEntry:
    return LogEntry(MOMENT, 1, 2, "I", "T", "m", "raw m", **fields)  # ty: ignore[invalid-argument-type]


# -- The record ------------------------------------------------------------------------


def test_new_fields_default_to_none_and_keep_positional_construction() -> None:
    plain = LogEntry(MOMENT, 1, 2, "I", "T", "m", "raw", 10146, "10146", "s", "p")
    assert (plain.owners, plain.ownership) == (None, None)
    assert [f.name for f in dataclasses.fields(LogEntry)][-2:] == [
        "owners",
        "ownership",
    ]


def test_to_dict_writes_owners_and_ownership_only_when_set() -> None:
    plain = entry(uid=10146, serial="s")
    assert "owners" not in plain.to_dict()
    assert "ownership" not in plain.to_dict()
    judged = entry(
        uid=10146,
        serial="s",
        package=SHARED_A,
        owners=(SHARED_A, SHARED_B),
        ownership="ambiguous",
    )
    data = judged.to_dict()
    assert data == {
        **plain.to_dict(),
        "package": SHARED_A,
        "owners": [SHARED_A, SHARED_B],
        "ownership": "ambiguous",
    }
    assert list(data)[-3:] == ["package", "owners", "ownership"]
    assert data["schema"] == "logprobe.entry/1"
    assert json.loads(judged.to_json()) == data
    unknown = entry(uid=0, owners=(), ownership="unknown").to_dict()
    assert (unknown["owners"], unknown["ownership"]) == ([], "unknown")


def test_entries_with_owners_stay_hashable_and_compare_by_owners() -> None:
    a = entry(owners=(ALONE,), ownership="certain")
    assert a == entry(owners=(ALONE,), ownership="certain")
    assert a != entry(owners=(ALONE,), ownership="listed")
    assert len({a, entry(owners=(ALONE,), ownership="certain")}) == 1


def test_csv_gains_two_columns_at_the_end(tmp_path: Path) -> None:
    dest = tmp_path / "out.csv"
    plain = entry(uid=7)
    judged = entry(uid=10146, owners=(SHARED_A, SHARED_B), ownership="ambiguous")
    unknown = entry(uid=0, owners=(), ownership="unknown")
    export_logs([plain, judged, unknown], dest, format="csv")
    with dest.open(newline="", encoding="utf-8") as file:
        rows = list(csv.reader(file))
    assert rows[0] == [
        "logged_at",
        "pid",
        "tid",
        "level",
        "tag",
        "message",
        "raw",
        "uid",
        "uid_raw",
        "serial",
        "package",
        "parsed",
        "truncated",
        "time_source",
        "owners",
        "ownership",
    ]
    assert [row[-2:] for row in rows[1:]] == [
        ["", ""],
        [f"{SHARED_A} {SHARED_B}", "ambiguous"],
        ["", "unknown"],
    ]


def test_a_capture_reads_owners_and_ownership_back(tmp_path: Path) -> None:
    path = tmp_path / "o.capture.jsonl"
    entries = [
        entry(uid=7),
        entry(
            uid=10146,
            package=SHARED_A,
            owners=(SHARED_A, SHARED_B),
            ownership="ambiguous",
        ),
        entry(uid=10200, package=ALONE, owners=(ALONE,), ownership="certain"),
        entry(uid=10200, owners=(ALONE,), ownership="listed"),
        entry(uid=0, owners=(), ownership="unknown"),
    ]
    with CaptureWriter(path, source="file") as writer:
        for each in entries:
            writer.write(each)
    back = list(read_both(path).entries)
    assert back == entries
    assert all(type(e.owners) is tuple for e in back[1:])


@pytest.mark.parametrize(
    ("key", "value", "problem"),
    [
        ("owners", "com.example.a", "owners is not a list of strings"),
        ("owners", [1], "owners is not a list of strings"),
        ("ownership", "sure", "unknown ownership 'sure'"),
    ],
)
def test_a_capture_refuses_bad_owner_fields(
    tmp_path: Path, key: str, value: object, problem: str
) -> None:
    path = tmp_path / "bad.capture.jsonl"
    with CaptureWriter(path, source="file") as writer:
        writer.write(entry(uid=7))
    lines = path.read_text(encoding="utf-8").splitlines(keepends=True)
    record = json.loads(lines[1])
    record[key] = value
    lines[1] = json.dumps(record) + "\n"
    path.write_text("".join(lines), encoding="utf-8")
    with pytest.raises(ValueError, match=problem):
        read_both(path)


# -- Dumps -----------------------------------------------------------------------------


def test_a_dump_without_a_package_term_sets_no_owners(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    script(fake, ("stdout", wire(line(1, "a", 10200), line(2, "b", 1000))))
    entries = dump(device, Tag("T") | Crash(package=ALONE))
    assert owned(entries) == [("a", None, None, None), ("b", None, None, None)]
    assert all("owners" not in e.to_dict() for e in entries)
    assert all("ownership" not in e.to_dict() for e in entries)
    assert not [r for r in fake.records if PM in r.command]


def test_a_dump_marks_every_line_by_the_list_it_read_first(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    fake.answer(PM, PM_LIST)
    script(
        fake,
        (
            "stdout",
            wire(
                line(1, "alone", 10200),
                line(2, "shared", 10146),
                line(3, "settings", 1000),
                line(4, "nfc", 1027),
                line(5, "root", 0),
                line(6, "removed", 10300),
                line(7, "other user", 1010200),
                line(8, "isolated", 99200),
            ),
        ),
    )
    where = Package(ALONE, SHARED_A, SETTINGS) | Tag("T")
    assert owned(dump(device, where)) == [
        ("alone", ALONE, (ALONE,), "listed"),
        ("shared", SHARED_A, (SHARED_A, SHARED_B), "ambiguous"),
        ("settings", SETTINGS, ("android", SETTINGS), "ambiguous"),
        ("nfc", None, (NFC,), "listed"),
        ("root", None, (), "unknown"),
        ("removed", None, (), "unknown"),
        ("other user", ALONE, (ALONE,), "listed"),
        ("isolated", None, (), "unknown"),
    ]


def test_a_dump_marks_a_system_uid_a_watched_package_runs_under_alone(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    fake.answer(PM, PM_LIST)
    script(fake, ("stdout", wire(line(1, "nfc", 1027))))
    assert owned(dump(device, Package(NFC))) == [("nfc", NFC, (NFC,), "ambiguous")]


def test_a_dump_marks_the_unwatched_owners_of_a_line_too(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    fake.answer(PM, PM_LIST)
    script(fake, ("stdout", wire(line(1, "shared", 10146), line(2, "x", 10200))))
    assert owned(dump(device, Not(Package(ALONE)))) == [
        ("shared", None, (SHARED_A, SHARED_B), "ambiguous")
    ]


def test_a_dump_marks_a_line_without_a_uid_unknown(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    fake.answer(PM, PM_LIST)
    script(fake, ("stdout", wire(line(1, "no uid", None))))
    (only,) = dump(device, Package(ALONE) | Tag("T"))
    assert only.uid is None
    assert (only.owners, only.ownership) == ((), "unknown")


def test_a_dump_marks_the_lines_of_a_crash_report(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    fake.answer(PM, PM_LIST)
    head = "Process: com.example.alone, PID: 600"
    report = [
        line(1, "FATAL EXCEPTION: main", 10200, tag="AndroidRuntime", pid=600),
        line(1, head, 10200, tag="AndroidRuntime", pid=600),
        line(
            1, "java.lang.RuntimeException: boom", 10200, tag="AndroidRuntime", pid=600
        ),
    ]
    script(fake, ("stdout", wire(*[r.replace(" I ", " E ") for r in report])))
    entries = dump(device, Crash(report=True) | Package(SETTINGS))
    assert [e.message for e in entries] == [
        "FATAL EXCEPTION: main",
        head,
        "java.lang.RuntimeException: boom",
    ]
    assert {(e.package, e.owners, e.ownership) for e in entries} == {
        (None, (ALONE,), "listed")
    }


# -- When a stream's line is "listed" (the attributor itself) --------------------------


def judged(attributor: PackageAttributor, *moments: datetime) -> list[object]:
    entries = [
        LogEntry(moment, 1, 1, "I", "T", f"m{n}", "raw", uid=10200)
        for n, moment in enumerate(moments)
    ]
    out = attributor.judge([entries])
    assert out == [entries]
    return [entry.ownership for entry in entries]


def listed_once(attributor: PackageAttributor, now: float) -> None:
    job = attributor.list_started(now)
    job.take(0, f"package:{ALONE} uid:10200\n".encode(), b"")
    attributor.list_done(job, now)


def test_the_cutoff_is_the_clock_reading_plus_a_second_plus_the_time_to_the_list() -> (
    None
):
    attributor = PackageAttributor(Package(ALONE))
    attributor.backlog = True
    clock = MOMENT.timestamp()
    attributor.boundary = clock
    attributor.clock_sample(clock, 100.0)
    listed_once(attributor, 100.5)  # the list ended 0.5 s after the reading
    cutoff = MOMENT + timedelta(seconds=1.5)
    assert judged(
        attributor,
        MOMENT - timedelta(seconds=1),
        MOMENT + timedelta(seconds=0.125),
        cutoff - timedelta(microseconds=1),
        cutoff,
        cutoff.astimezone(timezone(timedelta(hours=9))) + timedelta(seconds=1),
    ) == ["listed", "listed", "listed", "certain", "certain"]
    listed_once(attributor, 200.0)  # a later list does not move it
    assert judged(attributor, cutoff) == ["certain"]


def test_a_line_that_cannot_be_placed_is_listed() -> None:
    attributor = PackageAttributor(Package(ALONE))
    attributor.clock_sample(MOMENT.timestamp(), 0.0)
    listed_once(attributor, 0.0)
    late = MOMENT + timedelta(days=1)
    assert judged(
        attributor,
        late.replace(tzinfo=None),  # no zone: the host's zone must not decide
        datetime(1, 1, 1),  # noqa: DTZ001  (a year-1 line without a zone)
        datetime(1, 1, 1, tzinfo=timezone(timedelta(hours=14))),
        datetime(9999, 12, 31, 23, 59, tzinfo=timezone(timedelta(hours=-14))),
        late,
    ) == ["listed", "listed", "listed", "certain", "certain"]


def test_without_a_backlog_or_a_clock_sample_no_line_is_listed() -> None:
    attributor = PackageAttributor(Package(ALONE))
    listed_once(attributor, 0.0)  # since="now": the list came before any line
    assert judged(attributor, MOMENT, datetime(1, 1, 1)) == ["certain", "certain"]  # noqa: DTZ001


def test_a_backlog_without_a_clock_sample_is_listed_throughout() -> None:
    attributor = PackageAttributor(Package(ALONE))
    attributor.backlog = True
    listed_once(attributor, 0.0)
    assert judged(attributor, MOMENT + timedelta(days=1)) == ["listed"]


def test_a_device_clock_no_date_can_hold_makes_every_line_listed() -> None:
    attributor = PackageAttributor(Package(ALONE))
    attributor.clock_sample(1e20, 0.0)
    listed_once(attributor, 0.0)
    assert judged(attributor, MOMENT) == ["listed"]


def test_a_capture_stores_the_new_summary_keys(tmp_path: Path) -> None:
    path = tmp_path / "s.capture.jsonl"
    device = DeviceSummary(
        serial="a",
        started_at=MOMENT,
        ended_at=MOMENT,
        lines=1,
        entries=1,
        unparsed=0,
        truncated=0,
        gaps=0,
        lost=0,
        reconnects=0,
        unattributed=0,
        flush="not_requested",
        error=None,
        list_waits=2,
        list_waited=0.25,
    )
    with CaptureWriter(path, source="file") as writer:
        writer.finish(StreamSummary((device,)))
    (stored,) = read_both(path).summary
    assert (stored["list_waits"], stored["list_waited"]) == (2, 0.25)
    assert stored == device.to_dict()


def test_since_now_lines_after_a_reconnect_use_the_marker_clock() -> None:
    attributor = PackageAttributor(Package(ALONE))
    listed_once(attributor, 0.0)  # the start list, before the marker
    attributor.clock_sample(MOMENT.timestamp(), 1.0)  # the marker's clock
    early = MOMENT - timedelta(seconds=5)  # a line from before the marker
    assert judged(attributor, early, MOMENT.replace(tzinfo=None)) == [
        "certain",
        "certain",
    ]  # the first connection: the marker comes first
    attributor.connection_begun()
    bound = MOMENT + timedelta(seconds=1)
    assert judged(
        attributor,
        early,
        bound - timedelta(microseconds=1),
        bound,
        (MOMENT + timedelta(days=1)).replace(tzinfo=None),
    ) == ["listed", "listed", "certain", "listed"]


def test_a_reconnect_without_the_marker_clock_lists_every_line() -> None:
    attributor = PackageAttributor(Package(ALONE))
    listed_once(attributor, 0.0)
    attributor.connection_begun()
    assert judged(attributor, MOMENT + timedelta(days=1)) == ["listed"]


def test_a_reconnect_does_not_move_a_backlog_cutoff() -> None:
    attributor = PackageAttributor(Package(ALONE))
    attributor.backlog = True
    attributor.clock_sample(MOMENT.timestamp(), 0.0)
    listed_once(attributor, 0.0)
    attributor.connection_begun()
    late = MOMENT + timedelta(seconds=2)
    assert judged(attributor, MOMENT + timedelta(seconds=0.5), late) == [
        "listed",
        "certain",
    ]


def test_the_cutoff_counts_from_the_end_of_the_list_not_its_handover() -> None:
    attributor = PackageAttributor(Package(ALONE))
    attributor.backlog = True
    attributor.clock_sample(MOMENT.timestamp(), 0.0)
    job = attributor.list_started(10.0)
    job.take(0, f"package:{ALONE} uid:10200\n".encode(), b"")
    job.finished_at = 30.0  # the list ended at 30 s, handed over at 60 s
    attributor.list_done(job, 60.0)
    at_45 = MOMENT + timedelta(seconds=45)
    assert judged(attributor, at_45, MOMENT + timedelta(seconds=30.5)) == [
        "certain",
        "listed",
    ]
