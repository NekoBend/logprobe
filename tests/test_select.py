"""``select``: a condition applied to entries already read, as a dump applies it.

The reference is the dump: `Device.dump` through the fake adb server, and the
`Feeder` a dump uses, fed the same lines in one read. ``select`` must keep
exactly the lines they keep, report lines included, for the recordings in
``tests/fixtures/device/api{24,36}/C07_crash_anr.json`` and for synthetic
lines that reach the edges (the end of a report, a ``chatty`` notice, the
library's marker lines, the cap). Entries of several devices are judged
apart and come out in input order.
"""

from __future__ import annotations

import inspect
import io
import itertools
import logging
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

import logprobe
from logprobe import (
    Anr,
    App,
    CaptureWriter,
    Condition,
    Crash,
    Device,
    Gap,
    Level,
    LogEntry,
    Message,
    Package,
    Pid,
    Tag,
    Uid,
    parse_lines,
    read_capture,
    read_file,
    select,
)
from logprobe._feed import new_marker
from tests.stream_packages_support import APP_A, pm_list
from tests.test_anr_report import anr
from tests.test_crash_report import fed, java, line, merged, wire
from tests.test_dump import device as device
from tests.test_dump import script
from tests.test_dump import streams as streams

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from tests.fake_adb_server import FakeAdbServer

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

APP = "com.android.settings"
OTHER = "com.example.other"
PM = "pm list packages -U"
CUT = "report is longer than 2000 lines"
HEAD = "ANR in com.example.app (com.example.app/.Main)"


def recordings() -> list[str]:
    """Every recorded crash and ANR of both API levels, one after the other."""
    found: list[str] = []
    for level, kinds in (
        (36, ["anr", "native_crash", "java_crash_am_crash"]),
        (24, ["anr", "native_crash", "java_crash_bad_fragment"]),
    ):
        for kind in kinds:
            found.extend(merged(level, kind))
    return found


def edges() -> list[str]:
    """Synthetic lines around the ends of reports."""
    marker = new_marker("start")
    return [
        # An ANR report cut by a chatty notice: the lines after it are not
        # the report's.
        anr(0, "Reason: before the head"),
        anr(0, HEAD),
        anr(0, "Reason: x"),
        line(0.1, "uid=1000(system) expire 3 lines", tag="chatty", level="I"),
        anr(0, "Parent: x"),
        # A marker line between the lines of one report.
        anr(1, HEAD),
        line(1.1, marker, tag="logprobe", level="I"),
        anr(1, "Reason: after the marker"),
        line(1.2, "not a marker", tag="logprobe", level="I"),
        # A native report with its look-back, and a line of its pid and tid
        # with another tag.
        line(2, "*** *** *** *** *** *** *** *** *** *** *** *** *** *** *** ***"),
        line(2.001, "Build fingerprint: x"),
        line(2.002, "pid: 500, tid: 500, name: example.app  >>> com.example.app <<<"),
        line(2.003, "passing", tag="libc", level="I"),
        line(2.004, "backtrace:"),
        line(5, "after the pause"),
        # A Java report.
        java(6, "FATAL EXCEPTION: main"),
        java(6, "Process: com.example.app, PID: 600"),
        java(6, "java.lang.RuntimeException"),
        java(6.5, "another header"),
        # An ActivityManager line at E that starts no report.
        anr(7, "Reason: alone"),
        line(8, "an ordinary line", tag="T", level="W", pid=700),
    ]


def text_of(lines: list[str]) -> str:
    return "".join(f"{text}\n" for text in lines)


def entries_of(lines: list[str]) -> list[LogEntry]:
    """The entries of ``lines`` as `parse_lines` reads them (no serial)."""
    return list(parse_lines(io.StringIO(text_of(lines))))


def raws(found: Iterator[LogEntry] | list[LogEntry]) -> list[str]:
    return [e.raw for e in found]


def by_feeder(where: Condition, lines: list[str]) -> list[str]:
    """What the feeder of a dump keeps of ``lines`` read in one piece."""
    return [e.raw for e in fed(where, wire(lines)) if isinstance(e, LogEntry)]


CONDITIONS = [
    Crash(report=True),
    Anr(report=True),
    Crash(APP, report=True) | Anr(APP, report=True),
    Anr(report=True) | Tag("ActivityManager"),
    Crash(report=True) | Anr(report=True) | (Level >= "W"),
    Crash(report=True) & Pid(500),
    ~Anr(report=True) & Tag("ActivityManager", "DEBUG"),
    Anr(report=True) | Tag("logprobe"),
    Crash(report=True) | Message.contains("Reason"),
    Crash() | Anr(),
    Level >= "W",
    Tag("logprobe"),
    Uid(1000) & Tag("ActivityManager"),
]


# --- the function itself --------------------------------------------------------------


def test_the_signature_and_the_export() -> None:
    assert str(inspect.signature(select)) == (
        "(entries: 'Iterable[LogEntry]', where: 'Condition') -> 'Iterator[LogEntry]'"
    )
    assert logprobe.select is select
    assert "select" in logprobe.__all__
    assert "App" in logprobe.__all__


def test_wrong_arguments_raise_at_the_call() -> None:
    entries = entries_of(edges())
    with pytest.raises(TypeError, match="where must be a Condition, not NoneType"):
        select(entries, None)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="where must be a Condition, not function"):
        select(entries, lambda e: True)  # ty: ignore[invalid-argument-type]  # noqa: ARG005
    with pytest.raises(TypeError, match="not str"):
        select("text", Tag("x"))  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="not iterable"):
        select(3, Tag("x"))  # ty: ignore[invalid-argument-type]


@pytest.mark.parametrize("where", [Tag("T"), Anr(report=True)], ids=repr)
def test_an_item_that_is_not_an_entry_raises_when_reached(where: Condition) -> None:
    entries = entries_of(edges())
    gap = Gap("emu", "device_reported", "notice", entries[0].logged_at, None, 1)
    found = select([*entries, gap], where)  # ty: ignore[invalid-argument-type]
    with pytest.raises(TypeError, match="select\\(\\) takes LogEntry items, not Gap"):
        list(found)


@pytest.mark.parametrize("where", [Tag("T"), Anr(report=True) | Tag("T")], ids=repr)
def test_it_is_lazy(where: Condition) -> None:
    lines = [
        line(0, "x", tag="A", level="I"),
        line(1, "first", tag="T", level="I", pid=700),
        *edges(),
    ]
    taken: list[int] = []

    def source() -> Iterator[LogEntry]:
        for number, entry in enumerate(entries_of(lines)):
            taken.append(number)
            yield entry
        pytest.fail("read to the end")

    found = select(source(), where)
    assert taken == []
    assert next(found).message == "first"
    assert taken == [0, 1]


def test_a_line_comes_once_the_lines_before_it_are_decided() -> None:
    lines = [
        anr(0, "Reason: held"),  # may start an ANR report
        line(1, "first", tag="T", level="I", pid=700),
    ]
    taken: list[int] = []

    def source() -> Iterator[LogEntry]:
        for number, entry in enumerate(entries_of(lines)):
            taken.append(number)
            yield entry
        taken.append(-1)

    found = select(source(), Anr(report=True) | Tag("T"))
    assert next(found).message == "first"
    assert taken == [0, 1]  # not to the end: nothing was held back then
    assert list(found) == []
    assert taken == [0, 1, -1]


# --- the same as a dump ---------------------------------------------------------------


@pytest.mark.parametrize("where", CONDITIONS, ids=repr)
@pytest.mark.parametrize("source", ["recordings", "edges"])
def test_select_keeps_what_the_feeder_of_a_dump_keeps(
    where: Condition, source: str
) -> None:
    lines = recordings() if source == "recordings" else edges()
    expected = by_feeder(where, lines)
    got = raws(select(entries_of(lines), where))
    assert got == expected
    # The same entries with a serial, as a capture holds them.
    entries = [replace(e, serial="emu") for e in entries_of(lines)]
    assert raws(select(entries, where)) == expected


def test_the_edges_are_reached() -> None:
    lines = edges()
    got = [e.message for e in select(entries_of(lines), Anr(report=True))]
    # The chatty notice ends the first report; the marker is left out and
    # does not end the second.
    assert got == [
        "Reason: before the head",
        HEAD,
        "Reason: x",
        HEAD,
        "Reason: after the marker",
    ]
    got = [e.message for e in select(entries_of(lines), Tag("logprobe"))]
    assert got == ["not a marker"]
    got = [e.message for e in select(entries_of(lines), Crash(report=True))]
    assert got[:4] == [
        "*** *** *** *** *** *** *** *** *** *** *** *** *** *** *** ***",
        "Build fingerprint: x",
        "pid: 500, tid: 500, name: example.app  >>> com.example.app <<<",
        "backtrace:",
    ]
    assert got[4:] == [
        "FATAL EXCEPTION: main",
        "Process: com.example.app, PID: 600",
        "java.lang.RuntimeException",
    ]


@pytest.mark.parametrize("source", ["recordings", "edges"])
def test_select_keeps_what_a_dump_keeps(
    fake: FakeAdbServer, device: Device, tmp_path: Path, source: str
) -> None:
    lines = recordings() if source == "recordings" else edges()
    path = tmp_path / "log.txt"
    path.write_text(text_of(lines), encoding="utf-8")
    # The app is not installed: its Package part matches nothing in the dump,
    # as on entries read from a file.
    fake.oneoff[PM] = pm_list({OTHER: APP_A})
    for where in [*CONDITIONS, App(APP), App(APP) | Tag("T")]:
        script(fake, ("stdout", wire(lines)))
        expected = raws(device.dump(where))
        assert raws(select(read_file(path), where)) == expected, where


def test_the_entries_are_the_ones_given_unchanged() -> None:
    entries = entries_of(recordings())
    copies = [replace(e) for e in entries]
    found = list(select(entries, App(APP) | (Level >= "W")))
    ids = {id(e) for e in entries}
    assert found
    assert all(id(e) in ids for e in found)
    assert entries == copies
    assert all(e.package is None and e.owners is None for e in found)


def test_an_entry_given_twice_comes_twice() -> None:
    entries = entries_of(edges())
    twice = [*entries, *entries]
    where = Anr(report=True) | Tag("T")
    found = list(select(twice, where))
    assert raws(found) == by_feeder(where, [*edges(), *edges()])
    once = list(select(entries, where))
    assert found == [*once, *once]
    assert all(a is b for a, b in zip(found, [*once, *once], strict=True))


# --- entries of captures --------------------------------------------------------------


def test_package_terms_read_the_entries_own_package(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    lines = recordings()
    entries = [
        replace(e, serial="emu", package=APP if e.uid == 1000 else None)
        for e in entries_of(lines)
    ]
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path, serials=["emu"]) as writer:
        for entry in entries:
            writer.write(entry)
    capture = read_capture(path)
    with caplog.at_level(logging.WARNING):
        got = list(select(capture.entries, Package(APP)))
        reported = list(select(capture.entries, App(APP)))
    assert got == [e for e in entries if e.package == APP]
    assert set(raws(got)) < set(raws(reported))
    assert caplog.records == []


def test_package_terms_never_match_entries_from_a_file(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = tmp_path / "log.txt"
    path.write_text(text_of(recordings()), encoding="utf-8")
    where = Package(APP) | Anr(report=True)
    with caplog.at_level(logging.WARNING, "logprobe.conditions"):
        got = list(select(read_file(path), where))
        again = list(select(read_file(path), where))
    assert raws(got) == raws(again) == by_feeder(Anr(report=True), recordings())
    (record,) = caplog.records
    assert record.getMessage().startswith(f"{where!r} has a Package term")


# --- several devices ------------------------------------------------------------------


def interleaved(*groups: list[LogEntry]) -> list[LogEntry]:
    return [e for row in itertools.zip_longest(*groups) for e in row if e is not None]


@pytest.mark.parametrize("where", CONDITIONS, ids=repr)
def test_devices_are_judged_apart_and_the_order_is_kept(where: Condition) -> None:
    lines = [*edges(), *recordings()]
    a = [replace(e, serial="a") for e in entries_of(lines)]
    b = [replace(e, serial="b") for e in entries_of(list(reversed(edges())) + lines)]
    c = entries_of(edges()[3:])  # no serial
    mixed = interleaved(a, b, c)

    found = list(select(mixed, where))

    for group in (a, b, c):
        mine = [e for e in found if e.serial == group[0].serial]
        assert mine == list(select(group, where))
    place = {id(e): n for n, e in enumerate(mixed)}
    assert [place[id(e)] for e in found] == sorted(place[id(e)] for e in found)
    assert len({id(e) for e in found}) == len(found)


def test_a_held_line_of_one_device_holds_back_the_others() -> None:
    a = [replace(e, serial="a") for e in entries_of([anr(0, "Reason: r")])]
    b = [replace(e, serial="b") for e in entries_of([line(1, "b", tag="T")] * 2)]
    head = [replace(e, serial="a") for e in entries_of([anr(0, HEAD)])]
    mixed = [a[0], b[0], b[1], head[0]]
    taken: list[int] = []

    def source() -> Iterator[LogEntry]:
        for number, entry in enumerate(mixed):
            taken.append(number)
            yield entry

    found = select(source(), Anr(report=True) | Tag("T"))
    first = next(found)
    assert first is a[0]  # delivered with its head, before the lines of b
    assert taken == [0, 1, 2, 3]
    assert list(found) == [b[0], b[1], head[0]]


# --- the cap --------------------------------------------------------------------------


def long_report(seconds: float, count: int) -> list[str]:
    return [anr(seconds, HEAD), *(anr(seconds, f"line {n}") for n in range(count))]


def test_the_cap_applies_as_in_a_dump(caplog: pytest.LogCaptureFixture) -> None:
    lines = [*long_report(0, 2100), *long_report(1, 2100)]
    with caplog.at_level(logging.WARNING, "logprobe._reports"):
        got = raws(select(entries_of(lines), Anr(report=True)))
    (record,) = caplog.records
    assert record.getMessage().startswith(f"(no serial): an ANR {CUT}")
    assert len(got) == 4000
    assert got == by_feeder(Anr(report=True), lines)


def test_the_cap_warns_once_per_device(caplog: pytest.LogCaptureFixture) -> None:
    lines = long_report(0, 2001)
    a = [replace(e, serial="a") for e in entries_of(lines)]
    b = [replace(e, serial="b") for e in entries_of(lines)]
    with caplog.at_level(logging.WARNING, "logprobe._reports"):
        got = list(select(interleaved(a, b), Anr(report=True)))
    assert len(got) == 4000
    assert sorted(r.getMessage().split(":")[0] for r in caplog.records) == ["a", "b"]
    assert all(CUT in r.getMessage() for r in caplog.records)
    # Each select is a dump of its own: it warns again.
    with caplog.at_level(logging.WARNING, "logprobe._reports"):
        list(select(a, Anr(report=True)))
    assert len(caplog.records) == 3


def test_a_report_of_2000_lines_is_whole(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, "logprobe._reports"):
        got = list(select(entries_of(long_report(0, 1999)), Anr(report=True)))
    assert len(got) == 2000
    assert caplog.records == []
