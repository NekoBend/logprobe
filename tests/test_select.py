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
import random
from collections import deque
from dataclasses import fields, replace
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
    _dump,
    _reports,
    parse_lines,
    read_file,
    select,
)
from logprobe._feed import new_marker
from tests.capture_support import read_both
from tests.fake_adb_server import ShellScript, Wait
from tests.stream_packages_support import APP_A, pm_list
from tests.test_anr_report import anr
from tests.test_crash_report import fed, java, line, merged, wire
from tests.test_dump import device as device
from tests.test_dump import script
from tests.test_dump import streams as streams

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from logprobe._adb import ShellEvent
    from tests.fake_adb_server import FakeAdbServer, Step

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
    with pytest.raises(TypeError, match="unexpected keyword argument 'tag'"):
        select(entries, Tag("x"), tag="T")  # ty: ignore[unknown-argument]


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


# --- generated inputs -----------------------------------------------------------------

BANNER = "*** *** *** *** *** *** *** *** *** *** *** *** *** *** *** ***"
NAMES = ["com.example.app", "com.example.app:remote", "com.example.other"]
GENERATED = [
    Crash(report=True),
    Crash(report=True) | Pid(500),
    Crash(report=True) | Tag("libc"),
    Crash("com.example.app", report=True) | (Level >= "W"),
    Anr(report=True) | Tag("ActivityManager"),
    Crash(report=True) | Anr(report=True) | Message.contains("m3"),
    (Crash(report=True) | Anr(report=True)) & ~Pid(501),
    Crash("com.example.app", report=True) | Anr("com.example.app", report=True),
    Anr(report=True) & Tag("ActivityManager"),
    Crash(report=True) | Tag("System.err"),
]


def generated(seed: int) -> list[str]:  # noqa: PLR0912, PLR0915  (one recipe)
    """Random native, Java and ANR runs with other lines mixed in.

    The runs have heads or not, and their look-backs and reports hold lines
    of the same pid and tid with other tags and levels, lines of other
    pids, pauses, chatty notices and marker lines: everything a report's
    holding and ending depends on.
    """
    rnd = random.Random(seed)  # noqa: S311  (seeded test data)
    lines: list[str] = []
    moment = 0.0
    count = 0

    def at(gap: float | None = None) -> float:
        nonlocal moment
        moment += rnd.choice([0.0, 0.001, 0.002, 0.3, 2.5]) if gap is None else gap
        return moment

    def text() -> str:
        nonlocal count
        count += 1
        return f"m{count}"

    def other(pid: int, tid: int, seconds: float | None = None) -> None:
        """A line of the same pid and tid with another tag or level, or of
        another pid."""
        tag, level = rnd.choice(
            [("libc", "I"), ("DEBUG", "I"), ("DEBUG", "W"), ("System.err", "W")]
        )
        if rnd.random() < 0.2:
            pid, tid = pid + 1, tid + 1
        when = at() if seconds is None else seconds
        lines.append(line(when, text(), pid=pid, tid=tid, tag=tag, level=level))

    for _ in range(rnd.randint(1, 8)):
        kind = rnd.choice(["native", "java", "anr", "noise"])
        pid = rnd.choice([500, 501])
        tid = pid if rnd.random() < 0.8 else pid + 7
        if kind == "native":
            if rnd.random() < 0.6:
                lines.append(line(at(), BANNER, pid=pid, tid=tid))
            for _ in range(rnd.randint(0, 25)):
                if rnd.random() < 0.3:
                    other(pid, tid)
                else:
                    lines.append(line(at(), text(), pid=pid, tid=tid))
            if rnd.random() < 0.7:
                name = rnd.choice(NAMES)
                head = f"pid: {pid}, tid: {tid}, name: x  >>> {name} <<<"
                lines.append(line(at(), head, pid=pid, tid=tid))
            for _ in range(rnd.randint(0, 8)):
                if rnd.random() < 0.3:
                    other(pid, tid)
                else:
                    lines.append(line(at(), text(), pid=pid, tid=tid))
        elif kind in {"java", "anr"}:
            seconds = at(rnd.choice([0.001, 1.0]))
            tag = "AndroidRuntime" if kind == "java" else "ActivityManager"
            head = (
                f"Process: {rnd.choice(NAMES)}, PID: {pid}"
                if kind == "java"
                else f"ANR in {rnd.choice(NAMES)} (x/.Main)"
            )
            body = [text() for _ in range(rnd.randint(0, 12))]
            if rnd.random() < 0.7:
                body.insert(rnd.randint(0, len(body)), head)
            for message in body:
                if rnd.random() < 0.25:
                    # Same pid and tid, another tag; at the run's time or not.
                    other(pid, tid, rnd.choice([seconds, None]))
                if rnd.random() < 0.1:
                    # The same kind with another header.
                    lines.append(
                        line(at(), text(), pid=pid, tid=tid, tag=tag, level="E")
                    )
                lines.append(
                    line(seconds, message, pid=pid, tid=tid, tag=tag, level="E")
                )
        else:
            for _ in range(rnd.randint(1, 4)):
                choice = rnd.random()
                if choice < 0.15:
                    message = "uid=1000(system) expire 3 lines"
                    lines.append(line(at(), message, tag="chatty", level="I"))
                elif choice < 0.25:
                    lines.append(line(at(), new_marker("start"), tag="logprobe"))
                else:
                    other(pid, tid)
    return lines


@pytest.mark.parametrize("where", GENERATED, ids=repr)
def test_select_keeps_what_the_feeder_keeps_for_generated_inputs(
    where: Condition,
) -> None:
    for seed in range(300):
        lines = generated(seed)
        got = raws(select(entries_of(lines), where))
        assert got == by_feeder(where, lines), seed


@pytest.mark.parametrize("where", GENERATED[:4], ids=repr)
def test_select_keeps_what_a_dump_keeps_for_generated_inputs(
    fake: FakeAdbServer, device: Device, where: Condition
) -> None:
    for seed in range(1000, 1015):
        lines = generated(seed)
        script(fake, ("stdout", wire(lines)))
        assert raws(select(entries_of(lines), where)) == raws(device.dump(where)), seed


@pytest.mark.parametrize("where", GENERATED, ids=repr)
def test_generated_devices_are_judged_apart_in_order(where: Condition) -> None:
    for seed in range(2000, 2060):
        rnd = random.Random(seed)  # noqa: S311  (seeded test data)
        groups = {
            serial: [replace(e, serial=serial) for e in entries_of(generated(seed * k))]
            for k, serial in enumerate(["a", "b", "c"], start=1)
        }
        mixed: list[LogEntry] = []
        rows = {serial: list(group) for serial, group in groups.items()}
        while any(rows.values()):
            serial = rnd.choice([s for s, row in rows.items() if row])
            mixed.append(rows[serial].pop(0))

        found = list(select(mixed, where))

        place = {id(e): n for n, e in enumerate(mixed)}
        assert [place[id(e)] for e in found] == sorted(place[id(e)] for e in found)
        for serial, group in groups.items():
            mine = [e.raw for e in found if e.serial == serial]
            assert mine == by_feeder(where, [e.raw for e in group]), (seed, serial)


def test_a_native_head_reaches_back_over_an_unmatched_line_of_its_thread(
    fake: FakeAdbServer, device: Device
) -> None:
    lines = [
        line(0, BANNER),
        line(0.001, "an unmatched line", tag="libc", level="I"),
        line(0.002, "pid: 500, tid: 500, name: x  >>> com.example.app <<<"),
    ]
    script(fake, ("stdout", wire(lines)))
    expected = [lines[0], lines[2]]
    assert by_feeder(Crash(report=True), lines) == expected
    assert raws(device.dump(Crash(report=True))) == expected
    assert raws(select(entries_of(lines), Crash(report=True))) == expected


def tracked(found: Iterator[LogEntry]) -> int:
    """What a running `select` keeps per line: the lines waiting in its
    output queue, those in its state of each device, and those its reports
    hold back."""
    frame = found.gi_frame  # ty: ignore[missing-attribute]
    assert frame is not None
    state = frame.f_locals
    total = len(state["ready"])
    for unit in state["devices"].values():
        for name in type(unit).__slots__:
            value = getattr(unit, name)
            if isinstance(value, list | dict | deque):
                total += len(value)
        total += len(unit.reports._held) + len(unit.reports._waiting)
    return total


THREAD_LINES = 10_000


def test_at_the_end_held_lines_are_released_before_the_others_come() -> None:
    # Device a ends with a run of 1,999 unmatched ActivityManager lines that
    # may start an ANR report; device b's matched lines wait behind it.
    a = [
        replace(e, serial="a")
        for e in entries_of([anr(0, f"Reason: {n}") for n in range(1999)])
    ]
    b = [
        replace(e, serial="b")
        for e in entries_of([line(1 + n, f"b{n}", tag="T", pid=700) for n in range(5)])
    ]
    where = Anr(report=True) | Tag("T")
    found = select([*a, *b], where)
    first = next(found)
    assert first is b[0]
    state = found.gi_frame.f_locals  # ty: ignore[missing-attribute]
    held = [
        len(d.reports._held) + len(d.reports._waiting)
        for d in state["devices"].values()
    ]
    assert held == [0, 0]  # released at the end of the input, before b's lines
    assert [first, *found] == b
    assert raws(b) == by_feeder(where, raws(b))
    assert by_feeder(where, raws(a)) == []


def test_select_never_measures_the_bytes_of_a_line(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def measured(entry: LogEntry) -> int:
        pytest.fail(f"the bytes of {entry.message!r} were measured")

    lines = recordings()
    expected = by_feeder(Crash(report=True) | Anr(report=True), lines)
    monkeypatch.setattr(_reports, "_size", measured)
    found = raws(select(entries_of(lines), Crash(report=True) | Anr(report=True)))
    assert found == expected


def test_many_devices_keep_the_order_and_track_only_the_undecided() -> None:
    lines = edges()
    groups = [
        [replace(e, serial=f"s{n}") for e in entries_of(lines)] for n in range(200)
    ]
    mixed = interleaved(*groups)
    where = Anr(report=True) | Crash(report=True) | Tag("T")
    found = select(mixed, where)
    got: list[LogEntry] = []
    sizes: list[int] = []
    for entry in found:
        got.append(entry)
        state = found.gi_frame.f_locals  # ty: ignore[missing-attribute]
        sizes.append(len(state["undecided"]))
        assert set(state["undecided"]) == {
            serial
            for serial, unit in state["devices"].items()
            if unit.undecided_at is not None
        }
    place = {id(e): n for n, e in enumerate(mixed)}
    assert [place[id(e)] for e in got] == sorted(place[id(e)] for e in got)
    expected = by_feeder(where, lines)
    for group in groups:
        mine = [e.raw for e in got if e.serial == group[0].serial]
        assert mine == expected
    assert max(sizes) <= len(groups)
    assert sizes[-1] == 0


@pytest.mark.parametrize(
    ("where", "matched"),
    [(Crash(report=True) | Pid(500), True), (Crash(report=True), False)],
    ids=["all-matched", "none-matched"],
)
def test_lines_of_a_crash_thread_are_not_kept(
    where: Condition, *, matched: bool
) -> None:
    lines = [
        line(0, BANNER),
        *(line(0.001, f"l{n}", tag="libc", level="I") for n in range(THREAD_LINES)),
        line(0.002, "pid: 500, tid: 500, name: x  >>> com.example.app <<<"),
    ]
    taken: list[int] = []
    sizes: list[int] = []

    def source() -> Iterator[LogEntry]:
        for number, entry in enumerate(entries_of(lines)):
            taken.append(number)
            if number % 1000 == 999:
                sizes.append(tracked(found))
            yield entry

    found = select(source(), where)
    first = next(found)
    if matched:
        # Each matched line comes as soon as it is taken.
        assert first.message == BANNER
        assert taken == [0]
        assert next(found).message == "l0"
        assert taken == [0, 1]
    else:
        # The banner waits for its head; the libc lines are dropped.
        assert first.message == BANNER
        assert taken == list(range(len(lines)))
    rest = list(found)
    # Only the banner is held back (and the line being yielded, if any).
    assert len(sizes) == THREAD_LINES // 1000
    assert max(sizes) <= 3
    got = [first.raw, *(e.raw for e in rest)] if not matched else None
    expected = by_feeder(where, lines)
    if matched:
        assert len(rest) == len(lines) - 2
        assert [lines[0], lines[1], *(e.raw for e in rest)] == expected
    else:
        assert got == expected == [lines[0], lines[-1]]


def test_an_unmatched_line_holds_back_the_matched_ones_after_it() -> None:
    lines = [
        line(0, BANNER),  # unmatched: may start the report
        *(line(0.001, f"l{n}", tag="libc", level="I") for n in range(5)),
        line(0.002, "pid: 500, tid: 500, name: x  >>> com.example.app <<<"),
    ]
    taken: list[int] = []

    def source() -> Iterator[LogEntry]:
        for number, entry in enumerate(entries_of(lines)):
            taken.append(number)
            yield entry

    where = Crash(report=True) | Tag("libc")
    found = select(source(), where)
    assert next(found).message == BANNER  # delivered by the head
    assert taken == list(range(len(lines)))
    assert [lines[0], *raws(list(found))] == by_feeder(where, lines)


# --- one read, as a dump that reads its lines in one piece ----------------------------


class _SelfCopying(LogEntry):
    """An entry whose copy is itself."""

    __slots__ = ()

    def __copy__(self) -> _SelfCopying:
        return self


def test_an_entry_given_twice_is_told_apart_by_its_place() -> None:
    plain = entries_of([anr(0, "Reason: prelude"), anr(0, HEAD)])
    prelude, head = (
        _SelfCopying(**{f.name: getattr(e, f.name) for f in fields(LogEntry)})
        for e in plain
    )
    entries = [prelude, prelude, head]
    found = list(select(entries, Anr(report=True)))
    assert len(found) == 3
    assert all(a is b for a, b in zip(found, entries, strict=True))
    assert raws(found) == by_feeder(Anr(report=True), [e.raw for e in entries])


def test_the_parameters_may_be_given_by_keyword() -> None:
    entries = entries_of(edges())
    assert list(select(entries=entries, where=Tag("T"))) == [
        e for e in entries if e.tag == "T"
    ]


def test_select_is_a_dump_of_one_read_not_of_several(
    fake: FakeAdbServer, device: Device, monkeypatch: pytest.MonkeyPatch
) -> None:
    where = Anr(report=True) | Message.contains("picked")
    lines = [
        anr(0, "Reason: not matched on its own"),
        anr(0, "Reason: picked"),
        anr(0, HEAD),
    ]
    one = raws(select(entries_of(lines), where))
    assert one == lines
    assert by_feeder(where, lines) == lines
    # A dump whose output arrives in two reads, the head in the second,
    # delivers the matched line at the end of the first read and loses the
    # report line before it.
    split = [wire(lines[:2]), wire(lines[2:])]
    assert [e.raw for e in fed(where, *split) if isinstance(e, LogEntry)] == lines[1:]
    packets: list[Step] = [("stdout", part) for part in split]
    between = Wait("first read taken")
    take_all = _dump.Collector.take_all

    def then_go_on(self: _dump.Collector, events: list[ShellEvent]) -> None:
        take_all(self, events)
        fake.release(between.name)

    monkeypatch.setattr(_dump.Collector, "take_all", then_go_on)
    fake.add_sequence(
        "logcat",
        ShellScript(steps=[packets[0], between, packets[1]], exit_status=0),
        # Two packets that arrive together are one read.
        ShellScript(steps=packets, exit_status=0, coalesce=True),
    )
    assert raws(device.dump(where)) == lines[1:]
    assert raws(device.dump(where)) == lines


def test_a_last_line_without_a_line_feed_is_a_read_of_its_own_in_a_dump(
    fake: FakeAdbServer, device: Device
) -> None:
    where = Anr(report=True) | Message.contains("picked")
    lines = [
        anr(0, "Reason: not matched on its own"),
        anr(0, "Reason: picked"),
        anr(0, HEAD),
    ]
    assert raws(select(entries_of(lines), where)) == lines
    # Without its line feed, the head is completed only at the end of the
    # output, in a read of its own: the dump loses the line before the
    # matched one, as with a split read.
    data = wire(lines)[:-1]
    assert [e.raw for e in fed(where, data) if isinstance(e, LogEntry)] == lines[1:]
    script(fake, ("stdout", data))
    assert raws(device.dump(where)) == lines[1:]
    script(fake, ("stdout", wire(lines)))
    assert raws(device.dump(where)) == lines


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
    capture = read_both(path)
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
