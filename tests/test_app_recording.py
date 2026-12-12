"""``App`` on a recorded app: its own lines and the whole crash and ANR reports.

The recordings in ``tests/fixtures/device/api{24,36}/C13_app_crash_anr.json``
hold one ``logcat -d -b all`` dump each, taken after the preinstalled clock
app ``com.google.android.deskclock`` had an ANR, a native crash and (API 36
only) a Java crash, with the package lists of the same device. The lines are
a selection: the reports whole, the app's own lines around the events, other
lines about the events and a sample of unrelated lines from the same seconds.

The expected lines are found here with the line pattern of
``tests/device_facts.py``, not with the library: the app's lines by their uid
column, the ANR report and the Java report by their header, the native report
by the crash handler's pid and tid. They are checked against
``Device.dump`` and ``Device.adump`` through the fake adb server, the
blocking and the asyncio stream (the ``mode`` fixture) and `select`.

On API 24 the crash handler writes the native report under its own uid 1045,
which no package owns; on API 36 it writes it under the app's uid. On API 36
two ANRs are logged only as ``WindowManager`` lines, without an
``ActivityManager`` report, so ``Anr`` and ``App`` do not find them.
"""

from __future__ import annotations

import io
import logging
import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    Anr,
    App,
    Condition,
    Crash,
    Device,
    LogEntry,
    Or,
    Package,
    parse_lines,
    select,
)
from logprobe._attribution import parse_dumpsys_packages, parse_pm_list
from tests.device_facts import LEVELS, LIVE_LINE, body, level_dir, load, step
from tests.fake_adb_server import ShellScript
from tests.stream_support import attach
from tests.test_dump import device as device
from tests.test_dump import dump as dump
from tests.test_dump import script
from tests.test_dump import streams as streams
from tests.test_stream_resume import run, staying

if TYPE_CHECKING:
    from tests.fake_adb_server import FakeAdbServer
    from tests.stream_modes import Mode
    from tests.test_dump import Dump

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

PKG = "com.google.android.deskclock"
APP_UID = {24: 10064, 36: 10170}
NATIVE_WRITER_UID = {24: "1045", 36: "10170"}
PM = "pm list packages -U"
DUMPSYS = "dumpsys package packages"
SDK = "getprop ro.build.version.sdk"
OFFLINE = "has a Package term, but this entry has no serial and no package"
PM_LINE = re.compile(r"package:(\S+) uid:(\d+)")
DUMPSYS_HEAD = re.compile(r"  Package \[([^\]]+)\] \([0-9a-f]+\):")
DUMPSYS_UID = re.compile(r"    userId=(\d+)")


def explicit() -> Or:
    """The condition ``App(PKG)`` stands for."""
    return Or(Package(PKG), Crash(PKG, report=True), Anr(PKG, report=True))


def recording(level: int) -> dict[str, Any]:
    return load(level_dir(level), "C13")


def logcat(level: int) -> list[str]:
    """The kept output of the recorded ``logcat -d -b all``, dividers included."""
    return step(recording(level), "logcat_all")["stdout"]


def wire(lines: list[str]) -> bytes:
    return "".join(f"{line}\n" for line in lines).encode()


def raws(found: list[LogEntry]) -> list[str]:
    return [e.raw for e in found]


def attribution(found: list[LogEntry]) -> list[tuple[object, ...]]:
    return [(e.raw, e.package, e.owners, e.ownership) for e in found]


def text_entries(lines: list[str]) -> list[LogEntry]:
    """The entries of ``lines`` as `parse_lines` reads them (no serial)."""
    return list(parse_lines(io.StringIO("".join(f"{line}\n" for line in lines))))


def header(found: re.Match[str]) -> tuple[str, ...]:
    """Time to the microsecond, pid, tid, level and tag."""
    return tuple(found[k] for k in ("date", "time", "pid", "tid", "level", "tag"))


@dataclass(frozen=True)
class Kinds:
    """The recorded lines of one API level by kind, each in recorded order."""

    lines: list[str]  # every log line, without the dividers
    own: list[str]  # the lines of the app's uid
    anr: list[str]  # the ANR report: the header of the ANR in line
    anr_later: list[str]  # ActivityManager E lines of that pid and tid, later
    native: list[str]  # DEBUG F lines of the crash handler's pid and tid
    java: list[str]  # the Java report: the header of the Process: line
    windowmanager: list[str]  # the WindowManager "ANR in Window{" lines
    app: list[str]  # what App(PKG) delivers

    def reports(self, *names: str) -> list[str]:
        keep = {line for name in names for line in getattr(self, name)}
        return [line for line in self.lines if line in keep]


def kinds_of(level: int) -> Kinds:
    lines = body(logcat(level))
    parsed = [LIVE_LINE.match(line) for line in lines]
    assert all(parsed), [line for line, m in zip(lines, parsed, strict=True) if not m]
    found = [m for m in parsed if m is not None]

    (anr_head,) = [
        m
        for m in found
        if (m["tag"], m["level"]) == ("ActivityManager", "E")
        and m["msg"].startswith("ANR in ")
    ]
    (native_head,) = [
        m
        for m in found
        if (m["tag"], m["level"]) == ("DEBUG", "F") and "<<<" in m["msg"]
    ]
    java_heads = [
        m
        for m in found
        if (m["tag"], m["level"]) == ("AndroidRuntime", "E")
        and m["msg"].startswith("Process: ")
    ]
    assert len(java_heads) == (1 if level == 36 else 0)
    java = {header(m) for m in java_heads}
    writer = (native_head["pid"], native_head["tid"])
    uid = str(APP_UID[level])

    def is_anr_later(m: re.Match[str]) -> bool:
        same = header(m)[2:] == header(anr_head)[2:]
        return same and (m["date"], m["time"]) > (anr_head["date"], anr_head["time"])

    own = [m.string for m in found if m["uid"] == uid]
    anr = [m.string for m in found if header(m) == header(anr_head)]
    native = [
        m.string
        for m in found
        if (m["tag"], m["level"]) == ("DEBUG", "F") and (m["pid"], m["tid"]) == writer
    ]
    java_lines = [m.string for m in found if header(m) in java]
    reports = {*anr, *native, *java_lines}
    return Kinds(
        lines=lines,
        own=own,
        anr=anr,
        anr_later=[m.string for m in found if is_anr_later(m)],
        native=native,
        java=java_lines,
        windowmanager=[
            m.string
            for m in found
            if m["tag"] == "WindowManager" and m["msg"].startswith("ANR in Window{")
        ],
        app=[m.string for m in found if m["uid"] == uid or m.string in reports],
    )


def listed(level: int) -> dict[str, int]:
    """Package to uid, read from the recorded list with the patterns above."""
    rec = recording(level)
    if level == 36:
        return {
            m[1]: int(m[2])
            for line in step(rec, "pm_list_packages_U")["stdout"]
            if (m := PM_LINE.fullmatch(line))
        }
    names: dict[str, int] = {}
    lines = step(rec, "dumpsys_package_packages")["stdout"]
    for head, uid in zip(lines[::2], lines[1::2], strict=True):
        name, number = DUMPSYS_HEAD.fullmatch(head), DUMPSYS_UID.fullmatch(uid)
        assert name is not None
        assert number is not None
        names[name[1]] = int(number[1])
    return names


def give_lists(fake: FakeAdbServer, level: int, *, with_app: bool = True) -> None:
    """Answer the API level and the package lists as the recorded device did."""
    rec = recording(level)
    fake.answer(SDK, f"{level}\n".encode())
    pm = step(rec, "pm_list_packages_U")["stdout"]
    if level == 24:
        dumpsys = step(rec, "dumpsys_package_packages")["stdout"]
        if not with_app:
            at = dumpsys.index(next(x for x in dumpsys if f"[{PKG}]" in x))
            dumpsys = dumpsys[:at] + dumpsys[at + 2 :]
        fake.answer(DUMPSYS, wire(dumpsys))
    elif not with_app:
        pm = [line for line in pm if not line.startswith(f"package:{PKG} ")]
    fake.answer(PM, wire(pm))


# --- the recordings -------------------------------------------------------------------


@pytest.mark.parametrize("level", LEVELS)
def test_the_recording_holds_the_reports_the_facts_name(level: int) -> None:
    rec = recording(level)
    facts = rec["facts"]
    kinds = kinds_of(level)
    assert rec["device"] == {
        "ro.build.version.release": {24: "7.0", 36: "16"}[level],
        "ro.build.version.sdk": str(level),
    }
    assert facts["package"] == PKG
    assert facts["app_uid"] == APP_UID[level]

    anr = [LIVE_LINE.match(line) for line in kinds.anr]
    head = anr[0]
    assert head is not None
    expected_head = {
        24: f"ANR in {PKG}",
        36: f"ANR in {PKG} ({PKG}/com.android.deskclock.DeskClock)",
    }
    assert head["msg"] == expected_head[level]
    assert (head["uid"], head["level"], head["tag"]) == ("1000", "E", "ActivityManager")
    described = facts["anr_header"]
    assert (head["time"], int(head["pid"]), int(head["tid"])) == (
        described["time"],
        described["pid"],
        described["tid"],
    )
    assert (
        len(kinds.anr) == facts["kept_lines"]["anr_report"] == {24: 71, 36: 62}[level]
    )
    assert len(kinds.anr_later) == facts["kept_lines"].get("anr_report_other_record", 0)
    assert len(kinds.anr_later) == {24: 0, 36: 3}[level]

    native = [LIVE_LINE.match(line) for line in kinds.native]
    assert all(m is not None and m["uid"] == NATIVE_WRITER_UID[level] for m in native)
    assert (
        len(native) == facts["kept_lines"]["native_report"] == {24: 46, 36: 41}[level]
    )
    assert native[0] is not None
    assert native[0]["msg"].startswith("*** *** ***")
    assert facts["native_report_writer"]["uid"] == int(NATIVE_WRITER_UID[level])
    process = [m for m in native if m is not None and f">>> {PKG} <<<" in m["msg"]]
    assert [m["msg"].split(",")[0] for m in process] == [
        f"pid: {facts['pids']['native']}"
    ]
    # The native report is one run of lines: nothing else is logged between them.
    first = kinds.lines.index(kinds.native[0])
    assert kinds.lines[first : first + len(kinds.native)] == kinds.native

    if level == 36:
        java = [LIVE_LINE.match(line) for line in kinds.java]
        assert len(java) == facts["kept_lines"]["java_report"] == 13
        assert all(m is not None and m["uid"] == "10170" for m in java)
        assert [m["msg"] for m in java[:2] if m is not None] == [
            "FATAL EXCEPTION: main",
            f"Process: {PKG}, PID: {facts['pids']['java']}",
        ]
    else:
        assert kinds.java == []
        assert facts["java_header"] is None

    assert len(kinds.own) > 10
    assert len(kinds.windowmanager) == {24: 0, 36: 3}[level]


def test_two_api36_anrs_have_only_their_windowmanager_line() -> None:
    kinds = kinds_of(36)
    first, popup, after_java = kinds.windowmanager
    assert f"ANR in Window{{28325ac u0 {PKG}/" in first
    assert "ANR in Window{5b9506d u0 PopupWindow:cb59246}" in popup
    assert f"ANR in Window{{6358604 u0 {PKG}/" in after_java
    # The one ActivityManager ANR line comes between the first and the second.
    heads = [line for line in kinds.lines if " E ActivityManager: ANR in " in line]
    assert heads == kinds.anr[:1]
    order = kinds.lines.index
    assert order(first) < order(heads[0]) < order(popup) < order(after_java)
    assert order(kinds.java[-1]) < order(after_java)


@pytest.mark.parametrize("level", LEVELS)
def test_the_package_list_names_the_app_and_not_the_crash_handler(level: int) -> None:
    rec = recording(level)
    names = listed(level)
    if level == 24:
        # Android 7 does not know -U; the dumpsys list is used instead.
        assert step(rec, "pm_list_packages_U")["stdout"] == [
            "Error: Unknown option: -U"
        ]
        parsed = parse_dumpsys_packages(
            "\n".join(step(rec, "dumpsys_package_packages")["stdout"])
        )
    else:
        parsed = parse_pm_list("\n".join(step(rec, "pm_list_packages_U")["stdout"]))
    assert parsed == names
    assert names[PKG] == APP_UID[level]
    assert [name for name, uid in names.items() if uid == APP_UID[level]] == [PKG]
    assert 1045 not in names.values()
    assert len(system_owners(level)) == {24: 8, 36: 11}[level]


def system_owners(level: int) -> tuple[str, ...]:
    return tuple(sorted(name for name, uid in listed(level).items() if uid == 1000))


# --- the dumps ------------------------------------------------------------------------


@pytest.mark.parametrize("level", LEVELS)
def test_app_delivers_its_lines_and_the_whole_reports(
    fake: FakeAdbServer, device: Device, dump: Dump, level: int
) -> None:
    kinds = kinds_of(level)
    give_lists(fake, level)
    script(fake, ("stdout", wire(logcat(level))))
    script(fake, ("stdout", wire(logcat(level))))

    got = dump(device, App(PKG))
    expected = dump(device, explicit())

    assert raws(got) == kinds.app
    assert attribution(got) == attribution(expected)
    assert set(kinds.reports("anr", "native", "java")) <= set(raws(got))
    assert set(kinds.own) <= set(raws(got))
    # Nothing else: no other line of the ANR, no WindowManager line, and not
    # the ActivityManager lines of a later record of the same thread.
    others = (
        set(kinds.lines) - set(kinds.own) - set(kinds.reports("anr", "native", "java"))
    )
    assert not others & set(raws(got))
    assert not set(kinds.windowmanager + kinds.anr_later) & set(raws(got))


REPORT_TERMS = [
    (Anr(report=True), ("anr",)),
    (Anr(PKG, report=True), ("anr",)),
    (Crash(report=True), ("native", "java")),
    (Crash(PKG, report=True), ("native", "java")),
    (Anr(report=True) | Crash(report=True), ("anr", "native", "java")),
]


@pytest.mark.parametrize("level", LEVELS)
@pytest.mark.parametrize(("where", "names"), REPORT_TERMS, ids=repr)
def test_the_report_terms_alone_deliver_exactly_the_reports(
    fake: FakeAdbServer,
    device: Device,
    dump: Dump,
    level: int,
    where: Condition,
    names: tuple[str, ...],
) -> None:
    kinds = kinds_of(level)
    fake.answer(SDK, f"{level}\n".encode())
    script(fake, ("stdout", wire(logcat(level))))

    got = dump(device, where)

    assert raws(got) == kinds.reports(*names)
    assert not set(kinds.windowmanager + kinds.anr_later) & set(raws(got))
    # Without a Package term no list is read and no line gets a package.
    assert {(e.package, e.owners, e.ownership) for e in got} == {(None, None, None)}
    assert [r.command for r in fake.records if PM in r.command] == []


def test_the_windowmanager_only_anrs_are_found_by_no_term(
    fake: FakeAdbServer, device: Device, dump: Dump
) -> None:
    kinds = kinds_of(36)
    give_lists(fake, 36)
    _, *only = kinds.windowmanager
    for where in (App(PKG), Anr(report=True), Anr(PKG, report=True)):
        script(fake, ("stdout", wire(logcat(36))))
        got = raws(dump(device, where))
        assert not set(kinds.windowmanager) & set(got), where
        assert got.count(kinds.anr[0]) == 1
    # Read without a condition, the lines are entries with a serial: calling a
    # term on them tests the one line.
    script(fake, ("stdout", wire(logcat(36))))
    entries = dump(device)
    lines = [e for e in entries if e.raw in only]
    assert raws(lines) == only
    terms = [Anr(), Anr(PKG), Anr(report=True), Crash(), Crash(report=True), App(PKG)]
    for entry in lines:
        assert entry.tag == "WindowManager"
        assert [term(entry) for term in terms] == [False] * len(terms)
    # The one ANR any term finds is the one before them.
    (head,) = [e for e in entries if Anr()(e)]
    assert head.raw == kinds.anr[0]
    assert all(head.logged_at < e.logged_at for e in lines)


@pytest.mark.parametrize("level", LEVELS)
def test_the_reports_keep_the_package_of_their_writer(
    fake: FakeAdbServer, device: Device, dump: Dump, level: int
) -> None:
    kinds = kinds_of(level)
    give_lists(fake, level)
    script(fake, ("stdout", wire(logcat(level))))

    got = dump(device, App(PKG))

    def of(lines: list[str]) -> set[tuple[object, ...]]:
        keep = set(lines)
        return {(e.uid, e.package, e.owners, e.ownership) for e in got if e.raw in keep}

    app = (APP_UID[level], PKG, (PKG,), "listed")
    if level == 36:
        # The crash handler runs under the app's uid: its report is the app's.
        assert of(kinds.native) == {app}
        assert of(kinds.java) == {app}
    else:
        # Uid 1045 has no package: the report lines get none.
        assert of(kinds.native) == {(1045, None, (), "unknown")}
    # system_server's ANR report: the uid has many packages, none watched.
    assert of(kinds.anr) == {(1000, None, system_owners(level), "ambiguous")}
    assert of(kinds.own) == {app}


# --- the streams ----------------------------------------------------------------------


def last_second(level: int) -> int:
    """The device clock one minute after the last recorded line, as epoch seconds."""
    times = [entry.logged_at for entry in text_entries(logcat(level))]
    return int(max(t for t in times if t is not None).timestamp()) + 60


@pytest.mark.parametrize("level", LEVELS)
@pytest.mark.parametrize("clock", ["after", "before"])
def test_a_stream_delivers_what_the_dump_delivers(
    server: FakeAdbServer, mode: Mode, level: int, clock: str
) -> None:
    data = wire(logcat(level))
    give_lists(server, level)
    (other,) = attach(server, "d")
    server.add_sequence(
        "logcat", ShellScript(steps=[("stdout", data)], exit_status=0), serial="d"
    )
    expected = other.dump(App(PKG))
    assert raws(expected) == kinds_of(level).app

    # The stream reads the device clock before its first list. Read after the
    # recording, every line was logged before the list ended: "listed", as in
    # the dump. Read before the lines' time (a clock behind them), the lines
    # of one known package are "certain" instead.
    (device,) = attach(server, "a")
    seconds = last_second(level) if clock == "after" else last_second(level) - 86400
    server.answer("date +%s", b"%d\n" % seconds)
    server.add_sequence("logcat", staying(("stdout", data)))
    s = mode.device_stream(device, App(PKG)).start()
    items, error = run(s, len(expected))

    assert error is None
    entries = [e for e in items if isinstance(e, LogEntry)]
    assert entries == items
    if clock == "after":
        assert attribution(entries) == attribution(expected)
    else:
        assert attribution(entries) == [
            (raw, package, owners, "certain" if ownership == "listed" else ownership)
            for raw, package, owners, ownership in attribution(expected)
        ]
    summary = s.summary.devices[0]
    assert (summary.delivered, summary.reports_cut) == (len(expected), 0)


# --- select ---------------------------------------------------------------------------


@pytest.mark.parametrize("level", LEVELS)
def test_select_on_entries_with_the_dumps_packages_is_the_dump(
    fake: FakeAdbServer, device: Device, level: int
) -> None:
    lines = logcat(level)
    give_lists(fake, level)
    script(fake, ("stdout", wire(lines)))
    dumped = device.dump(App(PKG))
    # The parsed lines with the package a dump gives them: the app's by uid.
    entries = [
        replace(e, serial="emu", package=PKG if e.uid == APP_UID[level] else None)
        for e in text_entries(lines)
    ]
    got = list(select(entries, App(PKG)))
    assert raws(got) == raws(dumped) == kinds_of(level).app
    assert [e.package for e in got] == [e.package for e in dumped]
    assert raws(list(select(entries, explicit()))) == raws(got)
    assert all(any(e is x for x in entries) for e in got)


@pytest.mark.parametrize("level", LEVELS)
def test_select_on_parsed_lines_is_a_dump_with_the_app_not_installed(
    fake: FakeAdbServer,
    device: Device,
    caplog: pytest.LogCaptureFixture,
    level: int,
) -> None:
    lines = logcat(level)
    kinds = kinds_of(level)
    # The app is not in the list: its Package part matches nothing in the
    # dump, as on entries read from text.
    give_lists(fake, level, with_app=False)
    script(fake, ("stdout", wire(lines)))
    dumped = device.dump(App(PKG))
    with caplog.at_level(logging.WARNING):
        got = list(select(text_entries(lines), App(PKG)))
    assert raws(got) == raws(dumped) == kinds.reports("anr", "native", "java")
    warned = [r for r in caplog.records if OFFLINE in r.getMessage()]
    assert len(warned) == 1
    assert warned[0].getMessage().startswith(repr(App(PKG)))
