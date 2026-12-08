"""``Crash(report=True)``: the lines of a crash report around its process line.

The recordings in ``tests/fixtures/device/api{24,36}/C07_crash_anr.json`` hold
what a device logged for a native crash (both levels) and a Java crash (API 36
only: Android 7.0 has no ``am crash``). The three buffers of each crash are
merged by time, as one ``logcat`` reading all of them prints them, and fed
through the `Feeder` (the dumps and the streams use it), through the fake adb
server to the blocking and the asyncio stream (the ``mode`` fixture) and to
``Device.dump`` and ``Device.adump``. Synthetic lines cover the edges: the
look-back limit, the ends of a report and the cap.
"""

from __future__ import annotations

import asyncio
import logging
import pickle
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    Anr,
    Condition,
    Crash,
    Device,
    Gap,
    LogEntry,
    Message,
    Package,
    Pid,
    Tag,
    _reports,
    _resume,
)
from logprobe._attribution import PackageAttributor, dump_judge
from logprobe._feed import Feeder, new_marker
from tests.device_facts import body, level_dir, load, step
from tests.fake_adb_server import FakeAdbServer, ShellScript
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_packages_support import APP_A, begin, pm_list
from tests.stream_support import attach, wait_until
from tests.test_stream_resume import run, shape, staying

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

APP = "com.android.settings"
SERIAL = "emu"
WATCHED = "com.example.a"
BASE = datetime(2026, 11, 16, 3, 0, 0, tzinfo=UTC)
NATIVE_HEAD = "pid: 4000, tid: 4000, name: example.app  >>> com.example.app <<<"
JAVA_HEAD = "Process: com.example.app, PID: 600"
CUT_WARNING = "crash report is longer than"


@pytest.fixture(autouse=True)
def quick(monkeypatch: pytest.MonkeyPatch) -> None:
    """Short reader ticks, so that a stop is noticed quickly."""
    patch_stream(monkeypatch, "TICK", 0.02)
    patch_astream(monkeypatch, "TICK", 0.02)


# --- the recordings -------------------------------------------------------------------


def merged(level: int, kind: str) -> list[str]:
    """The lines of one recorded crash, its three buffers merged by time.

    ``kind`` is ``native_crash`` or ``java_crash_am_crash``. Lines with the
    same time keep the order main, system, crash (a stable sort).
    """
    rec = load(level_dir(level), "C07")
    found: list[str] = []
    for buffer in ("main", "system", "crash"):
        found.extend(body(step(rec, f"{kind}_{buffer}")["stdout"]))
    return sorted(found, key=lambda line: line[:26])


def wire(lines: Iterable[str]) -> bytes:
    return "".join(f"{line}\n" for line in lines).encode()


def everything(lines: list[str]) -> list[LogEntry]:
    """Every entry of ``lines``, as a reader without a condition sees them."""
    found = fed(None, wire(lines))
    assert all(isinstance(item, LogEntry) for item in found)
    return [item for item in found if isinstance(item, LogEntry)]


def native_report(lines: list[str]) -> list[str]:
    """The messages of the native report: every DEBUG line at level F."""
    return [e.message for e in everything(lines) if (e.tag, e.level) == ("DEBUG", "F")]


def java_report(lines: list[str]) -> list[str]:
    """The messages of the Java report: every AndroidRuntime line at level E."""
    return [
        e.message
        for e in everything(lines)
        if (e.tag, e.level) == ("AndroidRuntime", "E")
    ]


# --- synthetic lines ------------------------------------------------------------------


def line(
    seconds: float,
    message: str,
    *,
    pid: int = 500,
    tid: int | None = None,
    tag: str = "DEBUG",
    level: str = "F",
    uid: int = 1000,
) -> str:
    """One line ``seconds`` after ``BASE`` in the live wire format."""
    moment = BASE + timedelta(seconds=seconds)
    clock = f"{moment:%Y-%m-%d %H:%M:%S}.{moment.microsecond:06d} +0000"
    thread = pid if tid is None else tid
    return f"{clock} {uid:5d} {pid:5d} {thread:5d} {level} {tag}: {message}"


def tombstone(count: int, *, first: float = 0.0, pid: int = 500) -> list[str]:
    """``count`` native report lines of ``pid``, 1 ms apart, without a banner."""
    return [line(first + n / 1000, f"n{n}", pid=pid) for n in range(count)]


def java(seconds: float, message: str, *, pid: int = 600) -> str:
    return line(seconds, message, pid=pid, tag="AndroidRuntime", level="E")


# --- feeding --------------------------------------------------------------------------


def items_of(chunks: Iterable[Any]) -> list[LogEntry | Gap]:
    found: list[LogEntry | Gap] = []
    for chunk in chunks:
        for segment in chunk.segments:
            if isinstance(segment, list):
                found.extend(segment)
            else:
                found.append(segment)
    return found


def fed(
    condition: Condition | None,
    *reads: bytes,
    feeder: Feeder | None = None,
    since: datetime | None = None,
) -> list[LogEntry | Gap]:
    """What a feeder hands on for ``reads``, each one network read, in order."""
    feeder = feeder or Feeder(SERIAL, condition=condition, since=since)
    found: list[LogEntry | Gap] = []
    for read in reads:
        found.extend(items_of(feeder.feed(read)))
    found.extend(items_of(feeder.finish()))
    return found


def messages(found: Iterable[LogEntry | Gap]) -> list[str]:
    return [
        item.message if isinstance(item, LogEntry) else f"gap/{item.cause}"
        for item in found
    ]


def assert_once_in_order(found: list[LogEntry | Gap], source: list[LogEntry]) -> None:
    """No entry is delivered twice, and the entries keep the order of ``source``."""
    raws = [item.raw for item in found if isinstance(item, LogEntry)]
    assert len(raws) == len(set(raws))
    position = {entry.raw: n for n, entry in enumerate(source)}
    assert [position[raw] for raw in raws] == sorted(position[raw] for raw in raws)


# --- the condition itself -------------------------------------------------------------


def test_report_must_be_a_bool() -> None:
    for wrong in (1, 0, "yes", None):
        with pytest.raises(TypeError, match="report must be a bool"):
            Crash(report=wrong)
    with pytest.raises(TypeError):
        Crash(APP, True)  # noqa: FBT003


def test_repr_equality_hash_and_json_include_report_only_when_true() -> None:
    plain = Crash(APP)
    assert Crash(APP, report=False) == plain
    assert hash(Crash(APP, report=False)) == hash(plain)
    assert repr(Crash(APP, report=False)) == "Crash(package='com.android.settings')"
    assert Crash(APP, report=False).to_json() == {"crash": {"package": APP}}
    assert Crash().to_json() == {"crash": {}}

    reporting = Crash(APP, report=True)
    assert reporting != plain
    assert reporting == Crash(package=APP, report=True)
    assert hash(reporting) == hash(Crash(package=APP, report=True))
    assert repr(reporting) == "Crash(package='com.android.settings', report=True)"
    assert repr(Crash(report=True)) == "Crash(report=True)"
    assert Crash(report=True).to_json() == {"crash": {"report": True}}
    assert reporting.to_json() == {"crash": {"package": APP, "report": True}}
    assert len({plain, reporting, Crash(report=True), Crash()}) == 4


def test_json_round_trip_and_its_errors() -> None:
    for condition in (
        Crash(report=True),
        Crash(APP, report=True) | Tag("x"),
        ~Crash(report=True),
    ):
        assert Condition.from_json(condition.to_json()) == condition
        assert pickle.loads(pickle.dumps(condition)) == condition  # noqa: S301
    assert Condition.from_json({"crash": {"report": False}}) == Crash()
    with pytest.raises(ValueError, match=r"\$\.crash\.report: expected true or false"):
        Condition.from_json({"crash": {"report": 1}})
    with pytest.raises(ValueError, match=r"\$\.anr\.report: unknown key"):
        Condition.from_json({"anr": {"report": True}})
    with pytest.raises(ValueError, match=r"\$\.crash\.extra: unknown key"):
        Condition.from_json({"crash": {"extra": True}})


def test_calling_the_condition_still_tests_one_line() -> None:
    entries = everything(merged(36, "native_crash"))
    picked = [e.message for e in entries if Crash(report=True)(e)]
    assert picked == [e.message for e in entries if Crash()(e)]
    assert len(picked) == 1


def test_fields_name_what_a_report_reads() -> None:
    assert Crash().fields() == {"tag", "level", "message"}
    assert Crash(report=True).fields() == {
        "tag",
        "level",
        "message",
        "logged_at",
        "pid",
        "tid",
    }


# --- report=False leaves every result as it was ---------------------------------------


@pytest.mark.parametrize(
    ("level", "kind"),
    [(24, "native_crash"), (36, "native_crash"), (36, "java_crash_am_crash")],
)
@pytest.mark.parametrize(
    "condition",
    [
        Crash(),
        Crash(report=False),
        Crash(APP),
        Crash(APP, report=False) | Tag("tombstoned"),
        Tag("DEBUG") & ~Crash(report=False),
    ],
    ids=repr,
)
def test_without_report_the_feeder_keeps_what_the_condition_matches(
    level: int, kind: str, condition: Condition
) -> None:
    lines = merged(level, kind)
    expected = [e.message for e in everything(lines) if condition(e)]
    assert messages(fed(condition, wire(lines))) == expected
    assert Feeder(SERIAL, condition=condition)._reports is None


def test_without_report_no_reader_keeps_report_state() -> None:
    for condition in (
        Crash(),
        Crash(APP) | Package(WATCHED),
        Tag("x") | Package(WATCHED),
    ):
        assert Feeder(SERIAL, condition=condition)._reports is None
        if condition._has_package():
            attributor = PackageAttributor(condition, serial=SERIAL)
            assert attributor._reports is None
    assert Feeder(SERIAL)._reports is None
    with_package = Crash(report=True) | Package(WATCHED)
    assert Feeder(SERIAL, condition=with_package)._reports is None  # deferred
    assert PackageAttributor(with_package, serial=SERIAL)._reports is not None


# --- whole reports from the recordings ------------------------------------------------


@pytest.mark.parametrize("level", [24, 36])
def test_a_native_report_is_complete_and_in_order(level: int) -> None:
    lines = merged(level, "native_crash")
    expected = native_report(lines)
    assert len(expected) == 30
    assert expected[0].startswith("*** *** ***")
    assert expected[1].startswith("Build fingerprint")

    found = fed(Crash(APP, report=True), wire(lines))

    assert messages(found) == expected
    assert_once_in_order(found, everything(lines))


def test_a_java_report_is_complete_and_in_order() -> None:
    lines = merged(36, "java_crash_am_crash")
    expected = java_report(lines)
    assert len(expected) == 13
    assert expected[:2] == [
        "FATAL EXCEPTION: main",
        "Process: com.android.settings, PID: 3706",
    ]

    found = fed(Crash(APP, report=True), wire(lines))

    # "Shutting down VM" (level D, 0.2 ms earlier) has another header.
    assert messages(found) == expected
    assert_once_in_order(found, everything(lines))


def test_api_24_logged_no_java_report() -> None:
    """The AndroidRuntime lines of 7.0's ``am`` are at level D: nothing to report."""
    lines = merged(24, "java_crash_am_crash")
    assert fed(Crash(report=True), wire(lines)) == []


@pytest.mark.parametrize("level", [24, 36])
def test_the_head_in_a_later_read_than_the_lines_before_it(level: int) -> None:
    lines = merged(level, "native_crash")
    head = next(
        n for n, text in enumerate(lines) if ">>> com.android.settings <<<" in text
    )
    feeder = Feeder(SERIAL, condition=Crash(report=True))

    assert items_of(feeder.feed(wire(lines[:head]))) == []
    found = items_of(feeder.feed(wire(lines[head:])))

    assert messages(found) == native_report(lines)


# --- look-back ------------------------------------------------------------------------


def test_look_back_reaches_at_most_20_lines() -> None:
    before = tombstone(25)
    lines = [*before, line(0.1, NATIVE_HEAD), line(0.2, "after")]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == [*[f"n{n}" for n in range(5, 25)], NATIVE_HEAD, "after"]


def test_look_back_stops_at_the_banner() -> None:
    lines = [
        line(0.0, "older line of the same crash_dump"),
        line(0.001, "*** *** *** *** ***"),
        line(0.002, "Build fingerprint: 'x'"),
        line(0.003, NATIVE_HEAD),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == [
        "*** *** *** *** ***",
        "Build fingerprint: 'x'",
        NATIVE_HEAD,
    ]


def test_look_back_stops_at_a_line_that_does_not_belong() -> None:
    lines = [
        line(0.0, "n0"),
        line(0.001, "other pid", pid=501),
        line(0.002, "n2"),
        line(0.003, "other level", level="E"),
        line(0.004, "n4"),
        line(0.005, NATIVE_HEAD),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == ["n4", NATIVE_HEAD]

    java_lines = [
        java(0.0, "earlier time"),
        line(0.1, "other header", pid=600, tid=601, tag="AndroidRuntime", level="E"),
        java(0.1, "FATAL EXCEPTION: main"),
        java(0.1, JAVA_HEAD),
    ]
    found = fed(Crash(report=True), wire(java_lines))
    assert messages(found) == ["FATAL EXCEPTION: main", JAVA_HEAD]


def test_look_back_does_not_cross_a_gap() -> None:
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    assert items_of(feeder.feed(wire(tombstone(3)))) == []
    feeder.begin_connection(_GapCheck())
    found = items_of(feeder.feed(wire([line(0.01, NATIVE_HEAD), line(0.02, "after")])))
    assert messages(found) == ["gap/released", NATIVE_HEAD, "after"]


def test_look_back_does_not_cross_the_start_marker() -> None:
    token = new_marker("start")
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    feeder.expect(token)
    lines = [
        *tombstone(3),
        line(0.004, token, tag="logprobe", level="I", pid=9),
        line(0.005, NATIVE_HEAD),
    ]
    found = [
        item
        for chunk in feeder.feed(wire(lines))
        for segment in chunk.segments
        for item in (segment if isinstance(segment, list) else [segment])
    ]
    assert [getattr(item, "message", "marker") for item in found] == [
        "marker",
        NATIVE_HEAD,
    ]


def test_lines_before_since_are_not_delivered() -> None:
    lines = [*tombstone(4), line(0.01, NATIVE_HEAD)]
    since = BASE + timedelta(seconds=0.002)
    found = fed(Crash(report=True), wire(lines), since=since)
    assert messages(found) == ["n2", "n3", NATIVE_HEAD]


# --- the end of a report --------------------------------------------------------------


def test_a_java_report_ends_at_another_header() -> None:
    lines = [
        java(0.1, "FATAL EXCEPTION: main"),
        java(0.1, JAVA_HEAD),
        java(0.1, "java.lang.RuntimeException: boom"),
        java(0.100001, "a microsecond later"),
        java(0.1, "the old header again"),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == [
        "FATAL EXCEPTION: main",
        JAVA_HEAD,
        "java.lang.RuntimeException: boom",
    ]


def test_a_native_report_ends_at_another_pid_or_tid() -> None:
    lines = [
        line(0.0, NATIVE_HEAD),
        line(0.001, "same"),
        line(0.002, "other tid", tid=501),
        line(0.003, "same pid again"),
    ]
    assert messages(fed(Crash(report=True), wire(lines))) == [NATIVE_HEAD, "same"]
    lines[2] = line(0.002, "other pid", pid=501)
    assert messages(fed(Crash(report=True), wire(lines))) == [NATIVE_HEAD, "same"]
    lines[2] = line(0.002, "other tag", tag="libc")
    assert messages(fed(Crash(report=True), wire(lines))) == [NATIVE_HEAD, "same"]


def test_a_native_report_ends_at_a_pause_of_2_seconds() -> None:
    lines = [
        line(0.0, NATIVE_HEAD),
        line(1.999999, "just under 2 s later"),
        line(3.999999, "2 s after that"),
        line(4.0, "after the end"),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == [NATIVE_HEAD, "just under 2 s later"]


def test_a_report_ends_at_a_gap() -> None:
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    first = items_of(feeder.feed(wire([line(0.0, NATIVE_HEAD), line(0.001, "a")])))
    assert messages(first) == [NATIVE_HEAD, "a"]
    feeder.begin_connection(_GapCheck())
    later = items_of(feeder.feed(wire([line(0.002, "b"), line(0.003, "c")])))
    assert messages(later) == ["gap/released"]


def test_a_report_ends_at_a_chatty_notice() -> None:
    lines = [
        line(0.0, NATIVE_HEAD),
        line(0.001, "a"),
        line(0.002, "uid=1000(system) expire 3 lines", tag="chatty", level="I"),
        line(0.003, "b"),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == [NATIVE_HEAD, "a", "gap/notice"]


def test_a_report_is_not_ended_by_a_divider_or_a_reconnect_without_a_gap() -> None:
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    first = items_of(
        feeder.feed(
            wire(
                [
                    line(0.0, NATIVE_HEAD),
                    "--------- beginning of crash",
                    line(0.001, "a"),
                ]
            )
        )
    )
    feeder.begin_connection()
    later = items_of(feeder.feed(wire([line(0.002, "b")])))
    assert messages(first + later) == [NATIVE_HEAD, "a", "b"]


class _GapCheck:
    """A resume check that ends at the first line with a gap."""

    finished = False

    def admit(self, _line: object, _logged_at: object) -> bool:
        self.finished = True
        return True

    def gap(self) -> Gap:
        return Gap(SERIAL, "ring_rotated", "released", datetime.now(UTC), None)

    def end(self) -> None:
        self.finished = True


# --- the cap --------------------------------------------------------------------------


def test_a_report_holds_at_most_2000_lines_and_warns_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    long_report = [java(0.5, JAVA_HEAD)] + [java(0.5, f"at {n}") for n in range(2100)]
    second = [java(0.7, JAVA_HEAD)] + [java(0.7, f"at {n}") for n in range(2100)]
    keep = Message.contains("at 2050")
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        found = fed(Crash(report=True) | keep, wire(long_report + second))
    got = messages(found)
    # 2,000 lines each, and the line the condition matches on its own.
    assert got == [
        JAVA_HEAD,
        *[f"at {n}" for n in range(1999)],
        "at 2050",
        JAVA_HEAD,
        *[f"at {n}" for n in range(1999)],
        "at 2050",
    ]
    warnings = [r for r in caplog.records if CUT_WARNING in r.getMessage()]
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING
    assert SERIAL in warnings[0].getMessage()
    assert _reports.REPORT_LINES == 2000


def test_a_report_of_exactly_2000_lines_does_not_warn(
    caplog: pytest.LogCaptureFixture,
) -> None:
    lines = [java(0.5, JAVA_HEAD)] + [java(0.5, f"at {n}") for n in range(1999)]
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        found = fed(Crash(report=True), wire(lines))
    assert len(found) == 2000
    assert not [r for r in caplog.records if CUT_WARNING in r.getMessage()]


# --- combinations ---------------------------------------------------------------------


def test_or_delivers_the_report_and_the_other_lines() -> None:
    lines = merged(36, "native_crash")
    entries = everything(lines)
    condition = Crash(report=True) | Tag("tombstoned")
    expected = [
        e.message
        for e in entries
        if e.tag == "tombstoned" or (e.tag, e.level) == ("DEBUG", "F")
    ]
    found = fed(condition, wire(lines))
    assert messages(found) == expected
    assert_once_in_order(found, entries)


def test_and_opens_reports_only_where_the_whole_condition_matched() -> None:
    lines = merged(36, "native_crash")
    crash_dump = everything(lines)[1].pid  # the crash handler's process
    assert messages(fed(Crash(report=True) & Pid(crash_dump), wire(lines))) == (
        native_report(lines)
    )
    assert fed(Crash(report=True) & Pid(crash_dump + 1), wire(lines)) == []
    assert fed(Crash("com.example.other", report=True), wire(lines)) == []


def test_report_lines_are_not_checked_against_the_other_side() -> None:
    """``& Message.contains("pid:")`` picks the head; its report follows whole."""
    lines = merged(36, "native_crash")
    found = fed(Crash(report=True) & Message.contains("pid:"), wire(lines))
    assert messages(found) == native_report(lines)


def test_only_the_report_terms_open_reports() -> None:
    lines = merged(36, "native_crash")
    # The other terms match the DEBUG lines one by one; no report opens.
    condition = (Tag("DEBUG") & ~Crash(report=True)) | Crash()
    assert messages(fed(condition, wire(lines))) == native_report(lines)
    assert messages(fed(Crash(), wire(lines))) == [
        f"pid: 3622, tid: 3622, name: ndroid.settings  >>> {APP} <<<"
    ]


def test_a_report_term_opens_reports_wherever_it_stands() -> None:
    """A head needs the whole condition and a report term to match the line,
    not the branch of the condition the report term stands in."""
    lines = merged(36, "native_crash")
    where = Crash() | (Crash(report=True) & Pid(1))
    assert messages(fed(where, wire(lines))) == native_report(lines)


def test_a_line_delivered_already_is_not_delivered_twice() -> None:
    lines = merged(36, "native_crash")
    entries = everything(lines)
    found = fed(Crash(report=True) | Tag("DEBUG"), wire(lines))
    assert messages(found) == native_report(lines)
    assert_once_in_order(found, entries)

    # Look-back stops at a line the condition delivered, so the lines before
    # it are not delivered after it.
    found = fed(Crash(report=True) | Message.contains("Revision"), wire(lines))
    assert messages(found) == native_report(lines)[2:]
    assert_once_in_order(found, entries)


def test_two_reports_in_a_row() -> None:
    lines = [
        *merged(36, "native_crash"),
        *merged(36, "java_crash_am_crash"),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == native_report(lines) + java_report(lines)


# --- with the package list ------------------------------------------------------------


def _segments(entries: list[LogEntry], *, gap_at: int | None = None) -> list[Any]:
    if gap_at is None:
        return [entries]
    gap = Gap(SERIAL, "ring_rotated", "released", datetime.now(UTC), None)
    return [entries[:gap_at], gap, entries[gap_at:]]


def test_the_attributor_adds_the_reports_too() -> None:
    lines = merged(36, "native_crash")
    entries = everything(lines)
    attributor = PackageAttributor(Crash(report=True) | Package(WATCHED), serial=SERIAL)
    give_list(attributor)
    head = next(n for n, e in enumerate(entries) if Crash()(e))

    out = attributor.judge([entries[:head]]) + attributor.judge([entries[head:]])

    delivered = [e for segment in out if isinstance(segment, list) for e in segment]
    assert messages(delivered) == native_report(lines)


def test_the_attributor_ends_a_report_at_a_gap() -> None:
    entries = everything([line(0.0, NATIVE_HEAD), line(0.001, "a"), line(0.002, "b")])
    attributor = PackageAttributor(Crash(report=True) | Package(WATCHED), serial=SERIAL)
    give_list(attributor)

    out = attributor.judge(_segments(entries, gap_at=2))

    assert [messages(s) if isinstance(s, list) else "gap" for s in out] == [
        [NATIVE_HEAD, "a"],
        "gap",
    ]


def test_the_dump_filter_adds_the_reports_with_their_package() -> None:
    lines = [
        java(0.1, "FATAL EXCEPTION: main"),
        java(0.1, JAVA_HEAD),
        java(0.1, "boom"),
        line(0.2, "after", tag="T", level="I"),
    ]
    entries = [replace_uid(e, APP_A) for e in everything(lines)]
    where = Crash(report=True) | (Package(WATCHED) & Tag("none"))
    keep, _ = dump_judge(where, {WATCHED: APP_A})
    kept = keep(entries[:1]) + keep(entries[1:])
    assert messages(kept) == ["FATAL EXCEPTION: main", JAVA_HEAD, "boom"]
    assert {e.package for e in kept} == {WATCHED}


def replace_uid(entry: LogEntry, uid: int) -> LogEntry:
    return replace(entry, uid=uid)


def give_list(attributor: PackageAttributor) -> None:
    """Take a list that names ``WATCHED`` under ``APP_A``."""
    job = attributor.list_started(0.0)
    job.take(0, f"package:{WATCHED} uid:{APP_A}\n".encode(), b"")
    attributor.list_done(job, 0.0)


# --- the streams, blocking and asyncio ------------------------------------------------


def start(
    server: FakeAdbServer, mode: Mode, where: Condition, data: bytes
) -> StreamLike:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", staying(("stdout", data)))
    return mode.device_stream(device, where).start()


@pytest.mark.parametrize(
    ("level", "kind"),
    [(24, "native_crash"), (36, "native_crash"), (36, "java_crash_am_crash")],
)
def test_a_stream_delivers_the_report_and_counts_it(
    server: FakeAdbServer, mode: Mode, level: int, kind: str
) -> None:
    lines = merged(level, kind)
    expected = native_report(lines) if kind == "native_crash" else java_report(lines)
    s = start(server, mode, Crash(APP, report=True), wire(lines))

    items, error = run(s, len(expected))

    assert error is None
    assert shape(items) == expected
    summary = s.summary.devices[0]
    assert (summary.lines, summary.entries, summary.delivered) == (
        len(lines),
        len(expected),
        len(expected),
    )


def test_a_stream_without_report_delivers_the_process_line_only(
    server: FakeAdbServer, mode: Mode
) -> None:
    lines = merged(36, "native_crash")
    s = start(server, mode, Crash(APP), wire(lines))
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == [
        f"pid: 3622, tid: 3622, name: ndroid.settings  >>> {APP} <<<"
    ]
    summary = s.summary.devices[0]
    assert (summary.entries, summary.delivered) == (1, 1)


def test_a_stream_finds_lines_of_an_earlier_read(
    server: FakeAdbServer, mode: Mode
) -> None:
    lines = merged(36, "native_crash")
    head = next(n for n, text in enumerate(lines) if f">>> {APP} <<<" in text)
    s = start(server, mode, Crash(report=True) | Tag("tombstoned"), wire(lines[:head]))
    wait_until(lambda: s.summary.devices[0].lines == head)

    server.inject(wire(lines[head:]), "a")
    expected = [
        e.message
        for e in everything(lines)
        if e.tag == "tombstoned" or (e.tag, e.level) == ("DEBUG", "F")
    ]
    items, error = run(s, len(expected))

    assert error is None
    assert shape(items) == expected
    summary = s.summary.devices[0]
    assert (summary.entries, summary.delivered) == (len(expected), len(expected))


def test_a_stream_with_a_package_term_delivers_the_report(
    server: FakeAdbServer, mode: Mode
) -> None:
    lines = merged(36, "native_crash")
    head = next(n for n, text in enumerate(lines) if f">>> {APP} <<<" in text)
    s = begin(
        server,
        mode,
        Crash(report=True) | Package(WATCHED),
        logcat=staying(("stdout", wire(lines[:head]))),
        uids={WATCHED: APP_A},
    )
    wait_until(lambda: s.summary.devices[0].lines == head)
    server.inject(wire(lines[head:]), "a")
    expected = native_report(lines)

    items, error = run(s, len(expected))

    assert error is None
    assert shape(items) == expected
    summary = s.summary.devices[0]
    assert (summary.entries, summary.delivered) == (len(expected), len(expected))


def test_a_stream_ends_a_report_at_a_reconnect_gap(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_resume, "backoff", lambda _failures: 0.01)
    (device,) = attach(server, "a")
    first = wire([line(0.0, NATIVE_HEAD), line(0.001, "a")])
    # The new connection does not replay the old lines: a ring_rotated gap.
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stdout", first), ("stderr", b"logcat: Unexpected EOF!\n")],
            exit_status=1,
        ),
        staying(("stdout", wire([line(0.5, "b"), line(0.6, "c", pid=777)]))),
    )
    s = mode.device_stream(
        device, Crash(report=True) | Pid(777), reconnect=60.0
    ).start()

    items, error = run(s, 4)

    assert error is None
    assert shape(items) == [NATIVE_HEAD, "a", "ring_rotated/released", "c"]


# --- the dumps, blocking and asyncio --------------------------------------------------


@pytest.fixture(params=["blocking", "async"])
def dump(request: pytest.FixtureRequest) -> Callable[..., list[LogEntry]]:
    if request.param == "blocking":
        return lambda device, *args, **kwargs: device.dump(*args, **kwargs)

    def adump(device: Device, *args: Any, **kwargs: Any) -> list[LogEntry]:  # noqa: ANN401
        async def scenario() -> list[LogEntry]:
            async with asyncio.timeout(10.0):
                return await device.adump(*args, **kwargs)

        return asyncio.run(scenario())

    return adump


def dump_device(server: FakeAdbServer, data: bytes) -> Device:
    server.add_device(SERIAL)
    server.features[SERIAL] = ["shell_v2"]
    server.add_sequence("logcat", ShellScript(steps=[("stdout", data)], exit_status=0))
    return Device(SERIAL, adb_server=server.address, start_server=False)


@pytest.mark.parametrize(
    "where",
    [Crash(APP, report=True), Crash(APP, report=True) | Package(WATCHED)],
    ids=repr,
)
def test_a_dump_delivers_the_reports(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]], where: Condition
) -> None:
    lines = [*merged(36, "native_crash"), *merged(36, "java_crash_am_crash")]
    server.oneoff["pm list packages -U"] = pm_list({WATCHED: APP_A})
    device = dump_device(server, wire(lines))

    got = dump(device, where)

    assert [e.message for e in got] == native_report(lines) + java_report(lines)
    assert all(e.serial == SERIAL for e in got)
    assert server.wait_idle()


def test_a_dump_without_report_is_unchanged(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]]
) -> None:
    lines = [*merged(36, "native_crash"), *merged(36, "java_crash_am_crash")]
    device = dump_device(server, wire(lines))
    got = dump(device, Crash(APP) | Anr())
    assert [e.message for e in got] == [
        f"pid: 3622, tid: 3622, name: ndroid.settings  >>> {APP} <<<",
        f"Process: {APP}, PID: 3706",
    ]


def test_max_entries_counts_report_lines(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]]
) -> None:
    lines = merged(36, "native_crash")
    device = dump_device(server, wire(lines))
    got = dump(device, Crash(report=True), max_entries=10)
    assert [e.message for e in got] == native_report(lines)[:10]
