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
import inspect
import logging
import pickle
from bisect import bisect_right
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from itertools import accumulate
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    Anr,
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
    _aadb,
    _aoutbox,
    _astream,
    _outbox,
    _reports,
    _resume,
)
from logprobe._attribution import PackageAttributor, dump_judge
from logprobe._feed import CHUNK_ENTRIES, Feeder, new_marker
from logprobe._framing import MIN_MAX_LINE_BYTES, decode_line
from logprobe._stream.list_rules import _judge_read, _report_read
from tests.device_facts import body, level_dir, load, step
from tests.fake_adb_server import FakeAdbServer, ShellScript, Wait, packet
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_packages_support import APP_A, begin, pm_list
from tests.stream_skips_support import identity_taken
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
    """The entries are lines of ``source`` in its order, each line at most once.

    Lines are told apart by their place in ``source``, so two identical lines
    (the same text twice) may both be delivered.
    """
    raws = [item.raw for item in found if isinstance(item, LogEntry)]
    place = 0
    for raw in raws:
        while place < len(source) and source[place].raw != raw:
            place += 1
        assert place < len(source), f"{raw!r} is out of order or delivered twice"
        place += 1


# --- the condition itself -------------------------------------------------------------


def test_the_signature_names_package_and_report() -> None:
    assert str(inspect.signature(Crash)) == (
        "(package: 'str | None' = None, *, report: 'bool' = False) -> 'None'"
    )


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
    with pytest.raises(ValueError, match=r"\$\.anr\.extra: unknown key"):
        Condition.from_json({"anr": {"extra": True}})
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
        line(0.003, "same pid, other level", level="E"),
        line(0.004, "n4"),
        line(0.005, NATIVE_HEAD),
    ]
    found = fed(Crash(report=True), wire(lines))
    # The line of the same pid and tid at another level passes the run.
    assert messages(found) == ["n2", "n4", NATIVE_HEAD]
    lines[1] = line(0.001, "other tid", tid=501)
    assert messages(fed(Crash(report=True), wire(lines))) == ["n2", "n4", NATIVE_HEAD]
    # Matched on its own, it is delivered in its place.
    found = fed(Crash(report=True) | Message.contains("level"), wire(lines))
    assert messages(found) == ["n2", "same pid, other level", "n4", NATIVE_HEAD]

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


def test_a_line_before_since_still_ends_a_report() -> None:
    since = BASE + timedelta(seconds=1)
    lines = [
        line(1.0, NATIVE_HEAD),
        line(1.001, "frame 0"),
        line(0.5, "another process, before since", pid=777, tag="X", level="I"),
        line(1.002, "frame 1"),
    ]
    found = fed(Crash(report=True), wire(lines), since=since)
    assert messages(found) == [NATIVE_HEAD, "frame 0"]


def test_a_line_before_since_still_ends_a_report_with_a_package_term() -> None:
    since = BASE + timedelta(seconds=1)
    lines = [
        line(1.0, NATIVE_HEAD),
        line(1.001, "frame 0"),
        line(0.5, "another process, before since", pid=777, tag="X", level="I"),
        line(1.002, "frame 1"),
    ]
    where = Crash(report=True) | Package(WATCHED)
    feeder = Feeder(SERIAL, condition=where, since=since)
    (chunk,) = feeder.feed(wire(lines))
    assert [type(segment).__name__ for segment in chunk.segments] == [
        "list",
        "Excluded",
        "list",
    ]
    assert feeder.entries == 3
    attributor = PackageAttributor(where, serial=SERIAL)
    give_list(attributor)
    out = attributor.judge(chunk.segments)  # ty: ignore[invalid-argument-type]
    assert [messages(s) for s in out if isinstance(s, list)] == [
        [NATIVE_HEAD, "frame 0"]
    ]


def test_a_feeder_without_report_terms_makes_no_excluded_segments() -> None:
    since = BASE + timedelta(seconds=1)
    lines = [line(0.5, "early"), line(1.5, "late")]
    feeder = Feeder(SERIAL, condition=Crash() | Package(WATCHED), since=since)
    (chunk,) = feeder.feed(wire(lines))
    assert [messages(s) for s in chunk.segments if isinstance(s, list)] == [["late"]]
    assert len(chunk.segments) == 1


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


@pytest.mark.parametrize(
    ("tag", "level"), [("libc", "F"), ("DEBUG", "I"), ("crash_dump64", "I")]
)
def test_a_line_of_the_same_pid_and_tid_does_not_end_a_native_report(
    tag: str, level: str
) -> None:
    lines = [
        line(0.0, NATIVE_HEAD),
        line(0.001, "frame 0"),
        line(0.002, "the handler's own line", tag=tag, level=level),
        line(0.003, "frame 1"),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == [NATIVE_HEAD, "frame 0", "frame 1"]
    found = fed(Crash(report=True) | Tag(tag) & (Level == level), wire(lines))
    assert messages(found) == [
        NATIVE_HEAD,
        "frame 0",
        "the handler's own line",
        "frame 1",
    ]


def test_a_passing_line_does_not_count_toward_the_cap() -> None:
    lines = [line(0.0, NATIVE_HEAD)]
    for n in range(1999):
        lines.append(line(0.001, f"frame {n}"))
        lines.append(line(0.001, "passing", tag="libc"))
    lines.append(line(0.001, "over the cap"))
    found = messages(fed(Crash(report=True), wire(lines)))
    assert found == [NATIVE_HEAD, *[f"frame {n}" for n in range(1999)]]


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

    def gap_unfinished(self) -> Gap:
        return self.gap()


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


def test_a_java_run_reaches_back_further_than_20_lines() -> None:
    before = [java(0.1, f"line {n}") for n in range(21)]
    found = fed(Crash(report=True), wire([*before, java(0.1, JAVA_HEAD)]))
    assert messages(found) == [*[f"line {n}" for n in range(21)], JAVA_HEAD]


def test_a_java_run_longer_than_the_cap_is_cut_with_the_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    before = [java(0.1, f"line {n}") for n in range(2000)]
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        found = fed(Crash(report=True), wire([*before, java(0.1, JAVA_HEAD)]))
    assert messages(found) == [*[f"line {n}" for n in range(1, 2000)], JAVA_HEAD]
    assert len([r for r in caplog.records if CUT_WARNING in r.getMessage()]) == 1


def test_a_new_head_starts_a_new_report_after_a_cut_one() -> None:
    first = [java(0.5, JAVA_HEAD)] + [java(0.5, f"at {n}") for n in range(2100)]
    again = [java(0.5, JAVA_HEAD), java(0.5, "frame of the second")]
    found = messages(fed(Crash(report=True), wire(first + again)))
    assert found == [
        JAVA_HEAD,
        *[f"at {n}" for n in range(1999)],
        JAVA_HEAD,
        "frame of the second",
    ]


def test_a_cut_before_the_start_marker_does_not_use_up_the_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    token = new_marker("start")
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    feeder.expect(token)
    hidden = [java(0.1, JAVA_HEAD)] + [java(0.1, f"at {n}") for n in range(2100)]
    marker = line(0.2, token, tag="logprobe", level="I", pid=9)
    shown = [java(0.3, JAVA_HEAD)] + [java(0.3, f"at {n}") for n in range(2100)]
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        feeder.feed(wire([*hidden, marker]))
        assert not [r for r in caplog.records if CUT_WARNING in r.getMessage()]
        feeder.feed(wire(shown))
    assert len([r for r in caplog.records if CUT_WARNING in r.getMessage()]) == 1


# --- charges and chunks ---------------------------------------------------------------
#
# The rule (see logprobe._reports): a line's bytes run from its start to its
# line feed (a line longer than the limit: to the cut; its rest up to the line
# feed belongs to no line). A line's home is the read in which it is complete
# (its line feed arrives, or it is cut). The charges of a run add up to the
# bytes of the delivered lines, plus the bytes of the lines not delivered
# whose home queued something, plus the bytes outside lines that arrived in a
# read that queued something. No charge is negative.

LIMIT = MIN_MAX_LINE_BYTES  # the line limit of the feeders below


def expected_charge(
    reads: list[bytes], delivered: list[LogEntry], queued: list[bool]
) -> int:
    """What the rule above charges for ``reads`` (one connection)."""
    ends = list(accumulate(len(read) for read in reads))
    data = b"".join(reads)

    def read_of(index: int) -> int:
        return bisect_right(ends, index)

    lines: list[tuple[str, int, int]] = []  # text, bytes, home read
    loose = 0
    start = 0
    while (lf := data.find(b"\n", start)) >= 0:
        content = data[start:lf]
        if len(content) > LIMIT:
            text = decode_line(content[:LIMIT], cut=True)
            lines.append((text, LIMIT, read_of(start + LIMIT)))
            for index in range(start + LIMIT, lf + 1):
                loose += queued[read_of(index)]
        else:
            lines.append(
                (content.decode("utf-8", "replace"), lf + 1 - start, read_of(lf))
            )
        start = lf + 1
    shown: set[int] = set()
    place = 0
    for entry in delivered:
        while lines[place][0] != entry.raw:
            place += 1
        shown.add(place)
        place += 1
    return loose + sum(
        size
        for number, (_, size, home) in enumerate(lines)
        if number in shown or queued[home]
    )


def feeder_run(condition: Condition, reads: list[bytes]) -> tuple[list[LogEntry], int]:
    """Feed ``reads`` with a report term and no package term; check the rule."""
    feeder = Feeder(SERIAL, condition=condition, max_line_bytes=LIMIT)
    delivered: list[LogEntry] = []
    queued: list[bool] = []
    charged = 0
    for read in reads:
        chunks = feeder.feed(read)
        queued.append(bool(chunks))
        for chunk in chunks:
            assert chunk.charge >= 0
            charged += chunk.charge
            delivered.extend(e for e in items_of([chunk]) if isinstance(e, LogEntry))
    assert charged == expected_charge(reads, delivered, queued)
    return delivered, charged


def package_run(condition: Condition, reads: list[bytes]) -> tuple[list[LogEntry], int]:
    """`feeder_run` with a package term: the feeder, then the attributor."""
    feeder = Feeder(SERIAL, condition=condition, max_line_bytes=LIMIT)
    attributor = PackageAttributor(condition, serial=SERIAL)
    attributor.use_sizes(feeder.line_sizes)
    give_list(attributor)
    unit = SimpleNamespace(attributor=attributor, delivered=0)
    delivered: list[LogEntry] = []
    queued: list[bool] = []
    charged = 0
    for read in reads:
        judged: list[Any] = []
        incoming = 0
        for chunk in feeder.feed(read):
            incoming += chunk.charge
            judged.extend(_judge_read(unit, chunk.segments, None))  # ty: ignore[invalid-argument-type]
        parts = _report_read(unit, judged, incoming)  # ty: ignore[invalid-argument-type]
        queued.append(bool(parts))
        for segments, charge in parts:
            assert charge >= 0
            assert sum(len(s) for s in segments if isinstance(s, list)) <= CHUNK_ENTRIES
            charged += charge
            delivered.extend(e for s in segments if isinstance(s, list) for e in s)
    assert charged == expected_charge(reads, delivered, queued)
    return delivered, charged


def charge_input() -> bytes:
    """A native report with a matched prefix line, filler, a Java report with a
    line longer than the limit, and multibyte text."""
    native = merged(36, "native_crash")
    java_report = [
        java(5.0, "FATAL EXCEPTION: main"),
        java(5.0, "\tat a.B.c(B.java:1) " + "x" * (LIMIT + 50)),
        java(5.0, JAVA_HEAD),
        java(5.0, "\tat 日本語.Frame(Frame.java:2)"),
        line(5.1, "after", pid=7, tag="T", level="I"),
    ]
    return wire([*native, *java_report])


def cuts(data: bytes) -> list[int]:
    """Cut points around every line feed: before it, after it, inside the line."""
    points: set[int] = set()
    for lf in (i for i, byte in enumerate(data) if byte == 0x0A):
        points.update({lf, lf + 1, max(1, lf - 7)})
    return sorted(p for p in points if 0 < p < len(data))


REPORT_CONDITIONS = [
    Crash(report=True),
    Crash(report=True) | Message.contains("Revision"),
    Crash(APP, report=True) | Tag("T"),
]


@pytest.mark.parametrize("where", REPORT_CONDITIONS, ids=repr)
def test_the_charges_follow_the_lines_however_the_input_is_cut(
    where: Condition,
) -> None:
    data = charge_input()
    whole, _ = feeder_run(where, [data])
    package = where | Package(WATCHED)
    whole_package, _ = package_run(package, [data])
    # A line matched on its own in an earlier read than its head limits the
    # report (the documented limit), so only the other conditions deliver
    # the same however the input is cut.
    same = "Revision" not in repr(where)
    for cut in cuts(data):
        reads = [data[:cut], data[cut:]]
        delivered, _ = feeder_run(where, reads)
        delivered_package, _ = package_run(package, reads)
        if same:
            assert delivered == whole
            assert delivered_package == whole_package


@pytest.mark.parametrize("where", REPORT_CONDITIONS, ids=repr)
def test_the_charges_follow_the_lines_with_a_line_feed_alone(where: Condition) -> None:
    data = charge_input()
    whole, _ = feeder_run(where, [data])
    lfs = [i for i, byte in enumerate(data) if byte == 0x0A]
    same = "Revision" not in repr(where)
    for lf in lfs[::3]:
        reads = [r for r in (data[:lf], data[lf : lf + 1], data[lf + 1 :]) if r]
        delivered, _ = feeder_run(where, reads)
        package_run(where | Package(WATCHED), reads)
        if same:
            assert delivered == whole


def test_a_read_that_queues_nothing_is_charged_nothing() -> None:
    held = wire(tombstone(5))
    head = wire([line(0.1, NATIVE_HEAD)])
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    assert feeder.feed(held) == []  # held; their read queued nothing
    (chunk,) = feeder.feed(head)
    assert chunk.charge == len(held) + len(head)  # they come with the head
    dropped = Feeder(SERIAL, condition=Crash(report=True))
    assert dropped.feed(held) == []
    assert dropped.feed(wire([line(0.2, "other", pid=7, tag="T", level="I")])) == []


def test_held_lines_paid_by_their_read_are_not_charged_again() -> None:
    seen = wire([line(0.0, "seen", pid=7, tag="T", level="I")])
    held = wire(tombstone(5, first=0.01))
    head = wire([line(0.1, NATIVE_HEAD)])
    feeder = Feeder(SERIAL, condition=Crash(report=True) | Tag("T"))
    (first,) = feeder.feed(seen + held)
    (second,) = feeder.feed(head)
    assert (first.charge, second.charge) == (len(seen) + len(held), len(head))


def test_a_cut_line_is_charged_with_its_read() -> None:
    long_line = java(0.1, "x" * (LIMIT + 100)).encode()
    head = wire([java(0.1, JAVA_HEAD)])
    feeder = Feeder(SERIAL, condition=Crash(report=True), max_line_bytes=LIMIT)
    assert feeder.feed(wire([java(0.1, "FATAL EXCEPTION: main")]) + long_line) == []
    (chunk,) = feeder.feed(b"\n" + head)
    entries = [e for e in items_of([chunk]) if isinstance(e, LogEntry)]
    assert [e.truncated for e in entries] == [False, True, False]
    # The held lines come with the head: the first line, and the cut line's
    # bytes up to the cut. The rest of the cut line belongs to no line: its
    # bytes in the first read, which queued nothing, are charged to nothing,
    # its line feed with the second read.
    fatal = len(wire([java(0.1, "FATAL EXCEPTION: main")]))
    assert chunk.charge == fatal + LIMIT + 1 + len(head)


def test_the_package_path_charges_framed_bytes_of_undecodable_lines() -> None:
    seen = wire([line(0.0, "seen", pid=7, tag="T", level="I")])
    bad = line(0.001, "bad \udcff bytes").encode("utf-8", "surrogateescape") + b"\n"
    first = seen + bad + wire(tombstone(3, first=0.002))
    second = wire([line(0.1, NATIVE_HEAD)])
    where = Crash(report=True) | Tag("T") | Package(WATCHED)
    delivered, charged = package_run(where, [first, second])
    assert messages(delivered)[0] == "seen"
    assert len(delivered) == 6
    assert charged == len(first) + len(second)


def test_a_judged_read_is_split_into_chunks() -> None:
    lines = [*tombstone(20), line(0.1, NATIVE_HEAD)]
    lines += [line(0.2, f"t{n}", pid=7, tag="T", level="I") for n in range(2047)]
    data = wire(lines)
    delivered, charged = package_run(
        Crash(report=True) | Tag("T") | Package(WATCHED), [data]
    )
    assert len(delivered) == 2068
    assert charged == len(data)


@pytest.mark.parametrize("batch", [300, 8 * 1024], ids=["small batches", "8 KiB"])
def test_a_stream_charges_follow_the_lines(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    batch: int,
) -> None:
    """Through the fake adb server, the asyncio stream in small batches too:
    each network read is one read for the rule above."""
    patch_astream(monkeypatch, "_BATCH_BYTES", batch)
    events: list[tuple[str, Any]] = []
    feed = Feeder.feed

    def spy_feed(self: Feeder, out: bytes) -> Any:  # noqa: ANN401
        events.append(("read", bytes(out)))
        return feed(self, out)

    def spy(put: Any) -> Any:  # noqa: ANN401
        def recording(self, segments, charge, *args, **kwargs):
            events.append(
                ("put", (charge, any(isinstance(s, list | Gap) for s in segments)))
            )
            return put(self, segments, charge, *args, **kwargs)

        return recording

    monkeypatch.setattr(Feeder, "feed", spy_feed)
    monkeypatch.setattr(_outbox.Outbox, "put", spy(_outbox.Outbox.put))
    if mode.is_async:

        async def arecording(self, segments, charge, *args, **kwargs):
            events.append(
                ("put", (charge, any(isinstance(s, list | Gap) for s in segments)))
            )
            return await aput(self, segments, charge, *args, **kwargs)

        aput = _aoutbox.AsyncOutbox.put
        monkeypatch.setattr(_aoutbox.AsyncOutbox, "put", arecording)
    lines = merged(36, "native_crash")
    data = wire(lines)
    head = data.index(b">>> com.android.settings <<<")
    pieces = [data[: head - 300], data[head - 300 :]]
    s = start(
        server, mode, Crash(report=True) | Message.contains("Revision"), pieces[0]
    )
    wait_until(lambda: s.summary.devices[0].lines == pieces[0].count(b"\n"))
    wait_until(lambda: server.inject(pieces[1], "a") == 1)
    wait_until(lambda: s.summary.devices[0].lines == len(lines))
    s.stop()
    delivered = [item for item in s.items() if isinstance(item, LogEntry)]
    s.join(10)

    reads = [value for kind, value in events if kind == "read"]
    queued: list[bool] = []
    charges: list[int] = []
    for kind, value in events:
        if kind == "read":
            queued.append(False)
        elif kind == "put":
            charge, content = value
            charges.append(charge)
            if content:
                queued[-1] = True
    assert all(charge >= 0 for charge in charges)
    assert sum(charges) == expected_charge(reads, delivered, queued)


# --- one read, in parts ---------------------------------------------------------------


def test_the_chunks_of_one_read_hold_their_matched_lines_to_its_end() -> None:
    lines = merged(36, "native_crash")
    entries = everything(lines)
    where = Crash(report=True) | Message.contains("Revision") | Package(WATCHED)
    attributor = PackageAttributor(where, serial=SERIAL)
    give_list(attributor)
    head = next(n for n, e in enumerate(entries) if Crash()(e))

    first = attributor.judge([entries[: head - 2]])
    second = attributor.judge([entries[head - 2 :]])
    released = attributor.settle()

    assert first == []
    delivered = [e for s in second if isinstance(s, list) for e in s] + released
    assert messages(delivered) == native_report(lines)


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


def test_a_negated_report_term_still_opens_reports() -> None:
    """The rule: the whole condition matched the line, and a report term on its
    own matches it; the ``~`` above the term does not change that."""
    lines = merged(36, "native_crash")
    head = f"pid: 3622, tid: 3622, name: ndroid.settings  >>> {APP} <<<"
    assert messages(fed(Crash(), wire(lines))) == [head]
    where = Crash() | (~Crash(report=True) & Tag("X"))
    found = messages(fed(where, wire(lines)))
    # Only the report can bring the lines before and after the head.
    assert found == native_report(lines)
    assert found[0].startswith("*** *** ***")
    assert found[-1] != head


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

    # A line matched on its own in the run before the head is held with it,
    # so the whole report comes out, once and in order.
    found = fed(Crash(report=True) | Message.contains("Revision"), wire(lines))
    assert messages(found) == native_report(lines)
    assert len(found) == 30
    assert_once_in_order(found, entries)


def test_a_matched_line_is_not_held_past_its_read() -> None:
    """The documented limit: when the condition matched a report line on its
    own and the head comes in a later read, the lines before that matched
    line are not delivered."""
    lines = merged(36, "native_crash")
    revision = next(n for n, text in enumerate(lines) if "Revision:" in text)
    head = next(n for n, text in enumerate(lines) if f">>> {APP} <<<" in text)
    feeder = Feeder(SERIAL, condition=Crash(report=True) | Message.contains("Revision"))

    first = items_of(feeder.feed(wire(lines[:head])))
    later = items_of(feeder.feed(wire(lines[head:])))

    assert messages(first) == ["Revision: '0'"]  # not held past its read
    assert messages(later) == native_report(lines)[3:]
    assert revision < head


def test_identical_lines_are_each_delivered() -> None:
    lines = [
        java(0.1, "FATAL EXCEPTION: main"),
        java(0.1, JAVA_HEAD),
        java(0.1, "\tat a.B.c(B.java:1)"),
        java(0.1, "\tat a.B.c(B.java:1)"),
    ]
    found = fed(Crash(report=True), wire(lines))
    assert messages(found) == [
        "FATAL EXCEPTION: main",
        JAVA_HEAD,
        "\tat a.B.c(B.java:1)",
        "\tat a.B.c(B.java:1)",
    ]
    assert_once_in_order(found, everything(lines))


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


def test_held_lines_keep_the_package_they_were_judged_with() -> None:
    other = "com.example.b"
    uid = 12000
    prefix = [
        replace_uid(e, uid)
        for e in everything([java(0.1, "FATAL EXCEPTION: main"), java(0.1, "x")])
    ]
    head = [replace_uid(e, uid) for e in everything([java(0.1, JAVA_HEAD)])]
    where = Crash(report=True) | (Package(WATCHED, other) & Tag("none"))
    attributor = PackageAttributor(where, serial=SERIAL)
    give_list(attributor, {WATCHED: uid})

    assert attributor.judge([prefix]) == []
    give_list(attributor, {other: uid}, now=40.0)
    out = attributor.judge([head])

    delivered = [e for segment in out if isinstance(segment, list) for e in segment]
    assert messages(delivered) == ["FATAL EXCEPTION: main", "x", JAVA_HEAD]
    assert [e.package for e in delivered[:2]] == [WATCHED, WATCHED]


def replace_uid(entry: LogEntry, uid: int) -> LogEntry:
    return replace(entry, uid=uid)


def give_list(
    attributor: PackageAttributor,
    uids: dict[str, int] | None = None,
    now: float = 0.0,
) -> None:
    """Take a list that names ``uids`` (``WATCHED`` under ``APP_A``)."""
    listed = {WATCHED: APP_A} if uids is None else uids
    text = "".join(f"package:{name} uid:{uid}\n" for name, uid in listed.items())
    job = attributor.list_started(now)
    job.take(0, text.encode(), b"")
    attributor.list_done(job, now)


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
    # The connection reaches its live wait a moment after sending the first
    # part; a line injected before that would be lost.
    wait_until(lambda: server.inject(wire(lines[head:]), "a") == 1)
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
    wait_until(lambda: server.inject(wire(lines[head:]), "a") == 1)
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


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
def test_a_dump_keeps_the_prefix_first_across_a_line_before_since(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]], extra: Condition | None
) -> None:
    since = BASE + timedelta(seconds=1)
    lines = [
        line(1.0, "*** *** *** *** ***"),
        line(1.001, "Build fingerprint: 'x'"),
        line(0.5, "the handler's line from before since", tag="libc"),
        line(1.002, NATIVE_HEAD),
    ]
    where = Crash(report=True) | Message.contains("Build")
    if extra is not None:
        where = where | extra
        server.oneoff["pm list packages -U"] = pm_list({WATCHED: APP_A})
    device = dump_device(server, wire(lines))

    got = dump(device, where, since=since, max_entries=1)

    assert [e.message for e in got] == ["*** *** *** *** ***"]


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
def test_a_dump_ends_a_native_report_at_a_chatty_gap(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]], extra: Condition | None
) -> None:
    lines = [
        line(0.0, NATIVE_HEAD),
        line(0.001, "frame 0"),
        # The notice has the handler's pid and tid: it would pass the report.
        line(0.002, "uid=1000(system) expire 3 lines", tag="chatty", level="I"),
        line(0.003, "frame 1"),
    ]
    where = Crash(report=True)
    if extra is not None:
        where = where | extra
        server.oneoff["pm list packages -U"] = pm_list({WATCHED: APP_A})
    device = dump_device(server, wire(lines))

    got = dump(device, where)

    assert [e.message for e in got] == [NATIVE_HEAD, "frame 0"]


# --- the count of cut reports ---------------------------------------------------------


def long_java_report(seconds: float, frames: int) -> list[str]:
    return [java(seconds, JAVA_HEAD)] + [
        java(seconds, f"at {n}") for n in range(frames)
    ]


def test_the_feeder_counts_each_cut_report_once() -> None:
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    lines = [
        *long_java_report(0.5, 2100),
        *long_java_report(0.6, 1999),  # exactly 2,000 lines: not cut
        *long_java_report(0.7, 2500),
    ]
    for read in [wire(lines[:1500]), wire(lines[1500:])]:
        feeder.feed(read)
    assert feeder.reports_cut == 2


def test_a_java_run_cut_before_its_head_counts() -> None:
    before = [java(0.1, f"line {n}") for n in range(2000)]
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    feeder.feed(wire([*before, java(0.1, JAVA_HEAD), java(0.1, "after")]))
    assert feeder.reports_cut == 1


def test_a_cut_before_the_start_marker_is_not_counted() -> None:
    token = new_marker("start")
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    feeder.expect(token)
    feeder.feed(
        wire(
            [
                *long_java_report(0.1, 2100),
                line(0.2, token, tag="logprobe", level="I", pid=9),
            ]
        )
    )
    assert feeder.reports_cut == 0
    feeder.feed(wire(long_java_report(0.3, 2100)))
    assert feeder.reports_cut == 1


def test_without_a_report_term_nothing_is_counted() -> None:
    feeder = Feeder(SERIAL, condition=Crash() | Tag("AndroidRuntime"))
    feeder.feed(wire(long_java_report(0.5, 2100)))
    assert feeder.reports_cut == 0


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
def test_a_stream_summary_counts_cut_reports(
    server: FakeAdbServer, mode: Mode, extra: Condition | None
) -> None:
    where: Condition = Crash(report=True)
    if extra is not None:
        where = where | extra
        server.answer("date +%s", b"1700000000\n")
        server.answer(
            "pm list packages -U", f"package:{WATCHED} uid:{APP_A}\n".encode()
        )
    data = wire(
        [*long_java_report(0.5, 2100), line(0.6, "end", pid=7, tag="T", level="I")]
    )
    s = start(server, mode, where, data)
    wait_until(lambda: s.summary.devices[0].lines == 2102)
    s.stop()
    delivered = [item for item in s.items() if isinstance(item, LogEntry)]
    summary = s.join(10).devices[0]

    assert len(delivered) == 2000
    assert summary.reports_cut == 1
    assert summary.complete  # the cap is the condition's choice, not a loss
    assert summary.to_dict()["reports_cut"] == 1


def test_a_stream_without_cut_reports_counts_zero(
    server: FakeAdbServer, mode: Mode
) -> None:
    lines = merged(36, "native_crash")
    s = start(server, mode, Crash(report=True), wire(lines))
    _, error = run(s, len(native_report(lines)))
    assert error is None
    assert s.summary.devices[0].reports_cut == 0


def long_anr_report(seconds: float, lines: int) -> list[str]:
    """An ANR report: the ``ANR in`` line and ``lines`` more of its header."""
    return [
        line(seconds, text, pid=650, tag="ActivityManager", level="E")
        for text in ["ANR in com.example.app (com.example.app/.Main)"]
        + [f"line {n}" for n in range(lines)]
    ]


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
@pytest.mark.parametrize("asynchronous", [False, True], ids=["snapshot", "asnapshot"])
@pytest.mark.parametrize("kind", ["crash", "anr"])
def test_a_snapshot_counts_cut_reports(
    server: FakeAdbServer,
    extra: Condition | None,
    asynchronous: bool,  # noqa: FBT001
    kind: str,
) -> None:
    where: Condition = Crash(report=True) if kind == "crash" else Anr(report=True)
    report = long_java_report if kind == "crash" else long_anr_report
    if extra is not None:
        where = where | extra
        server.oneoff["pm list packages -U"] = pm_list({WATCHED: APP_A})
    device = dump_device(server, wire([*report(0.5, 2100), *report(0.6, 10)]))
    if asynchronous:
        result = asyncio.run(device.asnapshot(where))
    else:
        result = device.snapshot(where)
    assert len(result.entries) == 2000 + 11
    assert result.reports_cut == 1
    assert result.complete
    assert result.to_dict()["reports_cut"] == 1


# --- the counts of a stream stopped in the middle of a read ---------------------------


@pytest.mark.parametrize(
    "where",
    [Crash(report=True) | Tag("T"), Tag("T", "DEBUG")],
    ids=["report", "plain"],
)
def test_a_stop_between_batches_of_a_read_still_delivers_what_it_counted(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    where: Condition,
) -> None:
    """The asyncio stream takes a stop between two batches of one network read;
    the summary counts the whole read, and the whole read is delivered, with
    and without a report term (so `entries` never runs ahead of `delivered`
    after a stop).

    The logcat output reaches the reader as one network read whatever TCP
    does (the decoder gets it only once all of it is there), one packet per
    line, so the batches of 300 bytes fall at known places.
    """
    if not mode.is_async:
        pytest.skip("only the asyncio stream splits a network read")
    patch_astream(monkeypatch, "_BATCH_BYTES", 300)
    gather = _astream.gather
    stopped: list[bool] = []

    async def hooked(stream: Any, limit: float | None) -> Any:  # noqa: ANN401
        batch = await gather(stream, limit)
        if batch.out and identity_taken() and not stopped:
            stopped.append(stream.decoded() > 0)  # more of the read follows
            s.stop()
        return batch

    patch_astream(monkeypatch, "gather", hooked)
    lines = [
        *[line(n / 1000, f"filler {n}", pid=7, tag="T", level="I") for n in range(40)],
        *merged(36, "native_crash"),
    ]
    steps = [("stdout", f"{text}\n".encode()) for text in lines]
    whole = sum(len(packet(1, data)) for _, data in steps)
    held = bytearray()
    collect = _aadb.collect_parts

    def in_one_read(decoder: Any, chunk: bytes, pending: Any) -> Any:  # noqa: ANN401
        if not identity_taken():  # it comes on its own, before the output
            return collect(decoder, chunk, pending)
        held.extend(chunk)
        if len(held) < whole:
            return None, None  # nothing decoded until the whole output is in
        data = bytes(held)
        held.clear()
        return collect(decoder, data, pending)

    monkeypatch.setattr(_aadb, "collect_parts", in_one_read)
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        ShellScript(steps=[*steps, Wait("end", live=True)], coalesce=True),  # ty: ignore[invalid-argument-type]
    )
    s = mode.device_stream(device, where)  # bound before the reader can run
    s.start()
    delivered = [item for item in s.items() if isinstance(item, LogEntry)]
    summary = s.join(10).devices[0]

    assert stopped == [True]
    entries = everything(lines)
    if "Crash" in repr(where):  # the report: every DEBUG line at level F too
        expected = [
            e for e in entries if where(e) or (e.tag, e.level) == ("DEBUG", "F")
        ]
    else:
        expected = [e for e in entries if where(e)]
    assert [e.message for e in delivered] == [e.message for e in expected]
    assert summary.lines == len(lines)
    assert summary.entries == summary.delivered == len(delivered)


def run_two_reads(where: Condition, reads: list[bytes]) -> tuple[list[str], int]:
    """Through the feeder, or with a package term the feeder and the attributor
    as a stream runs them: the messages delivered and the reports counted."""
    feeder = Feeder(SERIAL, condition=where)
    if not feeder.deferred:
        found = [item for read in reads for item in items_of(feeder.feed(read))]
        return messages(found), feeder.reports_cut
    attributor = PackageAttributor(where, serial=SERIAL)
    attributor.use_sizes(feeder.line_sizes)
    give_list(attributor)
    unit = SimpleNamespace(attributor=attributor, delivered=0)
    delivered: list[str] = []
    for read in reads:
        judged: list[Any] = []
        incoming = 0
        for chunk in feeder.feed(read):
            incoming += chunk.charge
            judged.extend(_judge_read(unit, chunk.segments, None))  # ty: ignore[invalid-argument-type]
        for segments, _ in _report_read(unit, judged, incoming):  # ty: ignore[invalid-argument-type]
            delivered.extend(
                messages(e for s in segments if isinstance(s, list) for e in s)
            )
    return delivered, attributor.reports_cut


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
def test_a_cut_only_in_lines_a_read_end_left_out_is_not_counted(
    monkeypatch: pytest.MonkeyPatch, extra: Condition | None
) -> None:
    """2,000 lines of a Java run, then one the condition matches on its own,
    then the head in the next read: the read end leaves out the lines before
    the matched one, so the cap changes nothing and counts nothing."""
    where: Condition = Crash(report=True) | Message.contains("independent")
    if extra is not None:
        where = where | extra
    first = wire(
        [*[java(0.1, f"at {n}") for n in range(2000)], java(0.1, "independent")]
    )
    second = wire([java(0.1, JAVA_HEAD), java(0.1, "after")])
    capped = run_two_reads(where, [first, second])
    monkeypatch.setattr(_reports, "REPORT_LINES", 4000)
    roomy = run_two_reads(where, [first, second])

    assert capped[0] == roomy[0] == ["independent", JAVA_HEAD, "after"]
    assert (capped[1], roomy[1]) == (0, 0)


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
def test_a_cut_before_a_matched_line_the_cap_took_is_not_counted(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    extra: Condition | None,
) -> None:
    """One unmatched line, one the condition matches on its own, 1,999 frames,
    then the head in the next read: the cap takes the first two lines, the
    matched one is delivered at once, and the read end would have left out
    the line before it anyway, so the cap changes nothing and counts
    nothing."""
    where: Condition = Crash(report=True) | Message.contains("independent")
    if extra is not None:
        where = where | extra
    first = wire(
        [
            java(0.1, "unmatched"),
            java(0.1, "independent"),
            *[java(0.1, f"at {n}") for n in range(1999)],
        ]
    )
    second = wire([java(0.1, JAVA_HEAD)])  # the report: 1,999 frames and the head
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        capped = run_two_reads(where, [first, second])
    monkeypatch.setattr(_reports, "REPORT_LINES", 4000)
    roomy = run_two_reads(where, [first, second])

    assert capped[0] == roomy[0]
    assert capped[0][:2] == ["independent", "at 0"]
    assert (capped[1], roomy[1]) == (0, 0)
    assert not [r for r in caplog.records if CUT_WARNING in r.getMessage()]


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
def test_a_cut_before_a_matched_line_counts_when_the_head_is_in_the_same_read(
    monkeypatch: pytest.MonkeyPatch, extra: Condition | None
) -> None:
    """The same lines in one read: now the report would have had the first
    line, and the cap left it out."""
    where: Condition = Crash(report=True) | Message.contains("independent")
    if extra is not None:
        where = where | extra
    data = wire(
        [
            java(0.1, "unmatched"),
            java(0.1, "independent"),
            *[java(0.1, f"at {n}") for n in range(1999)],
            java(0.1, JAVA_HEAD),
        ]
    )
    capped = run_two_reads(where, [data])
    monkeypatch.setattr(_reports, "REPORT_LINES", 4000)
    roomy = run_two_reads(where, [data])

    assert roomy[0][0] == "unmatched"
    assert "unmatched" not in capped[0]
    assert (capped[1], roomy[1]) == (1, 0)


@pytest.mark.parametrize("extra", [None, Package(WATCHED)], ids=["plain", "package"])
@pytest.mark.parametrize("asynchronous", [False, True], ids=["snapshot", "asnapshot"])
def test_a_snapshot_that_stops_early_still_counts_the_cuts_of_its_last_read(
    server: FakeAdbServer,
    extra: Condition | None,
    asynchronous: bool,  # noqa: FBT001
) -> None:
    """``keep="oldest"`` with ``max_entries=1``: the dump stops after the read
    that fills the list, but that read is judged to its end, with a package
    term too, so a cut report in it counts.

    The blocking snapshot takes the output as one read (one packet, more
    than one chunk of 2,048 entries). The asyncio snapshot reads in batches
    of about 8 KiB and stops after the batch with the head, before the
    report's end: no cut in what it read, with or without the package term.
    """
    where: Condition = Crash(report=True)
    if extra is not None:
        where = where | extra  # a package term that matches nothing here
        server.oneoff["pm list packages -U"] = pm_list({WATCHED: APP_A})
    unrelated = [line(n / 1000, f"u{n}", pid=7, tag="T", level="I") for n in range(48)]
    report = long_java_report(0.5, 2000)  # 2,001 lines: one too many
    device = dump_device(server, wire([*unrelated, *report]))
    if asynchronous:
        result = asyncio.run(device.asnapshot(where, max_entries=1, keep="oldest"))
    else:
        result = device.snapshot(where, max_entries=1, keep="oldest")
    assert [e.message for e in result.entries] == [JAVA_HEAD]
    assert result.limited
    assert result.reports_cut == (0 if asynchronous else 1)


@pytest.mark.parametrize(
    "where",
    [Crash(report=True) | Tag("T"), Tag("T", "DEBUG")],
    ids=["report", "plain"],
)
def test_the_identity_and_output_in_one_network_read_of_several_batches(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    where: Condition,
) -> None:
    """The asyncio stream holds the batches of a read until its last one when a
    report term is there. It still takes the identity off the first batch, so
    the connection has brought output from then on, and delivers what it does
    when the identity is a read of its own.
    """
    if not mode.is_async:
        pytest.skip("only the asyncio stream splits a network read")
    patch_astream(monkeypatch, "_BATCH_BYTES", len(server.identity) + 100)
    lines = [
        *[line(n / 1000, f"filler {n}", pid=7, tag="T", level="I") for n in range(40)],
        *merged(36, "native_crash"),
    ]
    steps = [("stdout", f"{text}\n".encode()) for text in lines]
    whole = sum(len(packet(1, data)) for _, data in [("", server.identity), *steps])
    runs: list[Any] = []
    # When each further batch is taken: when the connection first brought output.
    since: list[float | None] = []

    class KeptRun(_astream._ARun):
        def __init__(self, stream: Any, serial: str, check: Any) -> None:  # noqa: ANN401
            super().__init__(stream, serial, check)
            runs.append(self)

    gather = _astream.gather
    batches: list[None] = []

    async def watched_gather(stream: Any, limit: float | None) -> Any:  # noqa: ANN401
        if batches:
            since.append(runs[-1].output_since)
        batch = await gather(stream, limit)
        if batch.out:
            batches.append(None)
        return batch

    patch_astream(monkeypatch, "_ARun", KeptRun)
    patch_astream(monkeypatch, "gather", watched_gather)
    (device,) = attach(server, "a")

    def delivered(name: str) -> list[LogEntry]:
        server.add_sequence(
            "logcat",
            ShellScript(steps=[*steps, Wait(name, live=True)], coalesce=True),  # ty: ignore[invalid-argument-type]
        )
        s = mode.device_stream(device, where).start()
        assert server.wait_reached(name)
        wait_until(lambda: s.summary.devices[0].lines == len(lines))
        s.stop()
        entries = [item for item in s.items() if isinstance(item, LogEntry)]
        s.join(10)
        return entries

    alone = delivered("alone")  # the fake's gate: the identity comes first

    held = bytearray()
    collect = _aadb.collect_parts

    def in_one_read(decoder: Any, chunk: bytes, pending: Any) -> Any:  # noqa: ANN401
        held.extend(chunk)
        if len(held) < whole:
            return None, None  # nothing decoded until the whole output is in
        data = bytes(held)
        held.clear()
        return collect(decoder, data, pending)

    monkeypatch.setattr(_aadb, "collect_parts", in_one_read)
    monkeypatch.setattr(FakeAdbServer, "gate", None)
    batches.clear()
    since.clear()
    together = delivered("together")

    assert len(batches) > 2  # the one read came in several batches
    assert since[0] is not None  # set when the first batch was taken
    assert set(since) == {since[0]}
    assert together == alone
    assert together
