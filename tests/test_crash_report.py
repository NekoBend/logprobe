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
from dataclasses import replace
from datetime import UTC, datetime, timedelta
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
    _reports,
    _resume,
)
from logprobe._attribution import PackageAttributor, dump_judge
from logprobe._feed import CHUNK_ENTRIES, Feeder, new_marker
from logprobe._stream.list_rules import _judge_read, _report_part, _report_settled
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


def feeder_charges(condition: Condition, reads: list[bytes]) -> list[list[int]]:
    """The charges of the chunks of each read, through the feeder."""
    feeder = Feeder(SERIAL, condition=condition)
    return [[chunk.charge for chunk in feeder.feed(read)] for read in reads]


def package_charges(
    condition: Condition, reads: list[bytes]
) -> tuple[list[list[int]], list[str]]:
    """The charges of each read through the feeder and the attributor, as a
    stream with a package term queues them, and the messages delivered."""
    feeder = Feeder(SERIAL, condition=condition)
    attributor = PackageAttributor(condition, serial=SERIAL)
    attributor.use_sizes(feeder.line_sizes)
    give_list(attributor)
    unit = SimpleNamespace(attributor=attributor, delivered=0)
    charges: list[list[int]] = []
    delivered: list[str] = []
    for read in reads:
        parts = []
        for chunk in feeder.feed(read):
            judged = _judge_read(unit, chunk.segments, None)  # ty: ignore[invalid-argument-type]
            parts.extend(_report_part(unit, judged, chunk.charge))  # ty: ignore[invalid-argument-type]
        parts.extend(_report_settled(unit))  # ty: ignore[invalid-argument-type]
        charges.append([charge for _, charge in parts])
        for segments, _ in parts:
            delivered.extend(
                messages(e for s in segments if isinstance(s, list) for e in s)
            )
    return charges, delivered


def assert_charges(charges: list[list[int]], reads: list[bytes]) -> None:
    """No charge is negative, and all of them add up to the input bytes."""
    assert all(charge >= 0 for read in charges for charge in read)
    assert sum(sum(read) for read in charges) == sum(len(read) for read in reads)


def charge_case(text: str) -> tuple[list[bytes], list[str]]:
    """Three reads: a matched line and a prefix, the head, the rest."""
    prefix = [line(0.001 * n, f"{text} {n}") for n in range(20)]
    first = wire([line(0.0, "seen", pid=7, tag="T", level="I"), *prefix])
    second = wire([line(0.1, NATIVE_HEAD), line(0.11, f"{text} frame")])
    third = wire([line(0.2, "seen again", pid=7, tag="T", level="I")])
    expected = [
        "seen",
        *[f"{text} {n}" for n in range(20)],
        NATIVE_HEAD,
        f"{text} frame",
        "seen again",
    ]
    return [first, second, third], expected


@pytest.mark.parametrize("text", ["ascii", "日本語のフレーム"])
def test_lines_held_for_a_later_read_are_charged_to_it(text: str) -> None:
    reads, expected = charge_case(text)
    feeder = Feeder(SERIAL, condition=Crash(report=True) | Tag("T"))
    chunks = [feeder.feed(read) for read in reads]
    assert messages(e for read in chunks for e in items_of(read)) == expected
    charges = [[chunk.charge for chunk in read] for read in chunks]
    assert_charges(charges, reads)
    # The held lines' own bytes move from the first read to the second.
    held = len(reads[0]) - len(wire([line(0.0, "seen", pid=7, tag="T", level="I")]))
    assert charges == [[len(reads[0]) - held], [len(reads[1]) + held], [len(reads[2])]]


@pytest.mark.parametrize("text", ["ascii", "日本語のフレーム"])
def test_a_line_split_across_reads_is_charged_once(text: str) -> None:
    reads, _ = charge_case(text)
    data = b"".join(reads)
    for cut in range(1, len(data), 97):
        split = [data[:cut], data[cut:]]
        charges = feeder_charges(Crash(report=True) | Tag("T"), split)
        if all(charges):  # a read that queues nothing is charged to nothing
            assert_charges(charges, split)
        assert all(charge >= 0 for read in charges for charge in read)


@pytest.mark.parametrize("text", ["ascii", "日本語のフレーム"])
def test_the_package_path_charges_held_lines_once(text: str) -> None:
    reads, expected = charge_case(text)
    where = Crash(report=True) | Tag("T") | Package(WATCHED)
    charges, delivered = package_charges(where, reads)
    assert delivered == expected
    assert_charges(charges, reads)
    data = b"".join(reads)
    for cut in range(1, len(data), 97):
        split = [data[:cut], data[cut:]]
        charges, _ = package_charges(where, split)
        assert all(charge >= 0 for read in charges for charge in read)
        if all(charges):
            assert_charges(charges, split)


def test_a_judged_chunk_with_held_lines_is_split_and_charged() -> None:
    prefix = everything(tombstone(20))
    rest = everything(
        [line(0.1, NATIVE_HEAD)]
        + [line(0.2, f"t{n}", pid=7, tag="T", level="I") for n in range(2047)]
    )
    attributor = PackageAttributor(Crash(report=True) | Tag("T"), serial=SERIAL)
    give_list(attributor)
    unit = SimpleNamespace(attributor=attributor, delivered=0)
    held = sum(len(e.raw) + 1 for e in prefix)

    judged = _judge_read(unit, [prefix], None)  # ty: ignore[invalid-argument-type]
    assert _report_part(unit, judged, held + 100) == []  # ty: ignore[invalid-argument-type]
    judged = _judge_read(unit, [rest], None)  # ty: ignore[invalid-argument-type]
    parts = _report_part(unit, judged, 5000)  # ty: ignore[invalid-argument-type]

    sizes = [
        sum(len(s) for s in segments if isinstance(s, list)) for segments, _ in parts
    ]
    assert sizes == [CHUNK_ENTRIES, 20]
    # The first chunk queued nothing: its share (100 bytes beyond the held
    # lines) goes with the read's next output.
    assert sum(charge for _, charge in parts) == 5000 + held + 100
    assert unit.delivered == 2068


def test_a_read_whose_chunks_queue_nothing_charges_its_release() -> None:
    lines = [
        *[line(n / 1000, f"filler {n}", pid=7, tag="T", level="I") for n in range(40)],
        line(1.0, "an interesting frame"),
    ]
    read = wire(lines)
    where = Crash(report=True) | Message.contains("interesting") | Package(WATCHED)
    charges, delivered = package_charges(where, [read])
    assert delivered == ["an interesting frame"]
    assert charges == [[len(read)]]


def test_the_open_line_is_charged_with_the_read_that_ends_it() -> None:
    seen = wire([line(0.0, "seen", pid=7, tag="T", level="I")])
    prefix = wire(tombstone(20))
    first = seen + prefix[:-1]  # the last prefix line without its line feed
    second = prefix[-1:] + wire([line(0.1, NATIVE_HEAD)])
    charges = feeder_charges(Crash(report=True) | Tag("T"), [first, second])
    assert charges == [[len(seen)], [len(first) - len(seen) + len(second)]]
    charges, delivered = package_charges(
        Crash(report=True) | Tag("T") | Package(WATCHED), [first, second]
    )
    assert charges == [[len(seen)], [len(first) - len(seen) + len(second)]]
    assert delivered == ["seen", *[f"n{n}" for n in range(20)], NATIVE_HEAD]


def test_a_gap_that_ends_a_held_run_is_charged_its_bytes() -> None:
    prefix = wire(tombstone(20))
    feeder = Feeder(SERIAL, condition=Crash(report=True))
    assert feeder.feed(prefix) == []
    feeder.begin_connection(_GapCheck())
    (chunk,) = feeder.end_check()
    assert [type(segment).__name__ for segment in chunk.segments] == ["Gap"]
    assert chunk.charge == len(prefix)
    (after,) = feeder.feed(wire([line(0.5, NATIVE_HEAD)]))
    assert after.charge == len(wire([line(0.5, NATIVE_HEAD)]))


def test_the_package_path_charges_framed_bytes_of_undecodable_lines() -> None:
    seen = wire([line(0.0, "seen", pid=7, tag="T", level="I")])
    bad = line(0.001, "bad \udcff bytes").encode("utf-8", "surrogateescape") + b"\n"
    first = seen + bad + wire(tombstone(3, first=0.002))
    second = wire([line(0.1, NATIVE_HEAD)])
    charges, delivered = package_charges(
        Crash(report=True) | Tag("T") | Package(WATCHED), [first, second]
    )
    assert delivered[0] == "seen"
    assert len(delivered) == 6
    assert charges == [[len(seen)], [len(first) - len(seen) + len(second)]]


# --- one read, in parts ---------------------------------------------------------------


def test_a_read_fed_in_parts_holds_its_matched_lines_to_its_end() -> None:
    """The asyncio stream feeds one network read in batches (settle=False)."""
    lines = merged(36, "native_crash")
    where = Crash(report=True) | Message.contains("Revision")
    feeder = Feeder(SERIAL, condition=where)
    data = wire(lines)
    head = data.index(b">>> com.android.settings <<<")
    first = items_of(feeder.feed(data[: head - 200], settle=False))
    rest = items_of(feeder.feed(data[head - 200 :]))
    assert first == []
    assert messages(rest) == native_report(lines)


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
