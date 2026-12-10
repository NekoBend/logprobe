"""``Anr(report=True)``: the lines of an ANR report around its ``ANR in`` line.

The API 36 recording in ``tests/fixtures/device/api36/C07_crash_anr.json``
holds what an emulator logged for an ANR of Settings: system_server wrote the
``ANR in`` line, then ``Reason:`` and ``Parent:``, as one record with one
header; around it are lines of the same ANR with other headers (the
``WindowManager`` line ``ANR in Window{...}``, ``Completed ANR of``, the
``tombstoned`` lines), which are not part of the report. The recording's
three buffers are merged by time and fed through the `Feeder`, through the
fake adb server to the blocking and the asyncio stream (the ``mode``
fixture) and to ``Device.dump`` and ``Device.adump``. Synthetic lines cover
the edges: the end of a report, the look-back and the cap.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import pickle
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import Anr, Condition, Crash, Device, Gap, LogEntry, Package, Pid, Tag
from logprobe._attribution import PackageAttributor
from logprobe._conditions import report_heads
from logprobe._feed import Feeder, new_marker
from logprobe._reports import CrashReports
from tests.fake_adb_server import FakeAdbServer, ShellScript
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_packages_support import APP_A, begin, pm_list
from tests.stream_support import attach, wait_until
from tests.test_crash_report import (
    assert_once_in_order,
    everything,
    fed,
    give_list,
    java_report,
    merged,
    messages,
    wire,
)
from tests.test_report_loop import INPUTS, LIMIT, cuts, extras
from tests.test_report_loop import run as run_feeder
from tests.test_stream_resume import run, shape, staying

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

APP = "com.android.settings"
SERIAL = "emu"
WATCHED = "com.example.a"
BASE = datetime(2026, 11, 16, 3, 0, 0, tzinfo=UTC)
HEAD = "ANR in com.example.app (com.example.app/.Main)"
ANR_CUT = "an ANR report is longer than"
# The report as the recording holds it: one record of system_server.
RECORDED = [
    "ANR in com.android.settings (com.android.settings/.Settings)",
    "Reason: Input dispatching timed out (3c67ef6 com.android.settings/"
    "com.android.settings.Settings is not responding. Waited 5000ms for "
    "KeyEvent(deviceId=-1, eventTime=51770000000, source=UNKNOWN, "
    "displayId=-1, action=DOWN, flags=0x00000000, keyCode=DPAD_DOWN(20), "
    "scanCode=0, metaState=0x00000000, repeatCount=0), policyFlags=0x6b00",
    "Parent: com.android.settings/.Settings",
]


@pytest.fixture(autouse=True)
def quick(monkeypatch: pytest.MonkeyPatch) -> None:
    """Short reader ticks, so that a stop is noticed quickly."""
    patch_stream(monkeypatch, "TICK", 0.02)
    patch_astream(monkeypatch, "TICK", 0.02)


def recorded() -> list[str]:
    """The lines around the recorded ANR, its buffers merged by time."""
    return merged(36, "anr")


def anr_report(lines: list[str]) -> list[str]:
    """The messages of the lines with the header of the ``ANR in`` line."""
    entries = everything(lines)
    (head,) = [e for e in entries if Anr()(e)]
    key = (head.logged_at, head.pid, head.tid, head.level, head.tag)
    return [
        e.message for e in entries if (e.logged_at, e.pid, e.tid, e.level, e.tag) == key
    ]


def anr(
    seconds: float,
    message: str,
    *,
    pid: int = 650,
    tid: int = 3540,
    tag: str = "ActivityManager",
    level: str = "E",
) -> str:
    """One line ``seconds`` after ``BASE`` in the live wire format; by default
    an ``ActivityManager`` line at level E of system_server."""
    moment = BASE + timedelta(seconds=seconds)
    clock = f"{moment:%Y-%m-%d %H:%M:%S}.{moment.microsecond:06d} +0000"
    return f"{clock}  1000 {pid:5d} {tid:5d} {level} {tag}: {message}"


# --- the condition itself -------------------------------------------------------------


def test_the_signature_names_package_and_report() -> None:
    assert str(inspect.signature(Anr)) == (
        "(package: 'str | None' = None, *, report: 'bool' = False) -> 'None'"
    )


def test_report_must_be_a_bool() -> None:
    for wrong in (1, 0, "yes", None):
        with pytest.raises(TypeError, match="report must be a bool"):
            Anr(report=wrong)
    with pytest.raises(TypeError):
        Anr(APP, True)  # noqa: FBT003
    with pytest.raises(ValueError, match="not a package"):
        Anr("not a package!", report=True)


def test_repr_equality_hash_and_json_include_report_only_when_true() -> None:
    plain = Anr(APP)
    assert Anr(APP, report=False) == plain
    assert type(Anr(APP, report=False)) is Anr
    assert hash(Anr(APP, report=False)) == hash(plain)
    assert repr(Anr(APP, report=False)) == "Anr(package='com.android.settings')"
    assert Anr(APP, report=False).to_json() == {"anr": {"package": APP}}
    assert Anr(report=False).to_json() == {"anr": {}}

    reporting = Anr(APP, report=True)
    assert reporting != plain
    assert reporting == Anr(package=APP, report=True)
    assert hash(reporting) == hash(Anr(package=APP, report=True))
    assert repr(reporting) == "Anr(package='com.android.settings', report=True)"
    assert repr(Anr(report=True)) == "Anr(report=True)"
    assert Anr(report=True).to_json() == {"anr": {"report": True}}
    assert reporting.to_json() == {"anr": {"package": APP, "report": True}}
    assert isinstance(reporting, Anr)
    assert type(reporting) is not Anr
    # Neither kind of report term equals the other's.
    assert Anr(report=True) != Crash(report=True)
    assert len({plain, reporting, Anr(report=True), Anr(), Crash(report=True)}) == 5


def test_json_and_pickle_round_trip_and_the_json_errors() -> None:
    for condition in (
        Anr(report=True),
        Anr(APP, report=True),
        Anr(APP, report=True) | Tag("x"),
        ~Anr(report=True),
        Anr(report=True) | Crash(APP, report=True),
    ):
        assert Condition.from_json(condition.to_json()) == condition
        assert pickle.loads(pickle.dumps(condition)) == condition  # noqa: S301
        assert repr(pickle.loads(pickle.dumps(condition))) == repr(condition)  # noqa: S301
    assert Condition.from_json({"anr": {"report": False}}) == Anr()
    assert type(Condition.from_json({"anr": {"report": False}})) is Anr
    with pytest.raises(ValueError, match=r"\$\.anr\.report: expected true or false"):
        Condition.from_json({"anr": {"report": "yes"}})
    with pytest.raises(ValueError, match=r"\$\.anr\.extra: unknown key"):
        Condition.from_json({"anr": {"extra": True}})


def test_calling_the_condition_still_tests_one_line() -> None:
    entries = everything(recorded())
    picked = [e.message for e in entries if Anr(report=True)(e)]
    assert picked == [e.message for e in entries if Anr()(e)]
    assert picked == RECORDED[:1]


def test_fields_name_what_a_report_reads() -> None:
    assert Anr().fields() == {"tag", "level", "message"}
    assert Anr(report=True).fields() == {
        "tag",
        "level",
        "message",
        "logged_at",
        "pid",
        "tid",
    }


def test_report_heads_name_the_kinds_of_report() -> None:
    assert report_heads(Anr()) is None
    assert report_heads(Anr() | Crash()) is None
    only_anr = report_heads(Anr(report=True) & Tag("ActivityManager"))
    assert only_anr is not None
    assert (only_anr.crash, only_anr.anr) == (False, True)
    both = report_heads(~Crash(report=True) | Anr(APP, report=True))
    assert both is not None
    assert (both.crash, both.anr) == (True, True)
    only_crash = report_heads(Crash(report=True) | Anr())
    assert only_crash is not None
    assert (only_crash.crash, only_crash.anr) == (True, False)


def test_only_the_kinds_of_the_report_terms_are_held() -> None:
    """A condition with only a Crash report term holds what it always held."""
    crash = CrashReports.of(Crash(report=True), SERIAL)
    assert crash is not None
    assert (crash._same_header, crash._natives) == ((("AndroidRuntime", "E"),), True)
    only_anr = CrashReports.of(Anr(report=True), SERIAL)
    assert only_anr is not None
    assert (only_anr._same_header, only_anr._natives) == (
        (("ActivityManager", "E"),),
        False,
    )
    both = CrashReports.of(Anr(report=True) | Crash(report=True), SERIAL)
    assert both is not None
    assert (both._same_header, both._natives) == (
        (("AndroidRuntime", "E"), ("ActivityManager", "E")),
        True,
    )


# --- report=False leaves every result as it was ---------------------------------------


@pytest.mark.parametrize(
    "condition",
    [
        Anr(),
        Anr(report=False),
        Anr(APP),
        Anr(APP, report=False) | Tag("WindowManager"),
        Tag("ActivityManager") & ~Anr(report=False),
    ],
    ids=repr,
)
def test_without_report_the_feeder_keeps_what_the_condition_matches(
    condition: Condition,
) -> None:
    lines = recorded()
    expected = [e.message for e in everything(lines) if condition(e)]
    assert expected
    assert messages(fed(condition, wire(lines))) == expected
    feeder = Feeder(SERIAL, condition=condition)
    assert feeder._reports is None
    assert not feeder.reporting


def test_without_report_no_reader_keeps_report_state() -> None:
    plain = Anr(APP) | Package(WATCHED)
    assert PackageAttributor(plain, serial=SERIAL)._reports is None
    with_package = Anr(report=True) | Package(WATCHED)
    assert PackageAttributor(with_package, serial=SERIAL)._reports is not None


@pytest.mark.parametrize("name", sorted(INPUTS))
@pytest.mark.parametrize(
    "where", [None, Tag("ActivityManager", "WindowManager"), Anr()], ids=repr
)
def test_the_report_loop_holding_anr_lines_hands_on_what_the_plain_loop_does(
    name: str, where: Condition | None
) -> None:
    """As in ``test_report_loop``, with the ANR runs held too: reports that
    never open change nothing."""
    token = new_marker("start")
    data = INPUTS[name] + extras(token)
    for layout, reads in cuts(data, seed=len(data)).items():
        plain = Feeder(SERIAL, condition=where, max_line_bytes=LIMIT)
        twin = Feeder(SERIAL, condition=where, max_line_bytes=LIMIT)
        twin._reporting = True
        twin._reports = CrashReports(SERIAL, lambda _entry: False, anr=True)
        expected = run_feeder(plain, reads, token=token, replay=0)
        got = run_feeder(twin, reads, token=token, replay=0)
        assert got == expected, layout


# --- the recorded report --------------------------------------------------------------


@pytest.mark.parametrize("where", [Anr(report=True), Anr(APP, report=True)], ids=repr)
def test_the_recorded_report_is_complete_and_in_order(where: Condition) -> None:
    lines = recorded()
    assert anr_report(lines) == RECORDED

    found = fed(where, wire(lines))

    assert messages(found) == RECORDED
    assert_once_in_order(found, everything(lines))
    assert {(e.tag, e.level) for e in found if isinstance(e, LogEntry)} == {
        ("ActivityManager", "E")
    }


@pytest.mark.parametrize("split", [1, 2, 3])
def test_the_recorded_report_is_whole_when_a_read_ends_inside_it(split: int) -> None:
    lines = recorded()
    head = next(
        n for n, text in enumerate(lines) if "E ActivityManager: ANR in" in text
    )
    data = wire(lines)
    cut = len(wire(lines[: head + split]))
    assert messages(fed(Anr(report=True), data[:cut], data[cut:])) == RECORDED


def test_the_window_manager_form_and_other_headers_are_not_taken() -> None:
    lines = recorded()
    found = fed(Anr(report=True), wire(lines))
    assert not [
        e for e in found if isinstance(e, LogEntry) and e.tag != "ActivityManager"
    ]
    window = [e for e in everything(lines) if e.message.startswith("ANR in Window{")]
    assert [(e.tag, e.level) for e in window] == [("WindowManager", "I")]
    completed = [e for e in everything(lines) if e.message.startswith("Completed ANR")]
    assert [(e.tag, e.level) for e in completed] == [("ActivityManager", "D")]


def test_lines_the_condition_matches_on_their_own_still_come() -> None:
    lines = recorded()
    where = Anr(report=True) | Tag("WindowManager")
    expected = [
        e.message
        for e in everything(lines)
        if e.tag == "WindowManager" or e.message in RECORDED
    ]
    found = fed(where, wire(lines))
    assert messages(found) == expected
    assert messages(found)[0].startswith("ANR in Window{")
    assert_once_in_order(found, everything(lines))


def test_the_api_24_recording_has_no_anr_line() -> None:
    rec = merged(24, "anr")
    assert not [e for e in everything(rec) if Anr()(e)]
    assert fed(Anr(report=True), wire(rec)) == []


# --- the edges of a report ------------------------------------------------------------


def test_a_report_ends_at_another_header() -> None:
    lines = [
        anr(0.1, "before, same header"),
        anr(0.1, HEAD),
        anr(0.1, "Reason: x"),
        anr(0.100001, "a microsecond later"),
        anr(0.1, "the old header again"),
    ]
    assert messages(fed(Anr(report=True), wire(lines))) == [
        "before, same header",
        HEAD,
        "Reason: x",
    ]


@pytest.mark.parametrize(
    "other",
    [
        {"tid": 3541},
        {"pid": 651},
        {"level": "W"},
        {"level": "D"},
        {"tag": "ActivityTaskManager"},
        {"tag": "WindowManager", "level": "I"},
    ],
    ids=repr,
)
def test_a_line_with_any_other_header_part_ends_the_report(
    other: dict[str, Any],
) -> None:
    lines = [
        anr(0.1, HEAD),
        anr(0.1, "Reason: x"),
        anr(0.1, "another header", **other),
        anr(0.1, "Parent: after the end"),
    ]
    assert messages(fed(Anr(report=True), wire(lines))) == [HEAD, "Reason: x"]


def test_a_line_with_another_header_before_the_head_is_not_reached_back_to() -> None:
    lines = [
        anr(0.1, "same header, before the break"),
        anr(0.1, "Completed ANR of an earlier one", level="D"),
        anr(0.1, "same header, after the break"),
        anr(0.1, HEAD),
    ]
    assert messages(fed(Anr(report=True), wire(lines))) == [
        "same header, after the break",
        HEAD,
    ]


def test_a_report_ends_at_a_gap() -> None:
    entries = everything([anr(0.0, HEAD), anr(0.0, "a"), anr(0.0, "b")])
    attributor = PackageAttributor(Anr(report=True) | Package(WATCHED), serial=SERIAL)
    give_list(attributor)
    gap = Gap(SERIAL, "ring_rotated", "released", datetime.now(UTC), None)
    out = attributor.judge([entries[:2], gap, entries[2:]])
    assert [messages(s) if isinstance(s, list) else "gap" for s in out] == [
        [HEAD, "a"],
        "gap",
    ]


def test_the_head_in_a_later_read_than_the_lines_before_it() -> None:
    first = wire([anr(0.1, "before 1"), anr(0.1, "before 2")])
    second = wire([anr(0.1, HEAD), anr(0.1, "after")])
    found = fed(Anr(report=True), first, second)
    assert messages(found) == ["before 1", "before 2", HEAD, "after"]


def test_a_new_head_starts_a_new_report() -> None:
    lines = [
        anr(0.1, HEAD),
        anr(0.1, "Reason: first"),
        anr(0.1, HEAD),
        anr(0.1, "Reason: second"),
        anr(0.2, HEAD, tid=3541),
        anr(0.2, "Reason: third", tid=3541),
    ]
    assert messages(fed(Anr(report=True), wire(lines))) == [
        HEAD,
        "Reason: first",
        HEAD,
        "Reason: second",
        HEAD,
        "Reason: third",
    ]


def test_and_opens_reports_only_where_the_whole_condition_matched() -> None:
    lines = recorded()
    assert messages(fed(Anr(report=True) & Pid(650), wire(lines))) == RECORDED
    assert fed(Anr(report=True) & Pid(651), wire(lines)) == []
    assert fed(Anr("com.example.other", report=True), wire(lines)) == []
    # The report lines are not checked against the other side.
    found = fed(Anr(report=True) & Tag("ActivityManager"), wire(lines))
    assert messages(found) == RECORDED


def test_a_negated_report_term_still_opens_reports() -> None:
    """The whole condition matches the head through ``Anr()``; the report term
    under ``~`` matches it on its own, so the report opens. Nothing but the
    report delivers the lines before and after the head."""
    lines = [anr(0.1, "before"), anr(0.1, HEAD), anr(0.1, "after")]
    where = Anr() | (~Anr(report=True) & Tag("x"))
    assert messages(fed(where, wire(lines))) == ["before", HEAD, "after"]
    plain = Anr() | (~Anr() & Tag("x"))
    assert messages(fed(plain, wire(lines))) == [HEAD]


# --- the cap --------------------------------------------------------------------------


def test_a_report_holds_at_most_2000_lines_and_warns_of_an_anr_report(
    caplog: pytest.LogCaptureFixture,
) -> None:
    lines = [anr(0.5, HEAD)] + [anr(0.5, f"line {n}") for n in range(2100)]
    feeder = Feeder(SERIAL, condition=Anr(report=True))
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        found = fed(None, wire(lines), feeder=feeder)
    assert messages(found) == [HEAD, *[f"line {n}" for n in range(1999)]]
    warnings = [r for r in caplog.records if "report is longer than" in r.getMessage()]
    assert [r.getMessage().startswith(f"{SERIAL}: {ANR_CUT}") for r in warnings] == [
        True
    ]
    assert feeder.reports_cut == 1


def test_a_run_longer_than_the_cap_is_cut_with_the_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    before = [anr(0.1, f"line {n}") for n in range(2000)]
    feeder = Feeder(SERIAL, condition=Anr(report=True))
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        found = fed(None, wire([*before, anr(0.1, HEAD)]), feeder=feeder)
    assert messages(found) == [*[f"line {n}" for n in range(1, 2000)], HEAD]
    assert len([r for r in caplog.records if ANR_CUT in r.getMessage()]) == 1
    assert feeder.reports_cut == 1


def test_a_crash_report_cut_still_names_a_crash_report(
    caplog: pytest.LogCaptureFixture,
) -> None:
    head = "Process: com.example.app, PID: 600"
    lines = [anr(0.5, head, pid=600, tid=600, tag="AndroidRuntime")] + [
        anr(0.5, f"at {n}", pid=600, tid=600, tag="AndroidRuntime") for n in range(2001)
    ]
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        fed(Anr(report=True) | Crash(report=True), wire(lines))
    (warning,) = [r for r in caplog.records if "report is longer" in r.getMessage()]
    assert warning.getMessage().startswith(f"{SERIAL}: a crash report is longer than")


# --- with Crash(report=True) ----------------------------------------------------------


def test_anr_and_crash_reports_together() -> None:
    lines = [
        *recorded(),
        *merged(36, "java_crash_am_crash"),
        *merged(36, "native_crash"),
    ]
    entries = everything(lines)
    crash_only = messages(fed(Crash(report=True), wire(lines)))
    assert crash_only
    assert not set(RECORDED) & set(crash_only)
    assert messages(fed(Anr(report=True), wire(lines))) == RECORDED

    found = fed(Anr(report=True) | Crash(report=True), wire(lines))

    by_order = {e.raw: n for n, e in enumerate(entries)}
    anr_part = [
        e for e in found if isinstance(e, LogEntry) and e.tag == "ActivityManager"
    ]
    crash_part = [
        e for e in found if isinstance(e, LogEntry) and e.tag != "ActivityManager"
    ]
    assert messages(anr_part) == RECORDED
    assert messages(crash_part) == crash_only
    assert [by_order[e.raw] for e in found if isinstance(e, LogEntry)] == sorted(
        by_order[e.raw] for e in found if isinstance(e, LogEntry)
    )
    assert_once_in_order(found, entries)


# --- the streams, blocking and asyncio ------------------------------------------------


def start(
    server: FakeAdbServer, mode: Mode, where: Condition, data: bytes
) -> StreamLike:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", staying(("stdout", data)))
    return mode.device_stream(device, where).start()


@pytest.mark.parametrize("where", [Anr(report=True), Anr(APP, report=True)], ids=repr)
def test_a_stream_delivers_the_report(
    server: FakeAdbServer, mode: Mode, where: Condition
) -> None:
    lines = recorded()
    s = start(server, mode, where, wire(lines))

    items, error = run(s, len(RECORDED))

    assert error is None
    assert shape(items) == RECORDED
    summary = s.summary.devices[0]
    assert (summary.lines, summary.entries, summary.delivered) == (
        len(lines),
        len(RECORDED),
        len(RECORDED),
    )
    assert summary.reports_cut == 0


def test_a_stream_without_report_delivers_the_anr_line_only(
    server: FakeAdbServer, mode: Mode
) -> None:
    s = start(server, mode, Anr(APP), wire(recorded()))
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == RECORDED[:1]


def test_a_stream_with_a_package_term_delivers_the_report(
    server: FakeAdbServer, mode: Mode
) -> None:
    lines = recorded()
    head = next(
        n for n, text in enumerate(lines) if "E ActivityManager: ANR in" in text
    )
    s = begin(
        server,
        mode,
        Anr(report=True) | Package(WATCHED),
        logcat=staying(("stdout", wire(lines[: head + 1]))),
        uids={WATCHED: APP_A},
    )
    wait_until(lambda: s.summary.devices[0].lines == head + 1)
    # The connection reaches its live wait a moment after sending the first
    # part; a line injected before that would be lost.
    wait_until(lambda: server.inject(wire(lines[head + 1 :]), "a") == 1)

    items, error = run(s, len(RECORDED))

    assert error is None
    assert shape(items) == RECORDED
    summary = s.summary.devices[0]
    assert (summary.entries, summary.delivered) == (len(RECORDED), len(RECORDED))


def test_a_stream_delivers_anr_and_crash_reports_together(
    server: FakeAdbServer, mode: Mode
) -> None:
    java = merged(36, "java_crash_am_crash")
    lines = [*recorded(), *java]
    expected = [*RECORDED, *java_report(java)]
    s = start(
        server, mode, Anr(APP, report=True) | Crash(APP, report=True), wire(lines)
    )

    items, error = run(s, len(expected))

    assert error is None
    assert shape(items) == expected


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
    [
        Anr(report=True),
        Anr(APP, report=True),
        Anr(APP, report=True) | Package(WATCHED),
    ],
    ids=repr,
)
def test_a_dump_delivers_the_report(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]], where: Condition
) -> None:
    server.oneoff["pm list packages -U"] = pm_list({WATCHED: APP_A})
    device = dump_device(server, wire(recorded()))

    got = dump(device, where)

    assert [e.message for e in got] == RECORDED
    assert all(e.serial == SERIAL for e in got)
    assert server.wait_idle()


def test_a_dump_without_report_is_unchanged(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]]
) -> None:
    device = dump_device(server, wire(recorded()))
    assert [e.message for e in dump(device, Anr(APP))] == RECORDED[:1]


def test_a_dump_delivers_anr_and_crash_reports_together(
    server: FakeAdbServer, dump: Callable[..., list[LogEntry]]
) -> None:
    java = merged(36, "java_crash_am_crash")
    device = dump_device(server, wire([*recorded(), *java]))
    got = dump(device, Anr(report=True) | Crash(report=True))
    assert [e.message for e in got] == [*RECORDED, *java_report(java)]
