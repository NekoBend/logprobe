"""Streams with a condition on the app: the package list, the verdicts, the pause.

Every test here runs against the blocking and the asyncio stream (the ``mode``
fixture), except the few about a thread or a task that only one of them has.
The fake adb server answers the package list (``pm list packages -U``,
``dumpsys package packages``) and the device clock (``date +%s``); a list that
must not answer waits at a `Wait` step that the test never releases (or
releases when it is ready), so the timings depend on no fixed sleep, except a
few reader ticks to show that nothing arrives meanwhile.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

import pytest

from logprobe import (
    Anr,
    Crash,
    LogEntry,
    LogprobeError,
    Package,
    Tag,
    _resume,
)
from logprobe._attribution import attributor as attributor_module
from logprobe._stream import reading as stream_reading
from tests.fake_adb_server import (
    Cut,
    FakeAdbServer,
    ShellScript,
    Wait,
)
from tests.stream_packages_support import (
    APP_A,
    CLOCK,
    COMMAND_JITTER,
    DUMPSYS,
    GMS,
    LIST_FAILED,
    NEW,
    NEW2,
    PM,
    UNATTRIBUTED,
    A,
    B,
    begin,
    command_starts,
    finish,
    logged,
    pm_list,
    programs,
    recorded,
    records,
    text,
    uat,
)
from tests.stream_packages_support import no_threads_left as no_threads_left
from tests.stream_packages_support import quick as quick
from tests.stream_support import (
    GUARD,
    attach,
    kill_if_hung,
    wait_until,
)
from tests.test_stream_resume import expect_t, released, run, shape, staying

if TYPE_CHECKING:
    from logprobe import Condition
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


@pytest.fixture
def fast_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_resume, "backoff", lambda _failures: 0.01)


# -- No condition on the app -------------------------------------------------------


@pytest.mark.parametrize(
    "where",
    [None, Tag("T"), Crash(package=A) | Tag("T"), Anr(package=A) | Tag("T")],
    ids=["none", "tag", "crash", "anr"],
)
def test_without_a_package_term_no_attributor_is_made_and_no_list_runs(
    server: FakeAdbServer, mode: Mode, where: Condition | None
) -> None:
    s = begin(server, mode, where, logcat=staying(("stdout", uat(-1, "m"))))
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == ["m"]
    assert s._core.units[0].attributor is None
    assert programs(server) == ["getprop", "logcat"]
    assert s.summary.devices[0].entries == 1


# -- The backlog -------------------------------------------------------------------


@pytest.mark.parametrize("level", [24, 36])
def test_the_startup_backlog_is_attributed_from_the_list_read_before_reading(
    server: FakeAdbServer,
    mode: Mode,
    level: int,
) -> None:
    if level == 24:
        # Android 7 does not know -U and still exits with status 0.
        server.answer(PM, b"Error: Unknown option: -U\n")
        server.answer(DUMPSYS, text(recorded(24, "dumpsys_package_packages")))
        watched, uid = "com.google.android.gsf", 10014  # shared with gms
    else:
        server.answer(PM, text(recorded(36, "pm_list_packages_U")))
        watched, uid = GMS, 10146
    backlog = recorded(level, "dump")
    s = begin(server, mode, Package(watched), logcat=staying(("stdout", text(backlog))))
    items, error = run(s, 1)
    assert error is None
    assert [(e.uid, e.package) for e in items if isinstance(e, LogEntry)] == [
        (uid, watched)
    ]
    expected = (
        ["date", "pm", "dumpsys", "getprop", "logcat"]
        if level == 24
        else ["date", "pm", "getprop", "logcat"]
    )
    assert programs(server) == expected
    summary = s.summary.devices[0]
    assert (summary.unattributed, summary.entries, summary.lines) == (
        0,
        1,
        len(backlog),
    )
    assert summary.complete


def test_a_device_without_dash_u_takes_later_lists_from_dumpsys_straight_away(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(attributor_module, "RECHECK_INTERVAL", 0.2)
    server.answer(PM, b"Error: Unknown option: -U\n")
    server.answer(DUMPSYS, text(recorded(24, "dumpsys_package_packages")))
    s = begin(server, mode, Package(GMS))
    wait_until(
        lambda: len([r for r in records(server, DUMPSYS) if r.done.is_set()]) >= 2
    )
    finish(s)
    assert len(records(server, PM)) == 1
    assert s.summary.devices[0].unattributed == 0


def test_a_large_backlog_with_removed_apps_needs_no_second_list(
    server: FakeAdbServer, mode: Mode
) -> None:
    app_uids = (10097, 10135, 10146, 10147, 10153, 10182, 10183)
    lines = []
    for i in range(20_000):
        if i % 100 == 50:
            uid = NEW  # an app removed before the start: not in the list
        elif i % 1000 < 198:
            uid = app_uids[i % len(app_uids)]
        else:
            uid = 1000
        lines.append(uat(-100 + i / 1000, f"m{i}", uid))
    expected = [
        f"m{i}"
        for i in range(20_000)
        if i % 100 != 50 and i % 1000 < 198 and app_uids[i % 7] == 10146
    ]
    server.answer(PM, text(recorded(36, "pm_list_packages_U")))
    s = begin(server, mode, Package(GMS), logcat=staying(("stdout", b"".join(lines))))
    items, error = run(s, len(expected))
    assert error is None
    assert shape(items) == expected
    assert len(records(server, PM)) == 1
    assert s.summary.devices[0].unattributed == 0


# -- Apps installed while reading ----------------------------------------------------


def test_an_app_installed_while_reading_is_listed_before_its_read_is_delivered(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="logprobe")
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}, Wait("gate")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("live", GUARD)
    server.inject(uat(1, "installed", NEW))
    # The read waits for the second list, which waits at the gate.
    assert server.wait_reached("gate", GUARD)
    time.sleep(5 * stream_reading.TICK)  # a few reader ticks, far below the read's 2 s
    assert s._core.outbox.pending_lines == 0
    server.release("gate")
    items = s.items()
    with kill_if_hung(s):
        first = next(items)
    assert len(records(server, PM)) == 2
    assert isinstance(first, LogEntry)
    assert (first.message, first.package) == ("installed", A)
    assert finish(s, items) == []
    assert s.summary.devices[0].unattributed == 0
    assert logged(caplog, "is not installed") == [
        f"{A} is not installed on a; its lines are matched once a later list shows it"
    ]


def test_lists_for_new_apps_are_paced(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 0.4)
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}), pm_list({A: NEW, B: NEW2}))
    s = begin(server, mode, Package(A, B))
    assert server.wait_reached("live", GUARD)
    items = s.items()
    with kill_if_hung(s):
        server.inject(uat(1, "first", NEW))
        assert shape([next(items)]) == ["first"]
        server.inject(uat(2, "second", NEW2))
        second = next(items)
    assert isinstance(second, LogEntry)
    assert second.package == B
    starts = command_starts(server, PM)
    assert len(starts) == 3
    assert starts[1] - starts[0] >= 0.4 - COMMAND_JITTER
    assert starts[2] - starts[1] >= 0.4 - COMMAND_JITTER
    finish(s, items)
    assert s.summary.devices[0].unattributed == 0


def test_a_reinstall_seen_by_the_regular_list_counts_the_old_lines(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(attributor_module, "RECHECK_INTERVAL", 0.5)
    server.add_sequence(
        PM, pm_list({A: APP_A}), pm_list({A: NEW}), ShellScript([Wait("third")])
    )
    backlog = b"".join(uat(-3 + k, f"old{k}") for k in range(3))
    s = begin(server, mode, Package(A), logcat=staying(("stdout", backlog)))
    items = s.items()
    with kill_if_hung(s):
        assert shape([next(items) for _ in range(3)]) == ["old0", "old1", "old2"]
    assert server.wait_reached("third", GUARD)
    finish(s, items)
    assert s.summary.devices[0].unattributed == 3
    assert logged(caplog, "has a new uid") == [
        "a: com.example.a has a new uid: 3 lines judged with the old uid since "
        "the last list are counted as unattributed"
    ]


# -- Failed lists ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "answers",
    [
        {PM: ShellScript([("stderr", b"boom\n")], exit_status=1)},
        {PM: ShellScript([], exit_status=None)},
        {PM: ShellScript([Cut("stdout", b"package:a uid:10053\n", 8)])},
        {
            PM: ShellScript([("stdout", b"package:com.example.a\n")]),
            DUMPSYS: ShellScript([("stdout", b"Error: Could not access the PM\n")]),
        },
    ],
    ids=["exit-1", "no-exit-status", "cut", "unusable-output"],
)
def test_a_failed_start_list_lets_the_stream_run_and_counts_the_app_lines(
    server: FakeAdbServer,
    mode: Mode,
    caplog: pytest.LogCaptureFixture,
    answers: dict[str, ShellScript],
) -> None:
    server.oneoff.update(answers)
    backlog = uat(-2, "app", APP_A) + uat(-1, "new", NEW) + uat(0, "sync", 1000, "sync")
    s = begin(
        server, mode, Package(A) | Tag("sync"), logcat=staying(("stdout", backlog))
    )
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == ["sync"]
    summary = s.summary.devices[0]
    assert (summary.unattributed, summary.entries) == (2, 1)
    assert not summary.complete
    assert len(logged(caplog, LIST_FAILED)) == 1
    assert len(logged(caplog, UNATTRIBUTED)) == 1


def test_an_adb_error_during_the_start_list_fails_the_start(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    server.fail[f'shell,v2,raw:export ANDROID_LOG_TAGS=""; exec {PM}'] = (
        "device offline"
    )
    s = mode.device_stream(device, package=A)
    with pytest.raises(LogprobeError) as info:
        s.start()
    assert info.value.code == "device_offline"
    assert info.value.details["serial"] == "a"
    assert "logcat" not in programs(server)


def test_a_failed_list_while_reading_counts_that_reads_lines_and_warns_once(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([], exit_status=1))
    s = begin(server, mode, ~Package(A))
    assert server.wait_reached("live", GUARD)
    items = s.items()
    server.inject(uat(1, "n1", NEW) + uat(1.5, "a", APP_A))
    server.inject(uat(2, "n2", NEW2))  # the device is blind now: no list
    with kill_if_hung(s):
        got = [next(items), next(items)]
    assert shape(got) == ["n1", "n2"]
    assert finish(s, items) == []
    assert len(records(server, PM)) == 2
    assert s.summary.devices[0].unattributed == 2
    assert len(logged(caplog, LIST_FAILED)) == 1
    assert logged(caplog, UNATTRIBUTED) == [
        "a: lines whose app could not be determined are counted as unattributed "
        "(first: the package list did not succeed (exit status 1))"
    ]


# -- Order and combinations ------------------------------------------------------------


def test_a_resume_gap_next_to_reads_that_wait_for_lists_keeps_its_place(
    server: FakeAdbServer, mode: Mode, fast_backoff: None
) -> None:
    del fast_backoff
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}), pm_list({A: NEW, B: NEW2}))
    first = (
        uat(0, "m0", NEW)
        + uat(0.5, "m1", 1000)
        + uat(1, "m2", 1000)
        + uat(2, "m3", 1000)
    )
    replay = uat(2, "m3", 1000) + uat(3, "m4", NEW2)  # m1 and m2 are gone
    logcat = [released(("stdout", first)), staying(("stdout", replay), t=expect_t(2))]
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    server.add_sequence("logcat", *logcat)
    s = mode.device_stream(device, Package(A, B), reconnect=60.0).start()
    items, error = run(s, 3)
    assert error is None
    assert shape(items) == ["m0", "ring_rotated/released", "m4"]
    assert s.summary.devices[0].unattributed == 0


@pytest.mark.parametrize(
    ("where", "kept"),
    [
        (Package("com.android.calllogbackup"), "com.android.calllogbackup"),
        (Package("com.android.providers.contacts"), "com.android.providers.contacts"),
        (
            Package("com.android.providers.contacts")
            & Package("com.android.calllogbackup"),
            "com.android.calllogbackup",
        ),
        (~Package("com.android.calllogbackup"), None),
    ],
    ids=["first", "second", "both", "not-first"],
)
def test_two_packages_with_one_uid_match_each_others_lines(
    server: FakeAdbServer, mode: Mode, where: Condition, kept: str | None
) -> None:
    server.answer(PM, text(recorded(36, "pm_list_packages_U")))
    backlog = uat(-2, "shared", 10097) + uat(-1, "sync", 1000, "sync")
    s = begin(server, mode, where | Tag("sync"), logcat=staying(("stdout", backlog)))
    items, error = run(s, 1 if kept is None else 2)
    assert error is None
    entries = [e for e in items if isinstance(e, LogEntry)]
    if kept is None:
        assert shape(items) == ["sync"]
    else:
        assert [(e.message, e.package) for e in entries] == [
            ("shared", kept),
            ("sync", None),
        ]


def test_a_flush_marker_in_a_read_that_needs_a_list_is_done_after_the_list(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}))

    def echo(tag: str, message: str) -> bytes:
        marker = uat(5, message, 1000, tag)
        return uat(4, "before", NEW) + marker + uat(6, "after", NEW)

    server.echo_logged = echo
    s = begin(server, mode, Package(A))
    assert server.wait_reached("live", GUARD)
    s.stop(flush=5.0)
    items = list(s.items())
    summary = s.join(GUARD)
    assert shape(items) == ["before"]
    device = summary.devices[0]
    assert (device.flush, device.unattributed) == ("done", 0)


def test_a_system_uid_package_warns_once_and_matches_its_uid(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    settings = "com.android.settings"
    server.answer(PM, text(recorded(36, "pm_list_packages_U")))
    s = begin(
        server, mode, Package(settings), logcat=staying(("stdout", uat(-1, "s", 1000)))
    )
    items, error = run(s, 1)
    assert error is None
    assert [(e.message, e.package) for e in items if isinstance(e, LogEntry)] == [
        ("s", settings)
    ]
    assert logged(caplog, "system uid") == [
        "a: com.android.settings runs under the system uid 1000: every process of "
        "that uid is taken as belonging to it"
    ]


def test_a_secondary_user_line_matches_by_app_id(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.answer(PM, text(recorded(36, "pm_list_packages_U")))
    backlog = uat(-2, "user10", 1010146) + uat(-1, "isolated", 99146)
    s = begin(
        server, mode, Package(GMS) | Tag("x"), logcat=staying(("stdout", backlog))
    )
    items, error = run(s, 1)
    assert error is None
    assert [(e.message, e.package) for e in items if isinstance(e, LogEntry)] == [
        ("user10", GMS)
    ]
    assert len(records(server, PM)) == 1  # the isolated process needs no list


def test_the_list_survives_a_reconnect(
    server: FakeAdbServer, mode: Mode, fast_backoff: None
) -> None:
    del fast_backoff
    server.oneoff[PM] = pm_list({A: APP_A})
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    server.add_sequence(
        "logcat",
        released(("stdout", uat(0, "m0"))),
        staying(("stdout", uat(0, "m0") + uat(1, "m1")), t=expect_t(0)),
    )
    s = mode.device_stream(device, Package(A), reconnect=60.0).start()
    items, error = run(s, 2)
    assert error is None
    assert [(e.message, e.package) for e in items if isinstance(e, LogEntry)] == [
        ("m0", A),
        ("m1", A),
    ]
    assert len(records(server, PM)) == 1
    assert s.summary.devices[0].reconnects == 1
