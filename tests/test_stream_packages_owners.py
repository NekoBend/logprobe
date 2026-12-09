"""Streams with a condition on the app: ``owners``, ``ownership`` and the read pause.

See `tests/test_stream_packages.py` for how these tests are set up. The device
clock read before the first list is ``BASE`` (whole seconds). A line logged
before the first successful list ended, by at most ``BASE + 1`` plus the host
time from that reading to the list's end, is ``"listed"``; the tests log new
lines 10 seconds or more after ``BASE``, which is ``"certain"``.
"""

from __future__ import annotations

import time
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from logprobe import Crash, LogEntry, Not, Package, Tag
from logprobe._feed import CHUNK_ENTRIES
from logprobe._stream import reading as stream_reading
from tests.fake_adb_server import ShellScript, Wait
from tests.stream_packages_support import (
    APP_A,
    NEW,
    NEW2,
    PM,
    A,
    B,
    C,
    attributor_of,
    begin,
    finish,
    pm_list,
    records,
    regular_soon,
    uat,
)
from tests.stream_packages_support import no_threads_left as no_threads_left
from tests.stream_packages_support import quick as quick
from tests.stream_support import GUARD, attach, kill_if_hung, wait_until
from tests.test_stream_resume import BASE, run, staying

if TYPE_CHECKING:
    from collections.abc import Iterator

    from logprobe import Condition, DeviceFailed, Gap
    from tests.fake_adb_server import FakeAdbServer
    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

SETTINGS = "com.android.settings"
NFC = "com.android.nfc"
CRASHED = "com.example.crashed"
APP_CRASHED = 10060


def owned(
    items: list[LogEntry | Gap | DeviceFailed],
) -> list[tuple[str, str | None, object, object]]:
    return [
        (e.message, e.package, e.owners, e.ownership)
        for e in items
        if isinstance(e, LogEntry)
    ]


def take(
    s: StreamLike, items: Iterator[LogEntry | Gap | DeviceFailed], count: int
) -> list[LogEntry | Gap | DeviceFailed]:
    """The next ``count`` items of ``s`` (its open iteration ``items``)."""
    with kill_if_hung(s):
        return [next(items) for _ in range(count)]


def line(seconds: float, message: str, uid: int, *, tag: str, level: str) -> bytes:
    """A line of pid 600 at ``level``, ``seconds`` after ``BASE``."""
    moment = BASE + timedelta(seconds=seconds)
    clock = f"{moment:%Y-%m-%d %H:%M:%S}.{moment.microsecond:06d} +0000"
    return f"{clock} {uid:5d}   600   600 {level} {tag}: {message}\n".encode()


# -- Without a condition on the app ----------------------------------------------------


@pytest.mark.parametrize(
    "where",
    [None, Tag("T"), Crash(report=True) | Tag("T")],
    ids=["none", "tag", "crash"],
)
def test_without_a_package_term_entries_have_no_owners(
    server: FakeAdbServer, mode: Mode, where: Condition | None
) -> None:
    s = begin(server, mode, where, logcat=staying(("stdout", uat(-1, "m"))))
    items, error = run(s, 1)
    assert error is None
    assert owned(items) == [("m", None, None, None)]
    (only,) = items
    assert isinstance(only, LogEntry)
    assert "owners" not in only.to_dict()
    assert "ownership" not in only.to_dict()
    summary = s.summary.devices[0]
    assert (summary.list_waits, summary.list_waited) == (0, 0.0)


# -- The backlog and new lines ---------------------------------------------------------


def test_the_backlog_is_listed_and_new_lines_are_certain(
    server: FakeAdbServer, mode: Mode
) -> None:
    s = begin(
        server,
        mode,
        Package(A),
        uids={A: APP_A},
        logcat=staying(("stdout", uat(-1, "backlog")), name="live"),
    )
    items = s.items()
    assert owned(take(s, items, 1)) == [("backlog", A, (A,), "listed")]
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "new"))
    new = take(s, items, 1)
    assert owned(new) == [("new", A, (A,), "certain")]
    assert isinstance(new[0], LogEntry)
    data = new[0].to_dict()
    assert (data["package"], data["owners"], data["ownership"]) == (
        A,
        [A],
        "certain",
    )
    finish(s, items)
    summary = s.summary.devices[0]
    assert (summary.unattributed, summary.list_waits, summary.list_waited) == (
        0,
        0,
        0.0,
    )
    assert summary.complete


def test_a_line_logged_after_the_clock_but_before_the_first_list_ended_is_listed(
    server: FakeAdbServer, mode: Mode
) -> None:
    # The clock reads BASE, so the device may have been at BASE + 0.9 then:
    # a line at BASE + 0.125 may come before the list, and a line at BASE + 1
    # may too (the list ended after the reading).
    backlog = uat(-1, "backlog") + uat(0.125, "just after") + uat(1, "a second on")
    s = begin(
        server,
        mode,
        Package(A),
        uids={A: APP_A},
        logcat=staying(("stdout", backlog), name="live"),
    )
    items = s.items()
    assert owned(take(s, items, 3)) == [
        ("backlog", A, (A,), "listed"),
        ("just after", A, (A,), "listed"),
        ("a second on", A, (A,), "listed"),
    ]
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "new"))
    assert owned(take(s, items, 1)) == [("new", A, (A,), "certain")]
    finish(s, items)
    assert attributor_of(s).boundary == BASE.timestamp()  # rule 6 is unchanged


def test_without_the_device_clock_every_line_of_a_backlog_stream_is_listed(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.answer("date +%s", b"not a clock\n")
    server.oneoff[PM] = pm_list({A: APP_A})
    server.add_sequence("logcat", staying(("stdout", uat(-1, "backlog")), name="live"))
    s = mode.device_stream(device, Package(A)).start()
    items = s.items()
    assert owned(take(s, items, 1)) == [("backlog", A, (A,), "listed")]
    assert server.wait_reached("live", GUARD)
    server.inject(uat(1, "new"))
    assert owned(take(s, items, 1)) == [("new", A, (A,), "listed")]
    finish(s, items)


def test_since_now_lines_are_certain(server: FakeAdbServer, mode: Mode) -> None:
    s = begin(server, mode, Package(A), uids={A: APP_A}, since="now")
    items = s.items()
    assert server.wait_reached("live", GUARD)
    token = server.logged[0][1]
    server.inject(
        uat(-1, "before the marker") + uat(0, token, 1000, "logprobe") + uat(1, "new")
    )
    assert owned(take(s, items, 1)) == [("new", A, (A,), "certain")]
    finish(s, items)
    assert attributor_of(s).boundary is None


# -- Shared and system uids ------------------------------------------------------------


def test_a_shared_uid_is_ambiguous_with_every_owner(
    server: FakeAdbServer, mode: Mode
) -> None:
    unwatched = "com.example.sharer"
    s = begin(
        server,
        mode,
        Package(A),
        uids={A: APP_A, unwatched: APP_A, B: NEW},
        logcat=staying(("stdout", uat(-1, "backlog")), name="live"),
    )
    items = s.items()
    assert owned(take(s, items, 1)) == [("backlog", A, (A, unwatched), "ambiguous")]
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "new"))
    assert owned(take(s, items, 1)) == [("new", A, (A, unwatched), "ambiguous")]
    finish(s, items)


def test_a_system_uid_is_ambiguous_only_under_a_watched_package(
    server: FakeAdbServer, mode: Mode
) -> None:
    s = begin(
        server,
        mode,
        Package(SETTINGS) | Tag("nfc"),
        uids={SETTINGS: 1000, NFC: 1027},
    )
    items = s.items()
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "settings", 1000) + uat(11, "nfc", 1027, "nfc"))
    assert owned(take(s, items, 2)) == [
        ("settings", SETTINGS, (SETTINGS,), "ambiguous"),
        ("nfc", None, (NFC,), "certain"),
    ]
    finish(s, items)


# -- Unknown owners --------------------------------------------------------------------


def test_lines_judged_without_a_list_are_unknown(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.oneoff[PM] = ShellScript([("stderr", b"boom\n")], exit_status=1)
    backlog = uat(-2, "app", APP_A) + uat(-1, "root", 0)
    s = begin(server, mode, Not(Package(A)), logcat=staying(("stdout", backlog)))
    items, error = run(s, 2)
    assert error is None
    assert owned(items) == [("app", None, (), "unknown"), ("root", None, (), "unknown")]
    assert s.summary.devices[0].unattributed == 1  # the app line only


def test_a_uid_no_list_names_is_unknown(server: FakeAdbServer, mode: Mode) -> None:
    backlog = uat(-3, "root", 0) + uat(-2, "isolated", 99053) + uat(-1, "gone", NEW)
    s = begin(
        server,
        mode,
        Package(A) | Tag("T"),
        uids={A: APP_A},
        logcat=staying(("stdout", backlog)),
    )
    items, error = run(s, 3)
    assert error is None
    assert owned(items) == [
        ("root", None, (), "unknown"),
        ("isolated", None, (), "unknown"),
        ("gone", None, (), "unknown"),
    ]
    assert s.summary.devices[0].unattributed == 0


# -- A list that changes ---------------------------------------------------------------


def test_a_list_for_a_read_makes_a_new_app_certain_and_counts_the_pause(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}, Wait("gate")))
    s = begin(server, mode, Package(A))
    items = s.items()
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "installed", NEW))
    assert server.wait_reached("gate", GUARD)
    time.sleep(5 * stream_reading.TICK)  # the read waits meanwhile
    server.release("gate")
    assert owned(take(s, items, 1)) == [("installed", A, (A,), "certain")]
    finish(s, items)
    summary = s.summary.devices[0]
    assert summary.list_waits == 1
    assert 4 * stream_reading.TICK <= summary.list_waited < GUARD
    data = summary.to_dict()
    assert (data["list_waits"], data["list_waited"]) == (1, summary.list_waited)
    assert summary.complete


def test_a_read_that_gives_up_on_its_list_is_counted_and_unknown(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.add_sequence(PM, pm_list({}), ShellScript([Wait("never")]))
    s = begin(server, mode, Not(Package(A)))
    items = s.items()
    assert server.wait_reached("live", GUARD)
    server.inject(uat(1, "new app", NEW))
    assert owned(take(s, items, 1)) == [("new app", None, (), "unknown")]
    finish(s, items)
    summary = s.summary.devices[0]
    assert (summary.list_waits, summary.unattributed) == (1, 1)
    assert summary.list_waited > 0


def test_a_regular_list_that_shares_the_uid_makes_later_lines_ambiguous(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)
    server.add_sequence(
        PM,
        pm_list({A: APP_A}),
        pm_list({A: APP_A, B: APP_A}, Wait("second")),
        ShellScript([Wait("third")]),
    )
    s = begin(server, mode, Package(A))
    items = s.items()
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "before"))
    assert owned(take(s, items, 1)) == [("before", A, (A,), "certain")]
    server.release("second")  # only now may the shared uid be listed
    attributor = attributor_of(s)
    wait_until(lambda: attributor._owned.get(APP_A) == ((A, B), True), GUARD)
    server.inject(uat(11, "after"))
    assert owned(take(s, items, 1)) == [("after", A, (A, B), "ambiguous")]
    finish(s, items)
    assert s.summary.devices[0].list_waits == 0


# -- Crash reports ---------------------------------------------------------------------


def report(seconds: float) -> bytes:
    """A Java crash report of ``CRASHED`` (its own uid), three lines."""
    return b"".join(
        line(seconds, message, APP_CRASHED, tag="AndroidRuntime", level="E")
        for message in (
            "FATAL EXCEPTION: main",
            f"Process: {CRASHED}, PID: 600",
            "java.lang.RuntimeException: boom",
        )
    )


def test_the_lines_of_a_crash_report_get_their_owners(
    server: FakeAdbServer, mode: Mode
) -> None:
    s = begin(
        server,
        mode,
        Crash(report=True) | Package(A),
        uids={A: APP_A, CRASHED: APP_CRASHED},
        logcat=staying(("stdout", report(-1)), name="live"),
    )
    items = s.items()
    backlog = take(s, items, 3)
    assert {(e[1], e[2], e[3]) for e in owned(backlog)} == {
        (None, (CRASHED,), "listed")
    }
    assert server.wait_reached("live", GUARD)
    server.inject(report(10))
    new = take(s, items, 3)
    assert {(e[1], e[2], e[3]) for e in owned(new)} == {(None, (CRASHED,), "certain")}
    finish(s, items)


# -- Package(..., strict=True) ---------------------------------------------------------

SHARED = 10077
SHARER = "com.example.sharer"


@pytest.mark.parametrize("strict", [False, True])
def test_a_strict_stream_drops_ambiguous_lines_and_keeps_listed_ones(
    server: FakeAdbServer, mode: Mode, *, strict: bool
) -> None:
    backlog = uat(-2, "a old") + uat(-1, "c old", SHARED)
    s = begin(
        server,
        mode,
        Package(A, C, strict=strict),
        uids={A: APP_A, C: SHARED, SHARER: SHARED},
        logcat=staying(("stdout", backlog), name="live"),
    )
    items = s.items()
    old = [("a old", A, (A,), "listed"), ("c old", C, (C, SHARER), "ambiguous")]
    assert owned(take(s, items, 1 if strict else 2)) == (old[:1] if strict else old)
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "c new", SHARED) + uat(11, "a new"))
    new = [("c new", C, (C, SHARER), "ambiguous"), ("a new", A, (A,), "certain")]
    assert owned(take(s, items, 1 if strict else 2)) == (new[1:] if strict else new)
    assert finish(s, items) == []
    summary = s.summary.devices[0]
    assert (summary.unattributed, summary.complete) == (0, True)


@pytest.mark.parametrize("strict", [False, True])
def test_a_strict_term_in_a_stream_acts_on_itself_only(
    server: FakeAdbServer, mode: Mode, *, strict: bool
) -> None:
    backlog = (
        uat(-3, "c tagged", SHARED, "x")
        + uat(-2, "c plain", SHARED)
        + uat(-1, "settings", 1000)
    )
    where = Package(C, SETTINGS, strict=strict) | Tag("x")
    s = begin(
        server,
        mode,
        where,
        uids={C: SHARED, SHARER: SHARED, SETTINGS: 1000},
        logcat=staying(("stdout", backlog)),
    )
    items, error = run(s, 1 if strict else 3)
    assert error is None
    tagged = ("c tagged", C, (C, SHARER), "ambiguous")
    rest = [
        ("c plain", C, (C, SHARER), "ambiguous"),
        ("settings", SETTINGS, (SETTINGS,), "ambiguous"),
    ]
    assert owned(items) == ([tagged] if strict else [tagged, *rest])


@pytest.mark.parametrize("strict", [False, True])
def test_unknown_lines_are_the_same_with_strict(
    server: FakeAdbServer, mode: Mode, *, strict: bool
) -> None:
    server.oneoff[PM] = ShellScript([("stderr", b"boom\n")], exit_status=1)
    backlog = uat(-2, "app", APP_A) + uat(-1, "root", 0)
    s = begin(
        server,
        mode,
        Not(Package(A, strict=strict)),
        logcat=staying(("stdout", backlog)),
    )
    items, error = run(s, 2)
    assert error is None
    assert owned(items) == [("app", None, (), "unknown"), ("root", None, (), "unknown")]
    assert s.summary.devices[0].unattributed == 1


@pytest.mark.parametrize("strict", [False, True])
def test_a_strict_term_leaves_a_crash_report_alone_in_a_stream(
    server: FakeAdbServer, mode: Mode, *, strict: bool
) -> None:
    s = begin(
        server,
        mode,
        Crash(report=True) | Package(CRASHED, strict=strict),
        uids={CRASHED: APP_CRASHED, SHARER: APP_CRASHED},
        logcat=staying(("stdout", report(-1))),
    )
    items, error = run(s, 3)
    assert error is None
    assert {(e[1], e[2], e[3]) for e in owned(items)} == {
        (CRASHED, (CRASHED, SHARER), "ambiguous")
    }
    assert len(items) == 3


# -- The read pause, counted -----------------------------------------------------------


@pytest.mark.parametrize("end", ["kill", "body-raised"])
def test_a_wait_cut_short_is_counted(
    server: FakeAdbServer, mode: Mode, end: str
) -> None:
    """A kill, or a ``with`` block left by an exception (the asyncio stream
    then cancels its reader while its list command runs)."""
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}, Wait("gate")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("live", GUARD)
    server.inject(uat(10, "installed", NEW))
    assert server.wait_reached("gate", GUARD)
    time.sleep(5 * stream_reading.TICK)  # the read waits meanwhile
    if end == "kill":
        s.kill()
    else:
        s.__exit__(RuntimeError, RuntimeError("the body failed"), None)
    s.join(GUARD)
    summary = s.summary.devices[0]
    assert summary.list_waits == 1
    assert summary.list_waited >= 4 * stream_reading.TICK


def test_one_receive_split_into_two_chunks_that_wait_counts_once(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}), pm_list({A: NEW, B: NEW2}))
    s = begin(server, mode, Package(A, B))
    items = s.items()
    assert server.wait_reached("live", GUARD)
    # More than CHUNK_ENTRIES (2,048) lines in a few KiB: unparsed lines count.
    filler = b"x\n" * CHUNK_ENTRIES
    server.inject(uat(10, "first", NEW) + filler + uat(11, "second", NEW2))
    assert [e[0] for e in owned(take(s, items, 2))] == ["first", "second"]
    finish(s, items)
    summary = s.summary.devices[0]
    assert len(records(server, PM)) == 3  # each chunk waited for its own list
    assert summary.list_waits == 1
    assert summary.list_waited > 0
