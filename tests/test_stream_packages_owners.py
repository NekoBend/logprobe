"""Streams with a condition on the app: ``owners``, ``ownership`` and the read pause.

See `tests/test_stream_packages.py` for how these tests are set up. The device
clock read before the first list is ``BASE`` (whole seconds). A line logged
before the first successful list ended, by at most ``BASE + 1`` plus the host
time from that reading to the list's end, is ``"listed"``; the tests log new
lines 10 seconds or more after ``BASE``, which is ``"certain"``.
"""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    Crash,
    Gap,
    LogEntry,
    Not,
    Package,
    Tag,
    _astream,
    _attribution,
    _resume,
    _stream,
)
from logprobe._aoutbox import AsyncOutbox
from logprobe._astream import reading as _astream_reading
from logprobe._attribution import ListJob, PackageAttributor
from logprobe._feed import CHUNK_ENTRIES
from logprobe._outbox import Outbox
from logprobe._stream import reading as stream_reading
from tests.fake_adb_server import ShellScript, Wait
from tests.stream_packages_support import (
    APP_A,
    CLOCK,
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
from tests.test_stream_resume import BASE, EOF_TEXT, run, staying

if TYPE_CHECKING:
    from collections.abc import Iterator

    from logprobe import Condition, DeviceFailed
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


def unit_with_lists(
    server: FakeAdbServer, kind: str, where: Condition
) -> tuple[Any, Any]:
    """A device's unit and core of one stream ``kind``, its start list taken
    (it names no watched package); later lists name ``A`` and then ``B``."""
    (device,) = attach(server, "a")
    server.add_sequence(PM, pm_list({A: NEW}), pm_list({A: NEW, B: NEW2}))
    if kind == "blocking":
        unit: Any = _stream._Unit(device, where, 60.0)
        core: Any = _stream._Core([unit], Outbox(10_000, 1 << 24, tick=0.02))
    else:
        unit = _astream._AUnit(device, where, 60.0)
        core = _astream._ACore([unit], AsyncOutbox(10_000, 1 << 24))
    attributor = unit.attributor
    assert attributor is not None
    job = attributor.list_started(time.perf_counter())
    job.take(0, b"package:com.example.unrelated uid:10500\n", b"")
    attributor.list_done(job, time.perf_counter())
    return unit, core


def enqueue(kind: str, core: Any, unit: Any, data: bytes, received: float) -> None:  # noqa: ANN401  (either stream's core and unit)
    """Feed ``data`` as one receive that arrived at ``received``, and queue it."""
    chunks = unit.feeder.feed(data)
    if kind == "blocking":
        _stream._enqueue(core, unit, chunks, received)
    else:
        asyncio.run(_astream_reading._enqueue(core, unit, chunks, received))


@pytest.mark.parametrize("kind", ["blocking", "async"])
@pytest.mark.parametrize("reads", [1, 2])
def test_a_read_counts_one_wait_however_many_of_its_chunks_wait(
    server: FakeAdbServer, kind: str, reads: int
) -> None:
    """The receive boundaries are given in memory: one receive of more than
    CHUNK_ENTRIES (2,048) lines whose two chunks each wait for a list, or the
    same lines in two receives."""
    unit, core = unit_with_lists(server, kind, Package(A, B))
    first = uat(10, "first", NEW) + b"x\n" * CHUNK_ENTRIES  # unparsed lines count
    second = uat(11, "second", NEW2)
    now = time.perf_counter()
    if reads == 1:
        enqueue(kind, core, unit, first + second, now)
    else:
        enqueue(kind, core, unit, first, now)
        enqueue(kind, core, unit, second, time.perf_counter())
    assert len(records(server, PM)) == 2  # each part waited for its own list
    assert unit.list_waits == reads
    assert unit.list_waited > 0


class _Draining:
    """Stands in for an asyncio connection the reader closes on a stop: it
    still holds the decoded events of the network read at ``received_at``."""

    exit_status = None

    def __init__(self, received_at: float, *parts: bytes) -> None:
        self.received_at = received_at
        self._parts = list(parts)

    async def read_part(self) -> tuple[str, bytes] | None:
        return ("stdout", self._parts.pop(0)) if self._parts else None

    def decoded(self) -> int:
        return len(self._parts)

    def close(self) -> None:
        pass


@pytest.mark.parametrize("unfed", [False, True])
def test_a_read_drained_on_a_stop_counts_its_own_wait(
    server: FakeAdbServer, *, unfed: bool
) -> None:
    """With Crash(report=True) the asyncio reader holds the first batches of a
    network read unfed; a stop then drains that read: it is a new read, not
    the one before it, so its wait for a list counts from its own arrival.

    The read before arrived longer ago than a read may wait for a list. Timed
    from it (as the asyncio stream did before ``_queue_decoded`` took the
    newer read's time), the drained lines would get no list: judged without
    one and counted as unattributed."""
    unit, core = unit_with_lists(server, "async", Crash(report=True) | Package(A))
    before = time.perf_counter() - 5 * _attribution.LIST_WAIT
    unit.count_list_wait(before)  # the read before waited for a list already
    head, rest = uat(10, "first", NEW), uat(11, "more", NEW)
    stream = _Draining(time.perf_counter(), *([rest] if unfed else [head, rest]))
    run_ = _astream._ARun(stream, "a", None)  # ty: ignore[invalid-argument-type]
    run_.head = None  # as after the identity
    run_.received = before
    if unfed:
        run_.unfed += head
    asyncio.run(_astream_reading._queue_decoded(core, unit, run_))
    assert unit.list_waits == 2
    assert run_.received == stream.received_at
    assert len(records(server, PM)) == 1  # the drained read got its list
    assert unit.attributor.unattributed == 0


def test_a_read_drained_from_the_same_network_read_counts_no_new_wait(
    server: FakeAdbServer,
) -> None:
    unit, core = unit_with_lists(server, "async", Package(A))
    before = time.perf_counter()
    stream = _Draining(before, uat(10, "first", NEW))
    run_ = _astream._ARun(stream, "a", None)  # ty: ignore[invalid-argument-type]
    run_.head = None  # as after the identity
    run_.received = before
    run_.decoded = 1  # the event was decoded with the read already queued
    unit.count_list_wait(before)
    asyncio.run(_astream_reading._queue_decoded(core, unit, run_))
    assert unit.list_waits == 1
    assert run_.received == before


# -- The first successful list: when it ended, and reconnects ---------------------


def test_the_cutoff_counts_from_when_the_first_successful_list_ended(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The start list fails; the regular list that succeeds may be handed
    over later than it ended: the cutoff counts from its end."""
    regular_soon(monkeypatch)
    ended: list[float | None] = []
    original = PackageAttributor.list_done

    def recorded(self: PackageAttributor, job: ListJob, now: float) -> None:
        ended.append(job.finished_at)
        original(self, job, now)

    monkeypatch.setattr(PackageAttributor, "list_done", recorded)
    server.add_sequence(
        PM,
        ShellScript([("stderr", b"boom\n")], exit_status=1),
        pm_list({A: APP_A}),
        ShellScript([Wait("third")]),
    )
    s = begin(server, mode, Package(A))
    attributor = attributor_of(s)
    wait_until(lambda: attributor.listed, GUARD)
    finish(s)
    assert len(ended) >= 2
    end = ended[1]  # the second list: the first that succeeded
    assert isinstance(ended[0], float)
    assert isinstance(end, float)
    sample = attributor._sample
    assert sample is not None
    seconds, taken = sample
    cutoff = attributor._cutoff
    assert isinstance(cutoff, datetime)
    expected = seconds + 1 + end - taken
    assert cutoff.timestamp() == pytest.approx(expected, abs=1e-5)


def test_after_a_reconnect_since_now_lines_before_the_marker_bound_are_listed(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_resume, "backoff", lambda _failures: 0.01)
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    server.oneoff[PM] = pm_list({A: APP_A})
    server.add_sequence(
        "logcat",
        ShellScript([Wait("live", live=True), ("stderr", EOF_TEXT)], exit_status=1),
        staying(
            ("stdout", uat(10, "new") + uat(0.5, "early") + uat(20, "later")),
            name="second",
        ),
    )
    s = mode.device_stream(device, Package(A), since="now", reconnect=60.0).start()
    items = s.items()
    assert server.wait_reached("live", GUARD)
    token = server.logged[0][1]
    server.inject(
        uat(0, token, 1000, "logprobe") + uat(0.25, "first conn") + uat(10, "new")
    )
    assert owned(take(s, items, 2)) == [
        ("first conn", A, (A,), "certain"),  # the first connection: after the marker
        ("new", A, (A,), "certain"),
    ]
    server.release("live")
    after = take(s, items, 3)  # a gap (the replay could not be matched) first
    assert isinstance(after[0], Gap)
    assert owned(after) == [
        ("early", A, (A,), "listed"),  # before the marker's clock + 1 s
        ("later", A, (A,), "certain"),
    ]
    finish(s, items)
    assert s.summary.devices[0].reconnects == 1


# -- A line judged without its app, delivered through another term -------------------


def test_a_line_judged_without_its_app_has_no_package_and_is_unknown(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A watched app got a new uid; a later line of its old uid is judged as if
    no package owned it (rule 4: it may be a late line of the app), and
    Tag("x") delivers it anyway.

    It has no ``package`` and ownership "unknown", so the two agree. The
    display package comes from the same owner map that decides the verdict,
    so a line judged without its app had no display package on main either:
    a uid a watched package still owns is never judged that way."""
    regular_soon(monkeypatch)
    server.add_sequence(
        PM, pm_list({A: APP_A}), pm_list({A: NEW}), ShellScript([Wait("third")])
    )
    s = begin(server, mode, Package(A) | Tag("x"))
    items = s.items()
    attributor = attributor_of(s)
    wait_until(lambda: attributor._owned.get(NEW) == ((A,), False), GUARD)
    server.inject(uat(10, "old uid", APP_A, "x"))
    assert owned(take(s, items, 1)) == [("old uid", None, (), "unknown")]
    finish(s, items)
    assert s.summary.devices[0].unattributed == 1
