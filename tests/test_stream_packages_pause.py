"""Streams with a condition on the app: slow lists, stop, kill and flush, the start.

See `tests/test_stream_packages.py` for how these tests are set up."""

from __future__ import annotations

import itertools
import logging
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    LogEntry,
    Package,
    _attribution,
    _marks,
    _resume,
)
from logprobe import _feed as feed_module
from logprobe._adb import TICK
from logprobe._attribution import PackageAttributor
from logprobe._attribution import attributor as attributor_module
from tests.fake_adb_server import (
    FakeAdbServer,
    ShellScript,
    Wait,
    packet,
)
from tests.stream_packages_support import (
    APP_A,
    CLOCK,
    COMMAND_JITTER,
    DUMPSYS,
    LIST_FAILED,
    NEW,
    NEW2,
    PM,
    TOO_LATE,
    UNATTRIBUTED,
    A,
    B,
    C,
    attributor_of,
    begin,
    command_starts,
    finish,
    live,
    logged,
    no_more_regular,
    pm_list,
    programs,
    records,
    uat,
)
from tests.stream_packages_support import no_threads_left as no_threads_left
from tests.stream_packages_support import quick as quick
from tests.stream_skips_support import (
    _start_steps,
    received_sizes,
    unread_bytes,
    whole_read,
)
from tests.stream_support import (
    GUARD,
    PROMPT,
    attach,
    kill_if_hung,
    wait_until,
)
from tests.test_stream_resume import BASE, run, shape, staying

if TYPE_CHECKING:
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


# -- The pause: slow lists, stop, kill and flush ---------------------------------


def test_a_list_that_does_not_answer_is_cut_at_the_reads_time_limit(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("slow")]))
    s = begin(server, mode, ~Package(A))
    assert server.wait_reached("live", GUARD)
    items = s.items()
    injected = time.monotonic()
    server.inject(uat(1, "x", NEW))
    with kill_if_hung(s):
        first = next(items)
    arrived = time.monotonic() - injected
    assert _attribution.LIST_WAIT - TICK <= arrived <= _attribution.LIST_WAIT + PROMPT
    assert shape([first]) == ["x"]
    assert server.wait_done(records(server, PM)[1].index, GUARD)
    # The list had the read's whole time: the device counts as failed.
    assert attributor_of(s).blind
    assert finish(s, items) == []
    assert s.summary.devices[0].unattributed == 1
    assert logged(caplog, LIST_FAILED) == [
        "could not list the packages of a (the command 'pm list packages -U' was "
        "cut at a time limit of the stream); lines whose app is not known are "
        "counted as unattributed until the next list in 30 s"
    ]
    assert logged(caplog, UNATTRIBUTED) == [
        "a: lines whose app could not be determined are counted as unattributed "
        "(first: the package list was cut at a time limit of the stream)"
    ]


@pytest.mark.parametrize("held", [0.5, 1.2], ids=["list-cut", "no-list"])
@pytest.mark.parametrize("limit", ["no-limit", "stall-limit"])
def test_a_reads_time_for_its_list_counts_from_its_network_read(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    limit: str,
    held: float,
) -> None:
    """The time a read waits for its list counts from when it was received,
    and waits for room before it count: the second batch of a read (the
    asyncio reader feeds a read in batches of about 8 KiB, the blocking reader
    here in chunks of three lines, the size of one batch) waits for room, and
    the third, which needs a list, has only what is left of the read's time.

    The read is one network read: it goes out in one write while the reader
    waits for room for an earlier line, and that line goes in only once the
    whole write has reached the reader. After a wait of 0.5 s the list starts
    and is cut at the read's 2 s, a failed list; after 1.2 s less than the
    second a list needs is left, and no list is started.
    """
    limited = limit == "stall-limit"
    monkeypatch.setattr(feed_module, "CHUNK_ENTRIES", 3)
    monkeypatch.setattr(_resume, "STALL_AFTER", 60.0)  # never reached here
    x = uat(0, "x0", 1000) + uat(1, "x1", 1000)
    w = uat(1.5, "w", 1000)
    # One line a packet, about 2.9 KB each (a long tag): three fill one batch.
    r = [
        uat(2 + n / 10, f"r{n}", NEW if n == 8 else 1000, "T" * 2800) for n in range(9)
    ]
    one_read = sum(len(packet(1, line)) for line in r)
    # x and w come first, each in a network read of its own.
    whole_read(mode, monkeypatch, one_read, len(packet(1, x)) + len(packet(1, w)))
    sizes = received_sizes(mode, monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("slow")]))
    if limited:
        server.answer("getprop", b"24\n")
    steps: list = [
        ("stdout", x),
        Wait("full"),
        ("stdout", w),
        Wait("w"),
        *[("stdout", line) for line in r],
        Wait("blocked", live=True),
    ]
    # coalesce: the packets between two waiting points go out in one write
    script = ShellScript(steps=steps, coalesce=True)
    s = begin(
        server, mode, ~Package(A), logcat=script, buffer_lines=2, detect_skips=limited
    )
    assert (s._core.units[0].stall_after is not None) == limited
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 2)  # x fills the queue
    server.release("full")
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 0)  # w waits
    server.release("w")
    assert server.wait_reached("blocked", GUARD)
    wait_until(lambda: unread_bytes(mode, s) >= one_read)
    items = iter(s.items())
    # Taking x0 (with x1, one chunk) lets w in; the reader receives the read,
    # r0-r2 go in at once (the queue was below its cap), r3-r5 wait.
    with kill_if_hung(s):
        got = [next(items)]
        received = time.monotonic()
        wait_until(lambda: outbox.pending_lines == 1 + 3)
        mark = outbox.backpressure()["a"]
        wait_until(lambda: outbox.backpressure()["a"] > mark + held)
        # Taking w and r0-r2 lets r3-r5 in; r8 then needs a list.
        got += [next(items) for _ in range(3)]
        if held < _attribution.LIST_WAIT - _attribution.LIST_MIN_TIME:
            wait_until(lambda: len(records(server, PM)) == 2)
            assert server.wait_done(records(server, PM)[1].index, GUARD)
            cut = time.monotonic() - received
            assert (
                _attribution.LIST_WAIT - PROMPT
                <= cut
                <= _attribution.LIST_WAIT + PROMPT
            )
            cause = "the package list was cut at a time limit of the stream"
        else:
            cause = TOO_LATE
        got += [next(items) for _ in range(8)]
    assert finish(s, items) == []
    assert one_read in sizes  # the nine packets came in one network read
    assert shape(got) == ["x0", "x1", "w", *(f"r{n}" for n in range(9))]
    listed = cause != TOO_LATE
    assert len(records(server, PM)) == 1 + listed
    assert attributor_of(s).blind == listed
    assert s.summary.devices[0].unattributed == 1
    assert len(logged(caplog, LIST_FAILED)) == listed
    assert logged(caplog, UNATTRIBUTED) == [
        f"a: lines whose app could not be determined are counted as unattributed "
        f"(first: {cause})"
    ]


def test_a_read_that_could_list_only_after_its_time_does_not_wait(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 30.0)
    server.add_sequence(PM, pm_list({A: APP_A}), pm_list({A: APP_A, B: NEW}))
    s = begin(server, mode, ~Package(A))
    assert server.wait_reached("live", GUARD)
    items = s.items()
    injected = time.monotonic()
    server.inject(uat(1, "x", NEW))
    with kill_if_hung(s):
        assert shape([next(items)]) == ["x"]
    assert time.monotonic() - injected <= PROMPT
    assert finish(s, items) == []
    assert len(records(server, PM)) == 1
    assert not attributor_of(s).blind
    assert s.summary.devices[0].unattributed == 1


@pytest.mark.parametrize("request_name", ["stop", "kill"])
def test_a_stop_or_kill_while_a_read_waits_for_the_pacing_ends_the_reader_at_once(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    request_name: str,
) -> None:
    # The read comes just after the start list: it waits for the pacing,
    # which ends early enough for a list within its time.
    pacing_time = _attribution.LIST_WAIT - _attribution.LIST_MIN_TIME - 0.1
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", pacing_time)
    pacing = threading.Event()
    original = PackageAttributor.ready_at

    def watched(self: PackageAttributor) -> float:
        pacing.set()
        return original(self)

    monkeypatch.setattr(PackageAttributor, "ready_at", watched)
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}))
    s = begin(server, mode, ~Package(C))
    assert server.wait_reached("live", GUARD)
    server.inject(uat(1, "n", NEW))
    assert pacing.wait(GUARD)
    assert len(records(server, PM)) == 1  # the read waits; no list started
    requested = time.monotonic()
    getattr(s, request_name)()
    mode.wait_readers_ended(s, GUARD)
    assert time.monotonic() - requested < PROMPT
    items = list(s.items())
    summary = s.join(GUARD).devices[0]
    assert len(records(server, PM)) == 1
    if request_name == "stop":
        assert shape(items) == ["n"]
        assert summary.unattributed == 1
    else:
        assert items == []
        assert summary.unattributed == 0


@pytest.mark.parametrize("request_name", ["stop", "kill"])
def test_a_stop_or_kill_during_a_slow_list_ends_the_reader_within_a_tick(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    request_name: str,
) -> None:
    monkeypatch.setattr(feed_module, "CHUNK_ENTRIES", 1)  # one line a chunk
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("slow")]))
    logcat = staying(("stdout", uat(-1, "first", 1000)), name="live")
    s = begin(server, mode, ~Package(A), logcat=logcat, buffer_lines=1)
    assert server.wait_reached("live", GUARD)
    # x waits for the list; s, a later chunk of the same read, needs none.
    server.inject(uat(1, "x", NEW) + uat(1.5, "s", 1000))
    assert server.wait_reached("slow", GUARD)
    requested = time.monotonic()
    getattr(s, request_name)()
    mode.wait_readers_ended(s, GUARD)
    assert time.monotonic() - requested < PROMPT
    items = list(s.items())
    summary = s.join(GUARD).devices[0]
    if request_name == "stop":
        # The full queue does not hold up the read after a stop.
        assert shape(items) == ["first", "x", "s"]
        assert (summary.unattributed, summary.entries) == (1, 3)
    else:
        # Nothing of the read is judged or counted after the kill.
        assert items == []
        assert (summary.unattributed, summary.entries) == (0, 1)


@pytest.mark.parametrize("budget", [0.5, 1.0])
def test_a_flush_during_a_slow_list_cuts_it_at_the_flush_deadline(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture, budget: float
) -> None:
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("slow")]))
    s = begin(server, mode, ~Package(A))
    assert server.wait_reached("live", GUARD)
    server.inject(uat(1, "x", NEW))
    assert server.wait_reached("slow", GUARD)
    requested = time.monotonic()
    s.stop(flush=budget)
    assert server.wait_done(records(server, PM)[1].index, GUARD)
    cut = time.monotonic() - requested
    assert budget - TICK <= cut <= budget + PROMPT
    summary = s.join(GUARD).devices[0]
    assert time.monotonic() - requested <= budget + PROMPT
    # The reader was in the list when the flush began: no marker was written.
    assert summary.flush == "timed_out"
    assert shape(list(s.items())) == ["x"]
    assert summary.unattributed == 1
    # A list that was started and then cut is a failed list, however short.
    assert attributor_of(s).blind
    assert logged(caplog, LIST_FAILED) == [
        "could not list the packages of a (the command 'pm list packages -U' was "
        "cut at a time limit of the stream); lines whose app is not known are "
        "counted as unattributed until the next list in 30 s"
    ]


def test_a_stop_during_a_slow_list_delivers_the_rest_of_its_network_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A stop while the first part of one network read waits for its list
    still delivers the rest of that read: the asyncio reader feeds it in
    batches of about 8 KiB, and the first packet (three long lines) fills one.
    """
    big = b"".join(
        uat(1 + n / 10, f"x{n}", NEW if n == 2 else 1000, "T" * 2800) for n in range(3)
    )
    rest = uat(1.5, "s", 1000)
    one_read = len(packet(1, big)) + len(packet(1, rest))
    whole_read(mode, monkeypatch, one_read)
    sizes = received_sizes(mode, monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("slow")]))
    steps: list = [Wait("go"), ("stdout", big), ("stdout", rest)]
    # coalesce: both packets go out in one write
    logcat = ShellScript(steps=[*steps, Wait("blocked", live=True)], coalesce=True)
    s = begin(server, mode, ~Package(A), logcat=logcat)
    server.release("go")
    assert server.wait_reached("slow", GUARD)
    s.stop()
    items = list(s.items())
    summary = s.join(GUARD).devices[0]
    assert one_read in sizes  # the two packets came in one network read
    assert shape(items) == ["x0", "x1", "x2", "s"]
    assert (summary.unattributed, summary.gaps) == (1, 0)


def test_a_reads_time_for_its_list_counts_from_when_its_bytes_arrived(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read's stderr is logged after its bytes arrived; a slow log handler
    uses up 1.2 s of the read's 2 s, so too little is left for a list."""
    slow = 1.2

    class Slow(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if "wrote to stderr" in record.getMessage():
                time.sleep(slow)

    handler = Slow()
    logger = logging.getLogger("logprobe")
    logger.addHandler(handler)
    monkeypatch.setattr(logger, "level", logging.WARNING)
    line = uat(1, "x", NEW)
    one_read = len(packet(2, b"slow\n")) + len(packet(1, line))
    whole_read(mode, monkeypatch, one_read)
    sizes = received_sizes(mode, monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), pm_list({A: APP_A, B: NEW}))
    steps: list = [Wait("go"), ("stderr", b"slow\n"), ("stdout", line)]
    logcat = ShellScript(steps=[*steps, Wait("blocked", live=True)], coalesce=True)
    try:
        s = begin(server, mode, ~Package(A), logcat=logcat)
        server.release("go")
        items = s.items()
        with kill_if_hung(s):
            got = [next(items)]
        assert finish(s, items) == []
    finally:
        logger.removeHandler(handler)
    assert one_read in sizes
    assert shape(got) == ["x"]
    assert len(records(server, PM)) == 1  # less than a second left: no list
    assert s.summary.devices[0].unattributed == 1


def test_a_regular_list_that_hangs_fails_after_the_command_limit(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(attributor_module, "RECHECK_INTERVAL", 0.3)
    monkeypatch.setattr(_attribution, "LIST_WAIT", 0.2)  # a read's limit only
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 0.6)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("hang")]))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("hang", GUARD)
    began = time.monotonic()
    assert server.wait_done(records(server, PM)[1].index, GUARD)
    took = time.monotonic() - began
    assert 0.6 - TICK <= took <= 0.6 + PROMPT
    wait_until(lambda: attributor_of(s).blind)  # the reader took its outcome
    finish(s)
    assert logged(caplog, LIST_FAILED) == [
        "could not list the packages of a (the command 'pm list packages -U' did "
        "not finish within 0.6 seconds); lines whose app is not known are counted "
        "as unattributed until the next list in 0.3 s"
    ]


def test_a_regular_list_may_take_longer_than_a_read_may_wait(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regular list does not pause reading, so it has the time of any
    device command, not the time a read may wait for a list."""
    monkeypatch.setattr(attributor_module, "RECHECK_INTERVAL", 0.3)
    monkeypatch.setattr(_attribution, "LIST_WAIT", 0.2)
    server.add_sequence(PM, pm_list({A: APP_A}), pm_list({A: NEW}, Wait("slow")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("slow", GUARD)
    no_more_regular(monkeypatch)
    time.sleep(0.4)  # twice what a read may wait
    server.release("slow")
    assert server.wait_done(records(server, PM)[1].index, GUARD)
    items = s.items()
    with kill_if_hung(s):
        wait_until(lambda: attributor_of(s)._app_ids == {A: NEW})
        server.inject(uat(1, "new", NEW))
        got = next(items)
    assert isinstance(got, LogEntry)
    assert (got.message, got.package) == ("new", A)
    assert finish(s, items) == []
    assert not attributor_of(s).blind
    assert len(records(server, PM)) == 2


def test_the_regular_list_keeps_the_pacing(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 0.4)
    monkeypatch.setattr(attributor_module, "RECHECK_INTERVAL", 0.05)
    s = begin(server, mode, Package(A), uids={A: APP_A})
    wait_until(lambda: len(records(server, PM)) >= 4)
    finish(s)
    starts = command_starts(server, PM)
    gaps = [later - earlier for earlier, later in itertools.pairwise(starts)]
    assert min(gaps) >= 0.4 - COMMAND_JITTER


def test_a_flush_marker_in_a_read_whose_list_hangs_times_out(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.add_sequence(PM, pm_list({}), ShellScript([Wait("slow")]))

    def echo(tag: str, message: str) -> bytes:
        marker = uat(5, message, 1000, tag)
        return uat(4, "before", NEW) + marker + uat(6, "after", NEW)

    server.echo_logged = echo
    s = begin(server, mode, ~Package(C))
    assert server.wait_reached("live", GUARD)
    requested = time.monotonic()
    s.stop(flush=1.0)
    items = list(s.items())
    summary = s.join(GUARD)
    assert time.monotonic() - requested <= 1.0 + PROMPT
    assert shape(items) == ["before"]
    device = summary.devices[0]
    assert (device.flush, device.unattributed) == ("timed_out", 1)


def test_a_flush_does_not_wait_for_a_regular_list_that_hangs(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The regular list starts with the flush and hangs; the marker comes back
    and the stream ends without waiting for the list, whose outcome is lost."""
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("slow")]))
    cores: list[Any] = []

    def due(_self: PackageAttributor, _now: float) -> bool:
        return (
            bool(cores) and cores[0].flush is not None and len(records(server, PM)) == 1
        )

    monkeypatch.setattr(PackageAttributor, "list_due", due)
    s = begin(server, mode, Package(A))
    cores.append(s._core)
    assert server.wait_reached("live", GUARD)
    s.stop(flush=GUARD)
    assert server.wait_reached("slow", GUARD)  # after the marker was written
    ((tag, message),) = server.logged
    requested = time.monotonic()
    server.inject(uat(5, message, 1000, tag))  # the marker comes back
    summary = s.join(GUARD).devices[0]
    assert time.monotonic() - requested <= PROMPT
    assert len(records(server, PM)) == 2
    assert server.wait_done(records(server, PM)[1].index, GUARD)
    assert summary.flush == "done"
    assert not attributor_of(s).blind
    assert logged(caplog, LIST_FAILED) == []


def test_an_adb_error_from_a_list_while_reading_counts_as_a_failed_list(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    request = f'shell,v2,raw:export ANDROID_LOG_TAGS=""; exec {PM}'
    s = begin(server, mode, ~Package(A), uids={A: APP_A})
    server.fail[request] = "device offline"  # from the second list on
    assert server.wait_reached("live", GUARD)
    items = s.items()
    server.inject(uat(1, "n1", NEW))
    with kill_if_hung(s):
        got = [next(items)]
        server.inject(uat(2, "n2", NEW2))  # the device is blind now: no list
        got.append(next(items))
    assert finish(s, items) == []
    assert shape(got) == ["n1", "n2"]
    assert server.requests.count(request) == 2
    assert attributor_of(s).blind
    summary = s.summary.devices[0]
    assert (summary.error, summary.unattributed) == (None, 2)
    (warning,) = logged(caplog, LIST_FAILED)
    assert "'pm list packages -U' failed (" in warning
    assert len(logged(caplog, UNATTRIBUTED)) == 1


def test_an_absent_app_id_stays_absent_across_a_list_that_does_not_name_it(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.add_sequence(PM, pm_list({}), pm_list({}), pm_list({B: NEW2}))
    s = begin(server, mode, ~Package(A))
    assert server.wait_reached("live", GUARD)
    items = s.items()
    with kill_if_hung(s):
        server.inject(uat(1, "n1", NEW))  # the second list: NEW is absent
        got = [next(items)]
        server.inject(uat(2, "m", NEW2))  # the third list names NEW2, not NEW
        got.append(next(items))
        server.inject(uat(3, "n2", NEW))  # still absent: no fourth list
        got.append(next(items))
    assert finish(s, items) == []
    assert shape(got) == ["n1", "m", "n2"]
    assert len(records(server, PM)) == 3
    assert s.summary.devices[0].unattributed == 2  # n1, n2: app not checked


def test_a_flush_shorter_than_the_pacing_wait_ends_the_wait_at_once(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 0.9)
    pacing = threading.Event()
    original = PackageAttributor.ready_at

    def watched(self: PackageAttributor) -> float:
        pacing.set()
        return original(self)

    monkeypatch.setattr(PackageAttributor, "ready_at", watched)
    server.add_sequence(PM, pm_list({}), pm_list({B: NEW}))
    server.echo_logged = lambda tag, message: uat(5, message, 1000, tag)
    s = begin(server, mode, ~Package(C))
    assert server.wait_reached("live", GUARD)
    server.inject(uat(1, "n", NEW))
    assert pacing.wait(GUARD)
    requested = time.monotonic()
    s.stop(flush=0.3)
    items = list(s.items())
    summary = s.join(GUARD).devices[0]
    assert time.monotonic() - requested <= 0.3 + PROMPT
    assert shape(items) == ["n"]
    assert len(records(server, PM)) == 1
    assert (summary.flush, summary.unattributed) == ("done", 1)
    assert logged(caplog, UNATTRIBUTED) == [
        "a: lines whose app could not be determined are counted as unattributed "
        "(first: a deadline of the flush or of the start marker passed while it "
        "waited for the package list)"
    ]


@pytest.mark.parametrize("request_name", ["stop", "kill"])
@pytest.mark.parametrize("command", ["date +%s", PM])
def test_a_stop_or_kill_during_the_clock_or_the_start_list_ends_the_start(
    server: FakeAdbServer, mode: Mode, command: str, request_name: str
) -> None:
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    server.oneoff[PM] = pm_list({A: APP_A})
    server.oneoff[command] = ShellScript([Wait("gate")])
    s = mode.device_stream(device, package=A)

    def requester() -> None:
        assert server.wait_reached("gate", GUARD)
        getattr(s, request_name)()

    thread = threading.Thread(target=requester)
    thread.start()
    assert s.start() is s
    thread.join(GUARD)
    assert programs(server) == (
        ["date"] if command.startswith("date") else ["date", "pm"]
    )
    assert s.join(GUARD).devices[0].error is None
    assert list(s) == []


def test_a_hanging_start_list_is_cut_at_its_limit_and_leaves_the_device_blind(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 0.5)
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    server.oneoff[PM] = ShellScript([Wait("hang")])
    server.add_sequence("logcat", staying(("stdout", uat(-1, "x", NEW))))
    began = time.monotonic()
    s = mode.device_stream(device, ~Package(A)).start()
    assert 0.5 - TICK <= time.monotonic() - began <= 0.5 + LATE_START
    assert attributor_of(s).blind
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == ["x"]
    assert s.summary.devices[0].unattributed == 1
    assert logged(caplog, LIST_FAILED) == [
        "could not list the packages of a (the command 'pm list packages -U' did "
        "not finish within the 0.5 seconds the start gives the list); lines whose "
        "app is not known are counted as unattributed until the next list in 30 s"
    ]


# A start does more than the list; this bounds the rest on a slow machine.
LATE_START = 1.5


# -- The start ---------------------------------------------------------------------


@pytest.mark.parametrize("since", [None, "now"])
def test_start_reads_the_clock_and_the_list_after_the_api_level(
    server: FakeAdbServer, mode: Mode, since: str | None
) -> None:
    devices = attach(server, "a", "b")
    server.answer("date +%s", CLOCK)
    server.answer("getprop", b"36\n")
    server.add_sequence(PM, pm_list({A: APP_A}), serial="a")
    server.add_sequence(
        PM, ShellScript([("stdout", b"Error: Unknown option: -U\n")]), serial="b"
    )
    server.add_sequence(
        DUMPSYS,
        ShellScript([("stdout", b"  Package [x.y] (1):\n    userId=10001\n")]),
        serial="b",
    )
    for serial in ("a", "b"):
        server.add_sequence("logcat", live(f"live-{serial}"), serial=serial)
    s = mode.stream(devices, package=A, since=since, detect_skips=True).start()
    s.stop()
    s.join(GUARD)
    if since is None:
        a = ["features", "getprop", "date", "pm"]
        b = ["features", "getprop", "date", "pm", "dumpsys"]
    else:
        a = ["features", "getprop", "pm", "date", "log"]
        b = ["features", "getprop", "pm", "dumpsys", "date", "log"]
    expected = [(w, "a") for w in a] + [(w, "b") for w in b]
    expected += [("sh", "a"), ("sh", "b"), ("logcat", "a"), ("logcat", "b")]
    assert _start_steps(server) == expected
    for unit in s._core.units:
        assert unit.attributor is not None
        assert unit.attributor.listed
        assert unit.attributor.boundary == (
            None if since else float(int(BASE.timestamp()))
        )


def test_a_clock_that_cannot_be_read_leaves_the_boundary_unset(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="logprobe")
    (device,) = attach(server, "a")
    server.answer("date +%s", b"", exit_status=1)
    server.oneoff[PM] = pm_list({A: APP_A})
    server.add_sequence("logcat", live())
    s = mode.device_stream(device, package=A).start()
    assert attributor_of(s).boundary is None
    finish(s)
    assert logged(caplog, "could not read the clock") == [
        "could not read the clock of a (exit status 1); app lines of removed "
        "packages in the backlog are checked against a new list"
    ]
