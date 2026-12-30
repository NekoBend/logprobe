"""Streams with a condition on the app: the timing of the lists, the start clock.

See `tests/test_stream_packages.py` for how these tests are set up."""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from logprobe import (
    Device,
    DeviceFailed,
    Gap,
    LogEntry,
    LogprobeError,
    Package,
    Tag,
    _aadb,
    _astream,
    _attribution,
    _marks,
    _stream,
)
from logprobe._attribution import PackageAttributor
from logprobe._attribution import attributor as attributor_module
from tests.fake_adb_server import (
    FakeAdbServer,
    ShellScript,
    Wait,
    packet,
)
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_packages_support import (
    APP_A,
    CLOCK,
    COMMAND_JITTER,
    DUMPSYS,
    LIST_FAILED,
    NEW,
    PM,
    A,
    B,
    C,
    attributor_of,
    begin,
    command_starts,
    finish,
    live,
    logged,
    loop_tasks,
    no_more_regular,
    pm_list,
    programs,
    records,
    regular_soon,
    uat,
    waiting_for_regular,
)
from tests.stream_packages_support import no_threads_left as no_threads_left
from tests.stream_packages_support import quick as quick
from tests.stream_skips_support import (
    received_sizes,
    whole_read,
)
from tests.stream_support import (
    GUARD,
    attach,
    kill_if_hung,
    wait_until,
)
from tests.test_stream_resume import run, shape, staying

if TYPE_CHECKING:
    from logprobe import AsyncLogStream
    from tests.fake_adb_server import Step
    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


# -- Timing of the lists, and what a read may use ------------------------------


def taken(s: StreamLike) -> bool:
    """Whether no regular list of device ``a`` is left for the reader to take."""
    unit = s._core.units[0]
    return unit.listing is None and getattr(unit, "alisting", None) is None


def slow_list_cleanup(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    """Make the asyncio list task hang, and take ``seconds`` to end once cancelled."""

    async def hanging(*_args: object) -> None:
        try:
            await asyncio.sleep(GUARD)
        except asyncio.CancelledError:
            await asyncio.sleep(seconds)
            raise

    patch_astream(monkeypatch, "_run_listing", hanging)


def test_the_pacing_counts_from_the_first_command_of_a_regular_list(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regular list's runner starts its command 0.3 s after the list
    began; a read's own list right after it keeps 0.4 s from that command,
    as the fake sees the commands."""
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 0.4)
    regular_soon(monkeypatch)
    run_commands = _stream._run_list_commands
    run_listing = _astream._run_listing

    def late(*args: Any) -> None:  # noqa: ANN401
        time.sleep(0.3)
        run_commands(*args)

    async def alate(*args: Any) -> None:  # noqa: ANN401
        await asyncio.sleep(0.3)
        await run_listing(*args)

    patch_stream(monkeypatch, "_run_list_commands", late)
    patch_astream(monkeypatch, "_run_listing", alate)
    server.add_sequence(
        PM, pm_list({A: APP_A}), pm_list({A: APP_A}), pm_list({A: APP_A, B: NEW})
    )
    s = begin(server, mode, Package(A, B))
    wait_until(lambda: len(records(server, PM)) == 2)
    no_more_regular(monkeypatch)
    assert server.wait_done(records(server, PM)[1].index, GUARD)
    items = s.items()
    with kill_if_hung(s):
        wait_until(lambda: taken(s))
        server.inject(uat(1, "n", NEW))
        first = next(items)
    assert isinstance(first, LogEntry)
    assert (first.message, first.package) == ("n", B)
    assert finish(s, items) == []
    starts = command_starts(server, PM)
    assert len(starts) == 3
    assert starts[2] - starts[1] >= 0.4 - COMMAND_JITTER


def test_a_read_waits_for_the_recovery_list_while_the_device_is_blind(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The start list failed; the line of a new app arrives while the next
    list runs, and waits for it (no list of its own: the device is blind)."""
    regular_soon(monkeypatch)
    waiting = waiting_for_regular(monkeypatch)
    server.add_sequence(
        PM, ShellScript([], exit_status=1), pm_list({A: NEW}, Wait("recovery"))
    )
    s = begin(server, mode, Package(A))
    assert attributor_of(s).blind
    assert server.wait_reached("recovery", GUARD)
    no_more_regular(monkeypatch)
    server.inject(uat(1, "new", NEW))
    assert waiting.wait(GUARD)
    assert s._core.outbox.pending_lines == 0
    server.release("recovery")
    items = s.items()
    with kill_if_hung(s):
        first = next(items)
    assert isinstance(first, LogEntry)
    assert (first.message, first.package) == ("new", A)
    assert finish(s, items) == []
    assert len(records(server, PM)) == 2
    assert s.summary.devices[0].unattributed == 0


def test_a_blind_device_starts_no_list_for_a_read_after_the_recovery_list_fails(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)
    waiting = waiting_for_regular(monkeypatch)
    failing = ShellScript([Wait("recovery")], exit_status=1)
    server.add_sequence(PM, ShellScript([], exit_status=1), failing)
    s = begin(server, mode, Package(A) | Tag("keep"))
    assert server.wait_reached("recovery", GUARD)
    no_more_regular(monkeypatch)
    server.inject(uat(1, "new", NEW) + uat(1.5, "k", NEW, "keep"))
    assert waiting.wait(GUARD)
    server.release("recovery")
    items = s.items()
    with kill_if_hung(s):
        first = next(items)
    assert shape([first]) == ["k"]
    assert finish(s, items) == []
    assert len(records(server, PM)) == 2  # no list of the read's own
    assert s.summary.devices[0].unattributed == 1  # new


def test_a_list_for_a_read_whose_answer_is_ready_after_the_flush_deadline_fails(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The read's list answers within the flush budget, but its output is
    ready only after it (a slow parse): the list is not used for the read
    and counts as failed."""
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}, Wait("slow")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("live", GUARD)
    server.inject(uat(1, "new", NEW))
    assert server.wait_reached("slow", GUARD)
    take = _attribution.ListJob.take

    def slow_take(job: _attribution.ListJob, *args: Any) -> None:  # noqa: ANN401
        time.sleep(0.5)  # past the flush deadline
        take(job, *args)

    monkeypatch.setattr(_attribution.ListJob, "take", slow_take)
    s.stop(flush=0.2)
    server.release("slow")
    with kill_if_hung(s):
        items = list(s.items())
    summary = s.join(GUARD).devices[0]
    assert items == []  # judged without a list: not A's
    assert (summary.unattributed, summary.flush) == (1, "timed_out")
    assert attributor_of(s).blind
    (warning,) = logged(caplog, LIST_FAILED)
    assert "'pm list packages -U' was cut at a time limit of the stream" in warning


def test_a_regular_list_ready_after_the_reads_deadline_waits_for_the_next_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regular list ends while the reader is held after a read arrived,
    until that read's time for a list has passed: the read is judged without
    it, and the list applies from the next network read."""
    monkeypatch.setattr(_attribution, "LIST_WAIT", 0.3)  # below LIST_MIN_TIME
    regular_soon(monkeypatch)
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}, Wait("regular")))
    held: list[bool] = []
    decode = _stream._decode
    queue_read = _astream._queue_read

    def held_decode(*args: Any) -> Any:  # noqa: ANN401
        _core, _run, unit, _data, received = args
        if not held:  # wait for the list's thread, then for the read's time
            held.append(True)
            unit.listing.thread.join(GUARD)
            time.sleep(max(received + 0.3 - time.perf_counter(), 0) + 0.05)
        return decode(*args)

    async def held_queue(*args: Any) -> None:  # noqa: ANN401
        _core, unit, run, _chunks, batch = args
        if batch is not None and not held:
            held.append(True)
            await asyncio.wait((unit.alisting.task,), timeout=GUARD)
            late = run.stream.received_at + 0.3 - time.perf_counter()
            await asyncio.sleep(max(late, 0) + 0.05)
        await queue_read(*args)

    s = begin(server, mode, Package(A))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    patch_stream(monkeypatch, "_decode", held_decode)
    patch_astream(monkeypatch, "_queue_read", held_queue)
    wait_until(lambda: server.inject(uat(1, "first", NEW)) == 1)
    # As in the test below: the list may end only once the reader has the
    # read, or it could be handed over before the read arrived.
    wait_until(lambda: held)
    server.release("regular")
    items = s.items()
    with kill_if_hung(s):
        wait_until(lambda: taken(s))
        server.inject(uat(2, "second", NEW))
        got = next(items)
    assert isinstance(got, LogEntry)
    assert (got.message, got.package) == ("second", A)
    assert finish(s, items) == []
    assert len(records(server, PM)) == 2
    assert s.summary.devices[0].unattributed == 1  # first


def test_a_regular_list_that_ends_during_a_network_read_waits_for_the_next_one(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regular list (A reinstalled, its old uid given to B) ends while the
    first packet of one network read is queued; the second packet of that
    read is still judged with the list before it, in both readers."""
    if mode.is_async and sys.platform == "win32":
        pytest.skip("a proactor loop may split the one write into several reads")
    regular_soon(monkeypatch)
    filler = b"".join(uat(1 + n / 10, f"x{n}", 1000, "T" * 2800) for n in range(3))
    late = uat(1.5, "late")
    one_read = len(packet(1, filler)) + len(packet(1, late))
    whole_read(mode, monkeypatch, one_read)
    sizes = received_sizes(mode, monkeypatch)
    server.add_sequence(
        PM, pm_list({A: APP_A}), pm_list({A: NEW, B: APP_A}, Wait("regular"))
    )
    steps: list = [Wait("go"), ("stdout", filler), ("stdout", late)]
    logcat = ShellScript(steps=[*steps, Wait("blocked", live=True)], coalesce=True)
    held: list[bool] = []
    decode = _stream._decode
    queue_read = _astream._queue_read

    def held_decode(*args: Any) -> Any:  # noqa: ANN401
        unit = args[2]
        if not held and unit.listing is not None:
            held.append(True)
            unit.listing.thread.join(GUARD)  # the list ended during the receive
        return decode(*args)

    async def held_queue(*args: Any) -> None:  # noqa: ANN401
        await queue_read(*args)
        _core, unit, _run, _chunks, batch = args
        if batch is not None and not held and unit.alisting is not None:
            held.append(True)  # the list ends between the read's two batches
            await asyncio.wait((unit.alisting.task,), timeout=GUARD)

    patch_stream(monkeypatch, "_decode", held_decode)
    patch_astream(monkeypatch, "_queue_read", held_queue)
    s = begin(server, mode, Package(A), logcat=logcat)
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    server.release("go")
    # The list may end only once the reader has the read: held_decode pauses
    # before decoding it, held_queue after the first batch, until the list
    # ended. Released any earlier, the list could end before the read arrived
    # and be handed over first, and the whole read would be judged with the
    # new list.
    wait_until(lambda: bool(held))
    server.release("regular")
    items = s.items()
    with kill_if_hung(s):
        got = next(items)
    assert held
    assert one_read in sizes  # the two packets came in one network read
    assert isinstance(got, LogEntry)
    assert (got.message, got.package) == ("late", A)
    with kill_if_hung(s):
        wait_until(lambda: taken(s))
    assert finish(s, items) == []
    assert s.summary.devices[0].unattributed == 1  # late, by the reinstall


@pytest.mark.parametrize(
    ("first", "second", "blocking", "asyncio_"),
    [
        ({A: APP_A}, {A: NEW}, (["new"], 3), (["old0", "old1", "old2", "new"], 3)),
        (
            {C: APP_A},
            {A: APP_A, B: NEW},
            (["old0", "old1", "old2", "new"], 0),
            (["new"], 3),
        ),
    ],
    ids=["reinstall", "uid-given-again"],
)
def test_a_read_that_waits_for_the_regular_list_may_be_judged_with_two_lists(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    first: dict[str, int],
    second: dict[str, int],
    blocking: tuple[list[str], int],
    asyncio_: tuple[list[str], int],
) -> None:
    """One network read: three lines of APP_A that fill an asyncio batch, then
    a line of an app id the first list does not name, which waits for the
    regular list that runs. The blocking reader judges the whole receive with
    the new list; the asyncio reader judges the first batch at once with the
    old one. Either way every line judged with a list that the new one shows
    was outdated is counted."""
    regular_soon(monkeypatch)
    waiting = waiting_for_regular(monkeypatch)
    old = b"".join(uat(1 + n / 10, f"old{n}", APP_A, "T" * 2800) for n in range(3))
    new = uat(1.5, "new", NEW)
    one_read = len(packet(1, old)) + len(packet(1, new))
    whole_read(mode, monkeypatch, one_read)
    sizes = received_sizes(mode, monkeypatch)
    server.add_sequence(PM, pm_list(first), pm_list(second, Wait("regular")))
    steps: list = [Wait("go"), ("stdout", old), ("stdout", new)]
    logcat = ShellScript(steps=[*steps, Wait("blocked", live=True)], coalesce=True)
    s = begin(server, mode, Package(A, B), logcat=logcat)
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    server.release("go")
    assert waiting.wait(GUARD)
    server.release("regular")
    items = s.items()
    got: list[LogEntry | Gap | DeviceFailed] = []
    with kill_if_hung(s):
        while not got or shape(got)[-1] != "new":
            got.append(next(items))
    assert finish(s, items) == []
    assert one_read in sizes  # the two packets came in one network read
    delivered, counted = asyncio_ if mode.is_async else blocking
    assert shape(got) == delivered
    assert s.summary.devices[0].unattributed == counted
    assert len(records(server, PM)) == 2


def test_a_flush_that_times_out_during_a_list_still_delivers_the_rest_of_the_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One network read: the first packet fills an asyncio batch and its line
    of a new app waits for a list until the flush budget runs out. The second
    packet (a line and a notice that makes a gap) is still delivered."""
    big = b"".join(
        uat(1 + n / 10, f"x{n}", NEW if n == 1 else 1000, "T" * 2800) for n in range(3)
    )
    notice = "uid=10077(com.example.x) expire 3 lines"
    rest = uat(1.5, "s", 1000) + uat(1.6, notice, 1000, "chatty")
    whole_read(mode, monkeypatch, len(packet(1, big)) + len(packet(1, rest)))
    server.add_sequence(PM, pm_list({A: APP_A}), pm_list({A: APP_A}, Wait("slow")))
    steps: list = [Wait("go"), ("stdout", big), ("stdout", rest)]
    logcat = ShellScript(steps=[*steps, Wait("blocked", live=True)], coalesce=True)
    s = begin(server, mode, ~Package(A), logcat=logcat)
    server.release("go")
    assert server.wait_reached("slow", GUARD)
    s.stop(flush=0.3)
    with kill_if_hung(s):
        items = list(s.items())
    summary = s.join(GUARD).devices[0]
    assert shape(items) == [
        "x0",
        "x1",
        "x2",
        "s",
        "device_reported/notice",
        notice,
    ]
    assert (summary.flush, summary.unattributed, summary.gaps) == ("timed_out", 1, 1)


def held_tending(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """An event that, once set, keeps either reader from looking at the
    regular list while it reads, as if the list ended after its last look."""
    hold = threading.Event()
    for module in (_stream, _astream):
        original = module._tend_listing

        def tend(core: Any, unit: Any, original: Any = original) -> None:  # noqa: ANN401
            if not hold.is_set():
                original(core, unit)

        if module is _stream:
            patch_stream(monkeypatch, "_tend_listing", tend)
        else:
            patch_astream(monkeypatch, "_tend_listing", tend)
    return hold


def list_ended(s: StreamLike) -> bool:
    """Whether the regular list of device ``a`` ended and is not taken yet."""
    unit = s._core.units[0]
    listing = getattr(unit, "alisting", None)
    if listing is not None:
        return listing.task.done()
    return unit.listing is not None and not unit.listing.thread.is_alive()


@pytest.mark.parametrize("ending", ["flush", "stop"])
def test_a_regular_list_that_ended_by_the_readers_end_still_counts(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    ending: str,
) -> None:
    """A moved to uid NEW, which C had. A's line is judged with the old list
    while the regular list, which shows the move, runs; that list ends after
    the reader's last look, and then the flush marker comes back (or the
    stream is stopped). The reader hands the list over as it ends, so the
    line is counted."""
    regular_soon(monkeypatch)
    hold = held_tending(monkeypatch)
    server.add_sequence(PM, pm_list({C: NEW}), pm_list({A: NEW}, Wait("regular")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    hold.set()
    # logcat registers its live point apart from the package command
    wait_until(lambda: server.inject(uat(1, "a", NEW)) == 1)
    wait_until(lambda: attributor_of(s)._counts.others.get(NEW) == 1)
    server.release("regular")
    wait_until(lambda: list_ended(s))
    if ending == "flush":
        s.stop(flush=GUARD)
        wait_until(lambda: bool(server.logged))
        ((tag, message),) = server.logged
        server.inject(uat(5, message, 1000, tag))
    else:
        s.stop()
    with kill_if_hung(s):
        assert list(s.items()) == []
    summary = s.join(GUARD).devices[0]
    assert summary.flush == ("done" if ending == "flush" else "not_requested")
    assert summary.unattributed == 1
    assert logged(caplog, f"{A} appeared under uid {NEW}: 1 lines") != []


def test_a_failing_handover_of_the_list_at_the_readers_end_ends_the_stream(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regular list ends after the reader's last look, and handing it over
    as the reader ends fails (a bug): the stream ends with that failure
    instead of leaving the consumer waiting for the device's end."""
    regular_soon(monkeypatch)
    hold = held_tending(monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), pm_list({A: APP_A}, Wait("regular")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    hold.set()

    def broken(*_args: object) -> None:
        msg = "a bug in list_done"
        raise RuntimeError(msg)

    monkeypatch.setattr(PackageAttributor, "list_done", broken)
    server.release("regular")
    wait_until(lambda: list_ended(s))
    s.stop()
    with (
        kill_if_hung(s),
        pytest.raises(LogprobeError, match="a bug in list_done") as caught,
    ):
        list(s.items())
    assert caught.value.code == "internal_error"
    with pytest.raises(LogprobeError, match="a bug in list_done"):
        s.join(GUARD)


def test_a_failing_handover_after_the_readers_own_error_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    unit = cast("Any", SimpleNamespace(serial="a"))
    own = LogprobeError("device_disconnected", "the device went away")
    assert _stream._settle_failed(unit, own, RuntimeError("a bug")) is own
    (record,) = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert record.getMessage() == (
        "a: handing over the regular package list failed as the reader ended"
    )
    assert isinstance(record.exc_info, tuple)
    assert str(record.exc_info[1]) == "a bug"


class FailingHandler(logging.Handler):
    """A log handler that fails on every WARNING or worse, as a broken one may."""

    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.failed = 0

    def emit(self, record: logging.LogRecord) -> None:
        self.failed += 1
        msg = f"the log handler failed on {record.getMessage()!r}"
        raise OSError(msg)


def test_a_failing_log_handler_at_the_readers_end_keeps_the_readers_error(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A moved to uid NEW, which C had, and the regular list that shows it
    ends after the reader's last look; then the connection drops, so the
    reader ends with its own error. Handing the list over logs a WARNING that
    the log handler fails on, and logging that failure fails as well: the
    consumer still gets the reader's error instead of waiting for the
    device's end."""
    regular_soon(monkeypatch)
    hold = held_tending(monkeypatch)
    server.add_sequence(PM, pm_list({C: NEW}), pm_list({A: NEW}, Wait("regular")))
    dropping = ShellScript(steps=[Wait("live", live=True)], exit_status=None)
    s = begin(server, mode, Package(A), logcat=dropping, reconnect=0.0)
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    hold.set()
    wait_until(lambda: server.inject(uat(1, "a", NEW)) == 1)
    wait_until(lambda: attributor_of(s)._counts.others.get(NEW) == 1)
    server.release("regular")
    wait_until(lambda: list_ended(s))
    handler = FailingHandler()
    logger = logging.getLogger("logprobe")
    logger.addHandler(handler)
    try:
        server.release("live")  # the connection drops
        with kill_if_hung(s), pytest.raises(LogprobeError) as caught:
            list(s.items())
        with pytest.raises(LogprobeError) as joined:
            s.join(GUARD)
    finally:
        logger.removeHandler(handler)
    assert caught.value.code == "device_lost"
    assert joined.value is caught.value
    assert handler.failed == 2  # the list's WARNING, then the handover's ERROR


def test_a_regular_list_that_failed_by_the_readers_stop_is_not_taken(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failed list would only make the device blind as the reader stops."""
    regular_soon(monkeypatch)
    hold = held_tending(monkeypatch)
    failing = ShellScript([Wait("regular"), ("stderr", b"boom\n")], exit_status=1)
    server.add_sequence(PM, pm_list({A: APP_A}), failing)
    s = begin(server, mode, Package(A))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    hold.set()
    server.release("regular")
    wait_until(lambda: list_ended(s))
    s.stop()
    with kill_if_hung(s):
        assert list(s.items()) == []
    s.join(GUARD)
    assert not attributor_of(s).blind
    assert logged(caplog, LIST_FAILED) == []


def test_a_regular_list_that_ended_by_a_kill_is_not_taken(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """As in the test of a list that ended by the reader's end, but the stream
    is killed: nothing is judged or counted after a kill."""
    regular_soon(monkeypatch)
    hold = held_tending(monkeypatch)
    server.add_sequence(PM, pm_list({C: NEW}), pm_list({A: NEW}, Wait("regular")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    hold.set()
    # logcat registers its live point apart from the package command
    wait_until(lambda: server.inject(uat(1, "a", NEW)) == 1)
    wait_until(lambda: attributor_of(s)._counts.others.get(NEW) == 1)
    server.release("regular")
    wait_until(lambda: list_ended(s))
    s.kill()
    with kill_if_hung(s):
        assert list(s.items()) == []
    assert s.join(GUARD).devices[0].unattributed == 0
    assert logged(caplog, "appeared under uid") == []


def test_a_regular_list_that_failed_unexpectedly_by_the_readers_end_is_logged(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The helper of the regular list failed (a bug) after the reader's last
    look: the reader leaves it to be logged as it ends, not handed over."""
    regular_soon(monkeypatch)
    hold = held_tending(monkeypatch)
    started = threading.Event()
    go = threading.Event()
    ago = asyncio.Event()  # set on the stream's loop

    def bug(*_args: object) -> None:
        started.set()
        go.wait(GUARD)
        msg = "a bug in the list"
        raise RuntimeError(msg)

    async def abug(*_args: object) -> None:
        started.set()
        await ago.wait()
        msg = "a bug in the list"
        raise RuntimeError(msg)

    async def let_abug_go() -> None:
        ago.set()

    patch_stream(monkeypatch, "_run_list_commands", bug)
    patch_astream(monkeypatch, "_run_listing", abug)
    s = begin(server, mode, Package(A), uids={A: APP_A})
    assert started.wait(GUARD)
    no_more_regular(monkeypatch)
    hold.set()
    go.set()
    if mode._loop is not None:
        mode._loop.call(let_abug_go())
    wait_until(lambda: list_ended(s))
    assert finish(s) == []
    (record,) = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert record.getMessage() == (
        "a: the regular package list failed after the reader had ended"
    )
    assert isinstance(record.exc_info, tuple)
    assert str(record.exc_info[1]) == "a bug in the list"
    assert s.summary.devices[0].error is None


def test_a_failing_log_handler_on_a_failed_list_at_the_readers_end_ends_it(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """As in the test of a list helper that failed unexpectedly, but the log
    handler fails on the ERROR that reports it: the reader still ends, so the
    iteration ends instead of waiting for the device's end, and the failure
    does not reach the event loop either."""
    regular_soon(monkeypatch)
    hold = held_tending(monkeypatch)
    started = threading.Event()
    go = threading.Event()
    ago = asyncio.Event()  # set on the stream's loop

    def bug(*_args: object) -> None:
        started.set()
        go.wait(GUARD)
        msg = "a bug in the list"
        raise RuntimeError(msg)

    async def abug(*_args: object) -> None:
        started.set()
        await ago.wait()
        msg = "a bug in the list"
        raise RuntimeError(msg)

    async def let_abug_go() -> None:
        ago.set()

    patch_stream(monkeypatch, "_run_list_commands", bug)
    patch_astream(monkeypatch, "_run_listing", abug)
    s = begin(server, mode, Package(A), uids={A: APP_A})
    assert started.wait(GUARD)
    no_more_regular(monkeypatch)
    hold.set()
    go.set()
    if mode._loop is not None:
        mode._loop.call(let_abug_go())
    wait_until(lambda: list_ended(s))
    handler = FailingHandler()
    logger = logging.getLogger("logprobe")
    logger.addHandler(handler)
    try:
        s.stop()
        with kill_if_hung(s):
            assert list(s.items()) == []
        s.join(GUARD)
    finally:
        logger.removeHandler(handler)
    assert handler.failed == 1
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []
    assert s.summary.devices[0].error is None


@pytest.mark.parametrize("mode", ["async"], indirect=True)
def test_an_asyncio_reader_awaits_its_dropped_list_before_it_ends(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)
    slow_list_cleanup(monkeypatch, 0.1)
    tasks_before = loop_tasks(mode)
    s = begin(server, mode, Package(A), uids={A: APP_A})
    wait_until(lambda: "logprobe-list-a" in loop_tasks(mode))
    inner = cast("AsyncLogStream", mode.unwrap(s))
    assert mode._loop is not None
    s.stop()

    async def joined() -> set[str]:
        await inner.join(GUARD)
        current = asyncio.current_task()
        return {t.get_name() for t in asyncio.all_tasks() if t is not current}

    assert mode._loop.call(joined()) == tasks_before  # right after, same task


@pytest.mark.parametrize("mode", ["async"], indirect=True)
def test_a_cancelled_exit_from_async_with_still_ends_the_list_tasks(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The task that leaves ``async with`` is cancelled while it joins a
    killed stream: the list task, whose cleanup takes a while, is done when
    the cancellation reaches the caller."""
    regular_soon(monkeypatch)
    slow_list_cleanup(monkeypatch, 0.1)
    s = begin(server, mode, Package(A), uids={A: APP_A})
    wait_until(lambda: "logprobe-list-a" in loop_tasks(mode))
    inner = cast("AsyncLogStream", mode.unwrap(s))
    assert mode._loop is not None
    s.kill()

    async def leave() -> set[str]:
        exiting = asyncio.create_task(inner.__aexit__(None, None, None))
        await asyncio.sleep(0)  # it waits for the readers now
        exiting.cancel()
        await asyncio.wait((exiting,))
        assert exiting.cancelled()
        current = asyncio.current_task()
        return {t.get_name() for t in asyncio.all_tasks() if t is not current}

    assert "logprobe-list-a" not in mode._loop.call(leave())


def slow_pm_cleanup(
    monkeypatch: pytest.MonkeyPatch, seconds: float
) -> tuple[list[str], asyncio.Event]:
    """Make a cancelled ``pm`` command of the asyncio stream take ``seconds``
    to end. The list returned gets the command once its cleanup starts, and
    the event is set then."""
    cleaning: list[str] = []
    started = asyncio.Event()
    real = _aadb.arun_shell

    async def run(
        address: Any,  # noqa: ANN401
        serial: str,
        args: Any,  # noqa: ANN401
        timeout: float | None = 30.0,
        max_output: int | None = None,
    ) -> Any:  # noqa: ANN401
        try:
            return await real(address, serial, args, timeout, max_output)
        except asyncio.CancelledError:
            if args[0] == "pm":
                cleaning.append(" ".join(args))
                started.set()
                await asyncio.sleep(seconds)
            raise

    patch_astream(monkeypatch, "arun_shell", run)
    return cleaning, started


def leave_cancelled(inner: AsyncLogStream, started: asyncio.Event) -> Any:  # noqa: ANN401
    """Leave ``async with`` of a stream that is not drained, and cancel that
    exit once a ``pm`` command started its cleanup (``started``). Returns the
    names of the tasks left on the loop right when the cancellation reached
    the caller."""

    async def leave() -> set[str]:
        exiting = asyncio.create_task(inner.__aexit__(None, None, None))
        await started.wait()
        exiting.cancel()
        await asyncio.wait((exiting,))
        assert exiting.cancelled()
        current = asyncio.current_task()
        return {t.get_name() for t in asyncio.all_tasks() if t is not current}

    return leave()


@pytest.mark.parametrize("mode", ["async"], indirect=True)
def test_a_cancelled_exit_from_async_with_ends_a_readers_own_list_command(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A read of a new app waits for its own list, whose command hangs. The
    exit cancels the reader, and is itself cancelled while the command's
    cleanup runs: the command is done when the cancellation reaches the
    caller (the reader is cancelled once, and awaited)."""
    cleaning, started = slow_pm_cleanup(monkeypatch, 0.3)
    server.add_sequence(PM, pm_list({}), ShellScript([Wait("hang")]))
    tasks_before = loop_tasks(mode)
    s = begin(server, mode, Package(A))
    # Until the logcat connection waits at its live point, nothing gets a line.
    wait_until(lambda: server.inject(uat(1, "n", NEW)) == 1)
    assert server.wait_reached("hang", GUARD)
    assert "logprobe-list-a" not in loop_tasks(mode)  # the reader's own list
    inner = cast("AsyncLogStream", mode.unwrap(s))
    assert mode._loop is not None
    assert mode._loop.call(leave_cancelled(inner, started)) == tasks_before
    assert cleaning == [PM]


@pytest.mark.parametrize("mode", ["async"], indirect=True)
def test_a_cancelled_exit_from_async_with_lets_a_list_task_finish_its_cleanup(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The exit cancels the regular list's task, and is itself cancelled
    while that task awaits its command's cleanup: the task is not cancelled
    a second time, so the command is done when the cancellation reaches the
    caller."""
    regular_soon(monkeypatch)
    cleaning, started = slow_pm_cleanup(monkeypatch, 0.3)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("hang")]))
    tasks_before = loop_tasks(mode)
    s = begin(server, mode, Package(A))
    assert server.wait_reached("hang", GUARD)
    no_more_regular(monkeypatch)
    assert "logprobe-list-a" in loop_tasks(mode)
    inner = cast("AsyncLogStream", mode.unwrap(s))
    assert mode._loop is not None
    assert mode._loop.call(leave_cancelled(inner, started)) == tasks_before
    assert cleaning == [PM]


@pytest.mark.parametrize("mode", ["async"], indirect=True)
def test_leaving_async_with_while_a_reader_awaits_its_dropped_list_ends_it(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The logcat ended (no reconnect) and the reader awaits the list task it
    dropped, whose cleanup takes a while; leaving ``async with`` then cancels
    that reader, and still waits for the list task."""
    regular_soon(monkeypatch)
    slow_list_cleanup(monkeypatch, 0.3)
    logcat = ShellScript([Wait("go"), ("stdout", uat(1, "x"))])
    s = begin(server, mode, Package(A), logcat=logcat, uids={A: APP_A}, reconnect=0)
    wait_until(lambda: "logprobe-list-a" in loop_tasks(mode))
    inner = cast("AsyncLogStream", mode.unwrap(s))
    unit = cast("Any", inner)._units[0]
    listing = unit.alisting.task
    assert mode._loop is not None
    server.release("go")
    wait_until(lambda: unit.alisting is None)  # the reader dropped it

    async def leave() -> set[str]:
        assert not unit.task.done()
        assert not listing.done()  # the reader awaits it
        await inner.__aexit__(RuntimeError, RuntimeError("body"), None)
        current = asyncio.current_task()
        return {t.get_name() for t in asyncio.all_tasks() if t is not current}

    assert "logprobe-list-a" not in mode._loop.call(leave())
    assert listing.done()


@pytest.mark.parametrize("mode", ["blocking"], indirect=True)
def test_a_ctrl_c_while_leaving_the_with_block_waits_for_the_list_thread(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("hang")]))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("hang", GUARD)
    reader = s._core.units[0].thread
    assert reader is not None
    real_join = reader.join

    def interrupted_join(timeout: float | None = None) -> None:
        del timeout
        reader.join = real_join
        raise KeyboardInterrupt

    reader.join = interrupted_join
    with pytest.raises(KeyboardInterrupt):
        s.__exit__(None, None, None)
    assert not reader.is_alive()
    assert "logprobe-list-a" not in {t.name for t in threading.enumerate()}
    assert server.wait_done(records(server, PM)[1].index, GUARD)


# -- The start: the clock and the time of the list ---------------------------------


def test_an_adb_error_while_reading_the_clock_fails_the_start(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.fail['shell,v2,raw:export ANDROID_LOG_TAGS=""; exec date +%s'] = (
        "device offline"
    )
    server.oneoff[PM] = pm_list({A: APP_A})
    s = mode.device_stream(device, package=A)
    with pytest.raises(LogprobeError) as info:
        s.start()
    assert info.value.code == "device_offline"
    assert info.value.details["serial"] == "a"
    assert "pm" not in programs(server)
    assert "logcat" not in programs(server)


def test_a_clock_that_does_not_answer_leaves_the_boundary_unset(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="logprobe")
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 0.3)
    (device,) = attach(server, "a")
    server.oneoff["date +%s"] = ShellScript([Wait("never")])
    server.oneoff[PM] = pm_list({A: APP_A})
    server.add_sequence("logcat", staying(("stdout", uat(1, "a"))))
    s = mode.device_stream(device, package=A).start()
    assert attributor_of(s).boundary is None
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == ["a"]
    assert logged(caplog, "could not read the clock") == [
        "could not read the clock of a (it did not finish within 0.3 seconds); "
        "app lines of removed packages in the backlog are checked against a new "
        "list"
    ]


def test_the_start_list_has_one_limit_for_pm_and_dumpsys(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """``pm`` takes most of the limit before it asks for ``dumpsys``, which
    gets only what is left, not a limit of its own."""
    # pm needs at least 0.4 seconds of it, and more on a busy machine.
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 1.5)
    limits: dict[str, float] = {}
    run_command = Device._run_command
    arun_command = _astream._run_command

    def recording(device: Device, *args: Any) -> Any:  # noqa: ANN401
        argv, limit = args[:2]
        limits[argv[0]] = limit
        return run_command(device, *args)

    async def arecording(*args: Any) -> Any:  # noqa: ANN401
        argv, limit = args[2:4]
        limits[argv[0]] = limit
        return await arun_command(*args)

    monkeypatch.setattr(Device, "_run_command", recording)
    patch_astream(monkeypatch, "_run_command", arecording)
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    unknown: list[Step] = [("stdout", b"Error: Unknown option: -U\n")]
    server.oneoff[PM] = ShellScript(unknown, fragment=True, byte_delay=0.012)
    server.oneoff[DUMPSYS] = ShellScript([Wait("hang")])
    server.add_sequence("logcat", live())
    s = mode.device_stream(device, ~Package(A)).start()
    (pm,) = records(server, PM)
    (dumpsys,) = records(server, DUMPSYS)
    assert dumpsys.started_at - pm.started_at >= 0.3  # pm answered slowly
    assert limits["dumpsys"] <= 1.5 - 0.3
    assert attributor_of(s).blind
    finish(s)
    (warning,) = logged(caplog, LIST_FAILED)
    assert "'dumpsys package packages' did not finish within the 1.5 seconds" in (
        warning
    )


@pytest.mark.parametrize(
    ("state", "requested", "after"),
    [
        ("not_requested", True, "timed_out"),
        ("done", True, "timed_out"),
        ("not_requested", False, "not_requested"),
        ("failed", True, "failed"),
    ],
    ids=["pending", "done", "no-flush", "over"],
)
def test_a_list_command_cut_by_the_flush_budget_ends_the_flush(
    state: str, *, requested: bool, after: str
) -> None:
    """When the command the flush budget limited times out, the flush is over,
    pending or done, even if `perf_counter` still shows a little budget (an
    asyncio timer can fire early); a flush that ended already keeps its end."""
    marks = _marks.Marks("emu")
    if requested:
        marks.request = cast("Any", SimpleNamespace())
    marks.state = cast("Any", state)
    marks.budget_ran_out()
    assert marks.state == after


def test_the_list_limit_says_which_deadline_set_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unit = cast("Any", None)
    now = time.perf_counter()
    seen: list[float] = []

    def flush_left(_core: Any, _unit: Any, at: float) -> float:  # noqa: ANN401
        seen.append(at)
        return 5.0 - (at - now) - 0.000_001  # the flush ends just before the read

    patch_stream(monkeypatch, "_list_time_left", flush_left)
    limit, by_flush = _stream._list_limit_of(cast("Any", None), unit, now + 5.0)
    # One clock reading for both deadlines: the flush, 1 us earlier, sets it.
    assert by_flush is True
    assert limit == pytest.approx(now + 5.0 - seen[0] - 0.000_001)
    patch_stream(monkeypatch, "_list_time_left", lambda _core, _unit, _at: None)
    limit, by_flush = _stream._list_limit_of(cast("Any", None), unit, now + 5.0)
    assert by_flush is False
    assert 4.0 < limit <= 5.0


def test_a_stop_keeps_a_done_flush_from_turning_into_a_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marks = _marks.Marks("emu")
    marks.state = "done"
    patch_stream(monkeypatch, "_list_time_left", lambda _core, _unit: 0.0)
    for stopping, after in ((True, "done"), (False, "timed_out")):
        marks.state = "done"
        core = SimpleNamespace(outbox=SimpleNamespace(stopping=stopping))
        unit = SimpleNamespace(marks=marks)
        _stream._flush_overran(cast("Any", core), cast("Any", unit), "cut")
        assert marks.state == after
