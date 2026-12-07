"""Streams with a condition on the app: the regular list beside the reader.

See `tests/test_stream_packages.py` for how these tests are set up."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import TYPE_CHECKING, Any, cast

import pytest

from logprobe import (
    DeviceFailed,
    Gap,
    LogEntry,
    LogprobeError,
    Package,
    Tag,
    _marks,
)
from logprobe._adb import protocol as adb_protocol
from logprobe._adb import sockets as adb_sockets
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
    LIST_FAILED,
    NEW,
    NEW2,
    PM,
    UNATTRIBUTED,
    A,
    B,
    C,
    attributor_of,
    begin,
    command_starts,
    finish,
    logged,
    loop_tasks,
    no_more_regular,
    pm_list,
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
    PROMPT,
    attach,
    kill_if_hung,
    stream_threads,
    wait_until,
)
from tests.test_stream_resume import shape, staying

if TYPE_CHECKING:
    from logprobe import AsyncLogStream
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


def own_threads() -> set[threading.Thread]:
    """The threads of this process, without the fake server's handlers."""
    return {t for t in threading.enumerate() if "process_request" not in t.name}


def test_lines_the_last_list_explains_keep_arriving_while_the_regular_list_runs(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), pm_list({A: APP_A}, Wait("regular")))
    s = begin(server, mode, Package(A))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    pending = records(server, PM)[1]
    items = s.items()
    with kill_if_hung(s):
        for k in range(3):
            server.inject(uat(1 + k, f"m{k}"))
            got = next(items)
            assert isinstance(got, LogEntry)
            assert (got.message, got.package) == (f"m{k}", A)
        assert not pending.done.is_set()  # the list still waits at its gate
        server.release("regular")
        assert server.wait_done(pending.index, GUARD)
        server.inject(uat(4, "m3"))
        assert shape([next(items)]) == ["m3"]
    assert finish(s, items) == []
    assert len(records(server, PM)) == 2
    summary = s.summary.devices[0]
    assert (summary.entries, summary.unattributed) == (4, 0)


def test_reads_during_the_regular_list_are_judged_with_the_list_before_it(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The regular list sees a reinstall: A moved to NEW, and B got A's old uid.
    regular_soon(monkeypatch)
    server.add_sequence(
        PM, pm_list({A: APP_A}), pm_list({A: NEW, B: APP_A}, Wait("regular"))
    )
    backlog = uat(-2, "old0") + uat(-1, "old1")
    s = begin(server, mode, Package(A), logcat=staying(("stdout", backlog)))
    items = s.items()
    with kill_if_hung(s):
        assert shape([next(items), next(items)]) == ["old0", "old1"]
        assert server.wait_reached("regular", GUARD)
        no_more_regular(monkeypatch)
        server.inject(uat(1, "during"))  # A's by the list before
        during = next(items)
        assert isinstance(during, LogEntry)
        assert (during.message, during.package) == ("during", A)
        server.release("regular")
        wait_until(lambda: logged(caplog, "has a new uid"))  # the reader took it
        # b-line has A's old uid: until the next regular list it may be a late line
        # of A, so it is counted, and Package(A) does not take it.
        server.inject(uat(2, "b-line") + uat(3, "a-line", NEW))
        after = next(items)
    assert isinstance(after, LogEntry)
    assert (after.message, after.package) == ("a-line", A)
    assert finish(s, items) == []
    assert len(records(server, PM)) == 2
    assert s.summary.devices[0].unattributed == 3 + 1
    assert logged(caplog, "has a new uid") == [
        "a: com.example.a has a new uid: 3 lines judged with the old uid since "
        "the last list are counted as unattributed"
    ]
    assert logged(caplog, UNATTRIBUTED) == [
        "a: lines whose app could not be determined are counted as unattributed "
        "(first: its uid belonged to a watched package until a recent package "
        "list)"
    ]


def test_a_read_that_needs_a_list_while_the_regular_list_runs_waits_for_it(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)
    waiting = waiting_for_regular(monkeypatch)
    server.add_sequence(
        PM, pm_list({A: APP_A}), pm_list({A: APP_A, B: NEW}, Wait("regular"))
    )
    s = begin(server, mode, Package(A, B))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    server.inject(uat(1, "n", NEW))
    assert waiting.wait(GUARD)
    assert len(records(server, PM)) == 2  # no list of the read's own
    assert s._core.outbox.pending_lines == 0
    server.release("regular")
    items = s.items()
    with kill_if_hung(s):
        first = next(items)
    assert isinstance(first, LogEntry)
    assert (first.message, first.package) == ("n", B)
    assert finish(s, items) == []
    assert len(records(server, PM)) == 2
    assert s.summary.devices[0].unattributed == 0


def test_a_read_takes_its_own_list_when_the_regular_one_did_not_name_its_app(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regular list started before the read arrived, so it cannot tell
    that the read's app is absent; the read's own list keeps the pacing."""
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 0.4)
    regular_soon(monkeypatch)
    waiting = waiting_for_regular(monkeypatch)
    server.add_sequence(
        PM,
        pm_list({A: APP_A}),
        pm_list({A: APP_A}, Wait("regular")),
        pm_list({A: APP_A, B: NEW}),
    )
    s = begin(server, mode, Package(A, B))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    server.inject(uat(1, "n", NEW))
    assert waiting.wait(GUARD)
    server.release("regular")
    items = s.items()
    with kill_if_hung(s):
        first = next(items)
    assert isinstance(first, LogEntry)
    assert (first.message, first.package) == ("n", B)
    assert finish(s, items) == []
    starts = command_starts(server, PM)
    assert len(starts) == 3
    assert starts[1] - starts[0] >= 0.4 - COMMAND_JITTER  # the regular list
    assert starts[2] - starts[1] >= 0.4 - COMMAND_JITTER  # and the read after it
    assert s.summary.devices[0].unattributed == 0


@pytest.mark.parametrize("request_name", ["stop", "kill"])
def test_a_stop_or_kill_while_the_regular_list_hangs_ends_within_a_tick(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    request_name: str,
) -> None:
    regular_soon(monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("hang")]))
    threads_before = own_threads()
    tasks_before = loop_tasks(mode)
    s = begin(server, mode, Package(A))
    assert server.wait_reached("hang", GUARD)
    if mode.is_async:
        assert "logprobe-list-a" in loop_tasks(mode)
        assert own_threads() == threads_before  # a task, not a thread
    else:
        assert "logprobe-list-a" in {t.name for t in own_threads()}
    requested = time.monotonic()
    getattr(s, request_name)()
    mode.wait_readers_ended(s, GUARD)
    assert time.monotonic() - requested < PROMPT
    assert list(s.items()) == []
    s.join(GUARD)
    assert own_threads() == threads_before
    assert loop_tasks(mode) == tasks_before
    assert server.wait_done(records(server, PM)[1].index, GUARD)
    assert not attributor_of(s).blind  # its outcome was not used


def test_a_reader_that_ends_by_itself_does_not_wait_for_the_regular_list(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The logcat ends (no reconnect) while the regular list hangs. The adb
    waits are not cut shorter than the list's own limit here, so a list told
    to give up notices only at that limit (the command limit, 2 s here); the
    end of the device does not wait for it, ``join`` does, and nothing is left
    after ``join``."""
    regular_soon(monkeypatch)
    monkeypatch.setattr(adb_protocol, "TICK", 10.0)
    monkeypatch.setattr(adb_sockets, "TICK", 10.0)
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 2.0)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("hang")]))
    threads_before = stream_threads()  # the guard's timer may outlive its cancel
    tasks_before = loop_tasks(mode)
    logcat = ShellScript([Wait("go"), ("stdout", uat(1, "x"))])
    s = begin(server, mode, Package(A), logcat=logcat, reconnect=0)
    assert server.wait_reached("hang", GUARD)
    no_more_regular(monkeypatch)
    released_at = time.monotonic()
    server.release("go")
    items: list[LogEntry | Gap | DeviceFailed] = []
    ended = pytest.raises(LogprobeError, match="the log connection to a ended")
    with kill_if_hung(s), ended:
        items.extend(s.items())
    assert time.monotonic() - released_at < PROMPT
    assert shape(items) == ["x"]
    with pytest.raises(LogprobeError, match="the log connection to a ended"):
        s.join(GUARD)
    assert stream_threads() == threads_before
    assert loop_tasks(mode) == tasks_before
    assert server.wait_done(records(server, PM)[1].index, GUARD)


def test_a_flush_bounds_a_read_that_waits_for_the_regular_list(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The line before the marker needs a list while the regular list hangs:
    the read waits for that list only until the flush budget runs out."""
    regular_soon(monkeypatch)
    server.add_sequence(PM, pm_list({}), ShellScript([Wait("hang")]))
    server.echo_logged = lambda tag, message: (
        uat(4, "before", NEW) + uat(5, message, 1000, tag)
    )
    s = begin(server, mode, ~Package(C))
    assert server.wait_reached("hang", GUARD)
    no_more_regular(monkeypatch)
    began = time.monotonic()
    s.stop(flush=0.3)
    with kill_if_hung(s):
        items = list(s.items())
    took = time.monotonic() - began
    summary = s.join(GUARD).devices[0]
    assert took < 0.3 + PROMPT
    assert shape(items) == ["before"]
    assert len(records(server, PM)) == 2  # it waited, and took no list of its own
    assert (summary.flush, summary.unattributed) == ("timed_out", 1)


@pytest.mark.parametrize("mode", ["blocking"], indirect=True)
def test_a_regular_list_whose_thread_cannot_start_is_a_failed_list(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    regular_soon(monkeypatch)
    original = threading.Thread.start

    def start(thread: threading.Thread) -> None:
        if thread.name.startswith("logprobe-list-"):
            msg = "can't start new thread"
            raise RuntimeError(msg)
        original(thread)

    monkeypatch.setattr(threading.Thread, "start", start)
    server.add_sequence(PM, pm_list({A: APP_A}))
    s = begin(server, mode, ~Package(A))
    with kill_if_hung(s):
        wait_until(lambda: attributor_of(s).blind)
        no_more_regular(monkeypatch)
        items = s.items()
        server.inject(uat(1, "n1", NEW))
        got = [next(items)]
    assert finish(s, items) == []
    assert shape(got) == ["n1"]
    assert len(records(server, PM)) == 1  # no command ran for it
    assert s.summary.devices[0].unattributed == 1
    (warning,) = logged(caplog, LIST_FAILED)
    assert "'pm list packages -U' failed (could not start its thread: " in warning


@pytest.mark.parametrize("mode", ["async"], indirect=True)
def test_leaving_async_with_by_an_exception_leaves_no_list_task(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), ShellScript([Wait("hang")]))
    tasks_before = loop_tasks(mode)
    s = begin(server, mode, Package(A))
    assert server.wait_reached("hang", GUARD)
    inner = cast("AsyncLogStream", mode.unwrap(s))
    assert mode._loop is not None

    async def leave() -> set[str]:
        body = RuntimeError("body")
        await inner.__aexit__(RuntimeError, body, None)
        current = asyncio.current_task()
        return {t.get_name() for t in asyncio.all_tasks() if t is not current}

    assert mode._loop.call(leave()) == tasks_before  # right after, in the same task
    assert server.wait_done(records(server, PM)[1].index, GUARD)


def test_an_unexpected_failure_of_the_regular_list_ends_the_stream(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    regular_soon(monkeypatch)

    def broken(*_args: object) -> None:
        msg = "a bug in the list"
        raise RuntimeError(msg)

    async def abroken(*_args: object) -> None:
        broken()

    patch_stream(monkeypatch, "_run_list_commands", broken)
    patch_astream(monkeypatch, "_run_listing", abroken)
    s = begin(server, mode, Package(A), uids={A: APP_A})
    with kill_if_hung(s), pytest.raises(LogprobeError, match="a bug in the list"):
        list(s.items())
    with pytest.raises(LogprobeError, match="a bug in the list"):
        s.join(GUARD)


def test_a_failure_of_the_regular_list_after_its_reader_ended_is_logged(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    regular_soon(monkeypatch)
    started = threading.Event()
    pause = threading.Event()

    def late_bug(_core: object, _unit: object, listing: Any) -> None:  # noqa: ANN401
        started.set()
        while not listing.abandoned:
            pause.wait(0.005)
        msg = "a late bug"
        raise RuntimeError(msg)

    async def alate_bug(*_args: object) -> None:
        started.set()
        try:
            await asyncio.sleep(GUARD)
        except asyncio.CancelledError:
            msg = "a late bug"
            raise RuntimeError(msg) from None

    patch_stream(monkeypatch, "_run_list_commands", late_bug)
    patch_astream(monkeypatch, "_run_listing", alate_bug)
    s = begin(server, mode, Package(A), uids={A: APP_A})
    assert started.wait(GUARD)
    assert finish(s) == []
    (record,) = [r for r in caplog.records if r.levelno >= logging.ERROR]
    assert record.getMessage() == (
        "a: the regular package list failed after the reader had ended"
    )
    assert isinstance(record.exc_info, tuple)
    assert str(record.exc_info[1]) == "a late bug"
    assert s.summary.devices[0].error is None


def test_a_regular_list_that_fails_makes_the_device_blind_and_warns_once(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    regular_soon(monkeypatch)
    failing = ShellScript([Wait("regular"), ("stderr", b"boom\n")], exit_status=1)
    server.add_sequence(PM, pm_list({A: APP_A}), failing)
    s = begin(server, mode, ~Package(A))
    assert server.wait_reached("regular", GUARD)
    no_more_regular(monkeypatch)
    assert not attributor_of(s).blind  # not until its outcome arrives
    server.release("regular")
    wait_until(lambda: attributor_of(s).blind)
    items = s.items()
    with kill_if_hung(s):
        server.inject(uat(1, "n1", NEW))
        got = [next(items)]
        server.inject(uat(2, "n2", NEW2))
        got.append(next(items))
    assert finish(s, items) == []
    assert shape(got) == ["n1", "n2"]
    assert len(records(server, PM)) == 2  # blind for 30 s: no list for a read
    assert s.summary.devices[0].unattributed == 2
    (warning,) = logged(caplog, LIST_FAILED)
    assert warning.startswith(
        "could not list the packages of a (the command 'pm list packages -U' "
    )
    assert warning.endswith("until the next list in 30 s")
    assert logged(caplog, UNATTRIBUTED) == [
        "a: lines whose app could not be determined are counted as unattributed "
        "(first: the last package list failed)"
    ]


def test_a_flush_marker_in_the_read_that_waits_for_the_pacing_is_done(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The marker comes in the same read as a line whose list would have to
    wait longer than the budget: the line is delivered at once, unattributed,
    and the flush is done well within its budget."""
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 0.9)
    server.add_sequence(PM, pm_list({}), pm_list({B: NEW}))
    server.echo_logged = lambda tag, message: (
        uat(4, "before", NEW) + uat(5, message, 1000, tag)
    )
    s = begin(server, mode, ~Package(C))
    assert server.wait_reached("live", GUARD)
    s.stop(flush=0.3)
    items = list(s.items())
    summary = s.join(GUARD).devices[0]
    assert shape(items) == ["before"]
    assert len(records(server, PM)) == 1
    assert (summary.flush, summary.unattributed) == ("done", 1)


def test_lines_of_a_watched_app_removed_before_a_lagging_reader_reads_them_count(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    """A was installed and removed while the reader was behind the device, so
    no list names it: its lines are left out and counted as unattributed."""
    server.add_sequence(PM, pm_list({}), pm_list({}))  # A at neither list
    s = begin(server, mode, Package(A) | Tag("keep"))
    assert server.wait_reached("live", GUARD)
    items = s.items()
    with kill_if_hung(s):
        lines = uat(1, "a1", NEW) + uat(2, "a2", NEW) + uat(3, "k", 1000, "keep")
        wait_until(lambda: server.inject(lines) == 1)
        got = [next(items)]
    assert finish(s, items) == []
    assert shape(got) == ["k"]
    assert len(records(server, PM)) == 2
    summary = s.summary.devices[0]
    assert (summary.unattributed, summary.complete) == (2, False)
    assert logged(caplog, UNATTRIBUTED) == [
        "a: lines whose app could not be determined are counted as unattributed "
        "(first: the app of its uid could not be checked: the package list taken "
        "after the line was read did not name the uid)"
    ]


def test_a_stop_while_the_flush_marker_is_written_delivers_the_rest_of_the_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A flush is pending when the first part of one network read waits for
    its list; after it, the reader writes the marker, and a stop comes then.
    The asyncio reader still has the second batch of that read (the first
    packet, three long lines, fills a batch), and delivers it."""
    big = b"".join(
        uat(1 + n / 10, f"x{n}", NEW if n == 2 else 1000, "T" * 2800) for n in range(3)
    )
    rest = uat(1.5, "s", 1000)
    one_read = len(packet(1, big)) + len(packet(1, rest))
    whole_read(mode, monkeypatch, one_read)
    sizes = received_sizes(mode, monkeypatch)
    server.add_sequence(PM, pm_list({A: APP_A}), pm_list({A: APP_A}, Wait("slow")))
    server.add_sequence("log", ShellScript([Wait("marker")]))
    steps: list = [Wait("go"), ("stdout", big), ("stdout", rest)]
    # coalesce: both packets go out in one write
    logcat = ShellScript(steps=[*steps, Wait("blocked", live=True)], coalesce=True)
    s = begin(server, mode, ~Package(A), logcat=logcat)
    server.release("go")
    assert server.wait_reached("slow", GUARD)
    s.stop(flush=GUARD)
    server.release("slow")
    assert server.wait_reached("marker", GUARD)
    s.stop()
    items = list(s.items())
    summary = s.join(GUARD).devices[0]
    assert one_read in sizes  # the two packets came in one network read
    assert shape(items) == ["x0", "x1", "x2", "s"]
    # x2: the list for its read does not name its app id, so it is counted.
    assert (summary.flush, summary.unattributed, summary.gaps) == ("cancelled", 1, 0)


def test_no_thread_is_started_by_an_astream_with_an_app_condition(
    server: FakeAdbServer,
) -> None:
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    server.add_sequence(PM, pm_list({}), pm_list({A: NEW}))
    server.add_sequence("logcat", staying(("stdout", uat(1, "new", NEW))))

    def own_threads() -> set[str]:
        # The fake server's handler threads come and go with its connections.
        return {
            t.name for t in threading.enumerate() if "process_request" not in t.name
        }

    before = own_threads()
    seen: set[str] = set()

    async def sample() -> None:
        while True:
            seen.update(own_threads())
            await asyncio.sleep(0.001)

    async def scenario() -> list[str]:
        watcher = asyncio.create_task(sample())
        try:
            async with device.astream(Package(A)) as s:
                got = []
                async for entry in s:
                    got.append(entry.package or "")
                    s.stop()
                return got
        finally:
            watcher.cancel()

    assert asyncio.run(scenario()) == [A]
    assert seen <= before
