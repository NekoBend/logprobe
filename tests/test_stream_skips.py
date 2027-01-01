"""``detect_skips``: a reader of an older logd closes its connection itself.

An older logd (API levels 25 and below, and 30) does not cut off a reader that
falls behind: it skips lines without any notice. With ``detect_skips`` the
reader of such a device closes its connection once it waited too long for room
in the queue, waits until the queue is half empty and resumes, so that what the
device no longer has is reported as a gap. Every test here runs against both
versions of the stream (the ``mode`` fixture).

The fake adb server plays the device. A silent skip is an ``Omit`` on a
connection that stays open; the stall limit is shortened through
``_resume.STALL_AFTER``; the order of events is fixed with waiting points and
conditions, never with sleeps (a consumer that is slow on purpose sleeps between
entries). The expected lines are built from the scripts: the fake counts what it
wrote to the socket, not what the reader took.
"""

from __future__ import annotations

import logging
import time
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from logprobe import (
    Gap,
    LogEntry,
    LogprobeError,
    _adb,
    _marks,
    _resume,
)
from logprobe import _feed as feed_module
from tests.fake_adb_server import (
    FakeAdbServer,
    Omit,
    ShellScript,
    Wait,
    packet,
)
from tests.stream_skips_support import (
    CLOSED,
    NEWER,
    SDK,
    STALL,
    UNREADABLE,
    A,
    B,
    C,
    E,
    _start_steps,
    api_level,
    begin,
    closed_by_the_reader,
    first_connection,
    messages,
    records,
    stall,
    whole_read,
)
from tests.stream_skips_support import fast_tick as fast_tick
from tests.stream_skips_support import no_threads_left as no_threads_left
from tests.stream_skips_support import short_stall as short_stall
from tests.stream_support import (
    GUARD,
    attach,
    hold,
    kill_if_hung,
    wait_until,
)
from tests.test_stream_resume import BASE, at, expect_t, run, shape, staying

if TYPE_CHECKING:
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")


# --- without the flag -------------------------------------------------------------


def test_without_the_flag_getprop_runs_once_and_the_reader_never_cuts(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[
                ("stdout", b"".join(A)),
                Wait("full"),
                ("stdout", b"".join(B)),
                Omit(b"".join(E)),
                Wait("blocked"),
                ("stdout", b"".join(C)),
                Wait("end", live=True),
            ]
        ),
    )
    s = begin(server, mode, detect_skips=False)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 4)
    server.release("full")
    wait_until(lambda: outbox.waiting == 1)
    # far longer than a reader with the flag would wait before it closes
    wait_until(lambda: outbox.backpressure().get("a", 0.0) > 3 * STALL)
    server.release("blocked")
    items, error = run(s, 8)
    assert error is None
    written, omitted = A + B + E + C, E
    assert shape(items) == [m for m in messages(written) if m not in messages(omitted)]
    assert server.expected_loss() == b"".join(omitted)  # lost without a gap
    assert len(records(server, "logcat")) == 1
    assert len(records(server, "getprop")) == 1  # for the uids, not for the flag
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps) == (0, 0)


# --- reading the API level ---------------------------------------------------------


def test_the_flag_reads_the_api_level_once_per_device_before_the_clock(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.answer("date +%s", b"%d\n" % int(BASE.timestamp()))
    for serial in ("a", "b"):
        api_level(server, serial, b"24\n")
        server.add_sequence("logcat", hold(serial), serial=serial)
    devices = attach(server, "a", "b")
    s = mode.stream(devices, since="now", detect_skips=True, reconnect=0.0).start()
    assert server.wait_reached("hold-a")
    assert server.wait_reached("hold-b")
    s.stop()
    s.join(GUARD)
    assert _start_steps(server) == [
        ("features", "a"),
        ("getprop", "a"),
        ("date", "a"),
        ("log", "a"),
        ("features", "b"),
        ("getprop", "b"),
        ("date", "b"),
        ("log", "b"),
        ("sh", "a"),
        ("sh", "b"),
        ("logcat", "a"),
        ("logcat", "b"),
    ]


@pytest.mark.parametrize("sdk", [26, 31, 36])
def test_a_newer_logd_ignores_the_flag_logs_one_info_and_never_cuts(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture, sdk: int
) -> None:
    api_level(server, "a", b"%d\n" % sdk)
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[
                ("stdout", b"".join(A)),
                Wait("full"),
                ("stdout", b"".join(B)),
                Wait("end", live=True),
            ]
        ),
    )
    with caplog.at_level(logging.INFO, logger="logprobe"):
        s = begin(server, mode)
        outbox = s._core.outbox
        wait_until(lambda: outbox.pending_lines == 4)
        server.release("full")
        wait_until(lambda: outbox.waiting == 1)
        wait_until(lambda: outbox.backpressure().get("a", 0.0) > 3 * STALL)
        items, error = run(s, 6)
    assert error is None
    assert shape(items) == messages(A + B)
    assert len(records(server, "logcat")) == 1
    assert s.summary.devices[0].reconnects == 0
    said = [(r.levelname, r.getMessage()) for r in caplog.records]
    assert [entry for entry in said if NEWER in entry[1]] == [
        (
            "INFO",
            f"logd on a (API level {sdk}) cuts slow readers off itself; "
            "detect_skips is not needed there and is ignored",
        )
    ]
    assert not [entry for entry in said if UNREADABLE in entry[1] or CLOSED in entry[1]]


_UNREADABLE = {
    "exit status": (
        ShellScript(steps=[("stdout", b"24\n")], exit_status=1),
        "exit status 1",
    ),
    "empty": (ShellScript(), "printed ''"),
    "text": (ShellScript(steps=[("stdout", b"unknown\n")]), "printed 'unknown'"),
    "dropped": (
        ShellScript(steps=[("stdout", b"24\n")], exit_status=None),
        "no exit status",
    ),
    "hung": (ShellScript(steps=[Wait("never")]), "timed out"),
    # more digits than int() converts by default (4300); the first 80 are shown
    "overlong": (
        ShellScript(steps=[("stdout", b"1" * 5000 + b"\n")]),
        f"printed '{'1' * 80}'",
    ),
}


@pytest.mark.parametrize("case", list(_UNREADABLE))
def test_an_unreadable_api_level_counts_as_old_with_one_warning(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    case: str,
) -> None:
    script, reason = _UNREADABLE[case]
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 0.2)  # the hung command gives up
    server.add_sequence(SDK, script, serial="a")
    server.add_sequence(
        "logcat",
        first_connection(),
        staying(("stdout", b"".join(B + C)), t=expect_t(5)),  # all comes back
    )
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        s = begin(server, mode)  # the start succeeds
        stall(server, s)
        items, error = run(s, 8)
    assert error is None
    assert shape(items) == messages(A + B + C)
    assert s.summary.devices[0].reconnects == 1
    assert [r.getMessage() for r in caplog.records if UNREADABLE in r.getMessage()] == [
        f"could not read the API level of a ({reason}); detect_skips treats its "
        "logd as one that skips lines silently"
    ]


@pytest.mark.parametrize(
    ("message", "code"),
    [("device offline", "device_offline"), ("closed", "adb_error")],
)
def test_an_adb_error_while_reading_the_api_level_fails_the_start(
    server: FakeAdbServer, mode: Mode, message: str, code: str
) -> None:
    command = _adb.device_command(SDK.split())
    server.fail[_adb.shell_request(command)] = message
    server.add_sequence("logcat", hold("a"))
    s = mode.stream(attach(server, "a"), detect_skips=True)
    with pytest.raises(LogprobeError) as raised:
        s.start()
    assert raised.value.code == code
    assert s.summary.devices[0].error is raised.value
    assert records(server, "logcat") == []  # nothing was opened after it
    with pytest.raises(LogprobeError) as again:
        s.join(GUARD)
    assert again.value is raised.value


# --- an older logd ------------------------------------------------------------------


@pytest.mark.parametrize("sdk", [24, 25, 30])
def test_an_older_logd_reader_closes_itself_resumes_and_reports_the_lost_lines(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture, sdk: int
) -> None:
    api_level(server, "a", b"%d\n" % sdk)
    server.add_sequence(
        "logcat",
        first_connection(),
        # The device no longer has B, nor what it skipped: the replay lacks them.
        # The -T value shows that B, held when the reader gave up, counted as read.
        staying(Omit(b"".join(B + E)), ("stdout", b"".join(C)), t=expect_t(5)),
    )
    with caplog.at_level(logging.INFO, logger="logprobe"):
        s = begin(server, mode)
        stall(server, s)
        items, error = run(s, 9)
    assert error is None
    assert shape(items) == [*messages(A + B), "ring_rotated/stalled", *messages(C)]
    gap = items[6]
    assert isinstance(gap, Gap)
    assert (gap.serial, gap.start_at) == ("a", BASE + timedelta(seconds=4))
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps) == (1, 1)
    assert not s.summary.complete
    assert len(records(server, "getprop")) == 1  # never again after a reconnect
    # Arming the check on an older logd logs nothing; the stall and its gap are
    # logged (the gap by the feeder, before or after the stall's line).
    logged = sorted(
        (r.levelname, r.getMessage())
        for r in caplog.records
        if r.name.startswith("logprobe")
    )
    assert logged == [
        (
            "WARNING",
            "a: a gap in the log (ring_rotated): lines may be missing or repeated "
            "after a reconnect (stalled); later gaps of this kind are counted and "
            "told once when the read ends",
        ),
        (
            "WARNING",
            f"the reader of a closed its logcat connection after waiting {STALL:g} s "
            "for room in the queue; it reconnects once the queue is half empty",
        ),
    ]


def test_a_stall_whose_replay_returns_every_read_line_reports_no_gap(
    server: FakeAdbServer, mode: Mode
) -> None:
    api_level(server, "a", b"24\n")
    first = first_connection()
    first.steps.insert(3, Omit(b"".join(E)))  # skipped while the reader was stuck
    server.add_sequence(
        "logcat",
        first,
        staying(("stdout", b"".join(B + E + C)), t=expect_t(5)),
    )
    s = begin(server, mode)
    stall(server, s)
    items, error = run(s, 11)
    assert error is None
    assert shape(items) == messages(A + B + E + C)  # E is back, nothing twice
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps) == (1, 0)


def test_after_a_stall_the_reader_reconnects_only_once_the_queue_is_half_empty(
    server: FakeAdbServer, mode: Mode
) -> None:
    api_level(server, "a", b"24\n")
    steps: list = []
    for n in range(4):  # one line per chunk, so the test takes one at a time
        steps += [("stdout", at(n, f"m{n}")), Wait(f"w{n}")]
    steps += [("stdout", at(4, "m4")), Wait("blocked", live=True)]
    server.add_sequence(
        "logcat",
        ShellScript(steps=steps),
        staying(("stdout", at(3, "m3") + at(4, "m4") + at(5, "m5")), t=expect_t(4)),
    )
    s = begin(server, mode)
    outbox = s._core.outbox
    for n in range(4):
        wait_until(lambda n=n: outbox.pending_lines == n + 1)
        server.release(f"w{n}")
    closed_by_the_reader(server, 0)  # m4 is held
    items = iter(s)
    with kill_if_hung(s):
        assert next(items).message == "m0"  # m4 goes in: 4 lines queued
        wait_until(lambda: outbox._draining == 1)
        for taken in ("m1", None):
            # still above half: the reader waits and does not connect
            before = outbox.backpressure()["a"]
            wait_until(lambda before=before: outbox.backpressure()["a"] > before + 0.1)
            assert len(records(server, "logcat")) == 1
            if taken is not None:
                assert next(items).message == taken  # 3 lines left
        assert next(items).message == "m2"  # 2 lines left: half
        wait_until(lambda: len(records(server, "logcat")) == 2)
        rest = [next(items).message for _ in range(3)]
        s.stop()
        s.join(GUARD)
    assert rest == ["m3", "m4", "m5"]
    assert s.summary.devices[0].gaps == 0
    assert outbox.backpressure()["a"] > 2 * 0.1 + STALL


def test_a_slow_consumer_that_keeps_taking_never_makes_the_reader_cut(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only a wait of one read counts, not how long the queue stays full."""
    limit = 0.5
    monkeypatch.setattr(_resume, "STALL_AFTER", limit)
    count = 60
    api_level(server, "a", b"24\n")
    server.add_sequence("logcat", hold("a"))
    mode.patch_read_size(monkeypatch, 80)  # about one line a read
    s = begin(server, mode, buffer_lines=1)
    assert server.wait_reached("hold-a")
    for n in range(count):  # one packet each
        server.inject(at(n / 100, f"m{n}"))
    got: list[str] = []
    with kill_if_hung(s):
        for item in s.items():
            assert isinstance(item, LogEntry)
            got.append(item.message)
            if len(got) == count:
                s.stop()
            time.sleep(limit / 25)  # slower than the reader, never close to the limit
    assert got == [f"m{n}" for n in range(count)]
    assert len(records(server, "logcat")) == 1
    assert s.summary.devices[0].reconnects == 0
    # the queue was at its cap for longer than the limit in all
    assert s._core.outbox.backpressure()["a"] > limit


def test_the_limit_counts_every_wait_of_one_read(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Waits for room add up over the chunks of one read (logd is not read
    meanwhile): chunks that each wait less than the limit, but longer in all,
    still make the reader close the connection.
    """
    limit = 0.4
    monkeypatch.setattr(_resume, "STALL_AFTER", limit)
    monkeypatch.setattr(feed_module, "CHUNK_ENTRIES", 2)  # one read, three chunks
    x = [at(0, "x0"), at(1, "x1")]
    y = [at(2 + n / 10, f"y{n}") for n in range(6)]
    whole_read(
        mode, monkeypatch, len(packet(1, b"".join(y))), len(packet(1, b"".join(x)))
    )
    api_level(server, "a", b"24\n")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[
                ("stdout", b"".join(x)),
                Wait("full"),
                ("stdout", b"".join(y)),
                Wait("blocked", live=True),
            ]
        ),
        staying(("stdout", b"".join(y) + at(3, "c0")), t=expect_t(2.5)),
    )
    s = begin(server, mode, buffer_lines=2)
    outbox = s._core.outbox
    wait_until(lambda: outbox.pending_lines == 2)
    server.release("full")
    items = iter(s)
    got: list[str] = []
    with kill_if_hung(s):
        # The first chunk waits about 0.25 s until the consumer takes x0; the
        # second has about 0.15 s of the limit left and gives up, so the reader
        # closes the connection; the held chunk goes in once x1 and y0 are taken.
        for waited, takes in ((0.25, 1), (0.3, 2)):
            mark = outbox.backpressure().get("a", 0.0)
            wait_until(
                lambda mark=mark, waited=waited: (
                    outbox.backpressure().get("a", 0.0) > mark + waited
                )
            )
            got += [next(items).message for _ in range(takes)]
        got += [next(items).message for _ in range(9 - len(got))]
        s.stop()
        s.join(GUARD)
    assert got == [*messages(x), *messages(y), "c0"]
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps) == (1, 0)
