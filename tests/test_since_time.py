"""``since`` given as a timezone-aware datetime: dumps and streams start at a time.

The dump tests run the blocking and the asyncio dump; the stream tests run both
streams through the ``mode`` fixture. Times of the log lines are seconds after
``BASE`` (see `tests.test_stream_resume.at`).
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import pytest

import logprobe
from logprobe import Device, Gap, LogEntry, Package, _resume
from tests.fake_adb_server import FakeAdbServer, ShellScript, program_of
from tests.stream_packages_support import (
    APP_A,
    CLOCK,
    NEW,
    PM,
    A,
    attributor_of,
    begin,
    pm_list,
    programs,
    uat,
)
from tests.stream_packages_support import no_threads_left as no_threads_left
from tests.stream_packages_support import quick as quick
from tests.stream_support import attach
from tests.test_stream_resume import (
    BASE,
    at,
    expect_t,
    released,
    run,
    shape,
    staying,
)

if TYPE_CHECKING:
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

SERIAL = "emulator-5554"
FORMAT = "logcat -v threadtime -v year -v usec -v zone -v uid"
#: 1.234567 s after ``BASE``, given in another zone than the lines' UTC.
SINCE = datetime(2026, 11, 16, 12, 0, 1, 234567, tzinfo=timezone(timedelta(hours=9)))
#: Its ``-T`` value: epoch seconds, a dot and all six digits of microseconds.
SINCE_T = f"{int(BASE.timestamp()) + 1}.234567"
UNPARSED = b"this line has no time\n"
CHATTY = "uid=1000(system) expire 3 lines"


def logcat_commands(server: FakeAdbServer) -> list[str]:
    return [
        program_of(r.command)
        for r in list(server.records)
        if program_of(r.command).startswith("logcat")
    ]


@pytest.fixture
def fast_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_resume, "backoff", lambda _failures: 0.01)


def test_the_t_value_is_the_moment_in_epoch_seconds_with_microseconds() -> None:
    assert timedelta(seconds=1, microseconds=234567) == SINCE - BASE
    assert _resume.since_time_arg(SINCE) == SINCE_T
    assert _resume.since_time_arg(BASE) == f"{int(BASE.timestamp())}.000000"


# -- Dumps ---------------------------------------------------------------------


@pytest.fixture
def device(fake: FakeAdbServer) -> Device:
    fake.add_device(SERIAL)
    fake.features[SERIAL] = ["shell_v2"]
    return Device(SERIAL, adb_server=fake.address, start_server=False)


def dump(device: Device, how: str, **kwargs: Any) -> list[LogEntry]:  # noqa: ANN401
    if how == "async":
        return asyncio.run(device.adump(**kwargs))
    return device.dump(**kwargs)


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_a_dump_gives_logcat_the_time_and_drops_older_lines(
    fake: FakeAdbServer, device: Device, how: str
) -> None:
    output = at(1, "older") + UNPARSED + at(1.234567, "at") + at(2, "later")
    fake.add_sequence("logcat", ShellScript(steps=[("stdout", output)]))
    entries = dump(device, how, since=SINCE)
    assert [(e.message, e.parsed) for e in entries] == [
        ("this line has no time", False),  # no zone: cannot be compared
        ("at", True),  # at the time itself: not older
        ("later", True),
    ]
    assert logcat_commands(fake) == [f"{FORMAT} -d -T {SINCE_T}"]
    assert fake.wait_idle()


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_a_dump_with_a_condition_on_the_app_drops_older_lines_too(
    fake: FakeAdbServer, device: Device, how: str
) -> None:
    fake.oneoff[PM] = pm_list({A: APP_A})
    output = uat(1, "older") + uat(2, "of a") + uat(3, "other", uid=10500)
    fake.add_sequence("logcat", ShellScript(steps=[("stdout", output)]))
    entries = dump(device, how, package=A, since=SINCE)
    assert [(e.message, e.package) for e in entries] == [("of a", A)]
    assert logcat_commands(fake) == [f"{FORMAT} -d -T {SINCE_T}"]
    assert fake.wait_idle()


@pytest.mark.parametrize("how", ["blocking", "async"])
@pytest.mark.parametrize(
    ("kwargs", "error", "text"),
    [
        ({"since": SINCE, "tail": 5}, ValueError, "since and tail"),
        ({"since": SINCE.replace(tzinfo=None)}, ValueError, "timezone-aware"),
        ({"since": "now"}, TypeError, "not str"),
        ({"since": 1_700_000_000}, TypeError, "not int"),
        ({"since": date(2026, 11, 16)}, TypeError, "not date"),
    ],
    ids=["tail", "naive", "now", "int", "date"],
)
def test_a_dump_refuses_a_bad_since_before_any_io(
    fake: FakeAdbServer,
    device: Device,
    how: str,
    kwargs: dict[str, object],
    error: type[Exception],
    text: str,
) -> None:
    before = list(fake.requests)
    with pytest.raises(error, match=text):
        dump(device, how, **kwargs)
    assert fake.requests == before  # nothing was sent to the server
    assert fake.records == []


# -- Streams -------------------------------------------------------------------


def test_a_stream_starts_at_the_time_and_drops_older_lines(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    output = at(0, "older") + at(1.2, "older too") + UNPARSED + at(2, "later")
    server.add_sequence("logcat", staying(("stdout", output), t=SINCE_T))
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["this line has no time", "later"]
    assert logcat_commands(server) == [f"{FORMAT} -T {SINCE_T}"]
    assert programs(server) == [
        "getprop",
        "logcat",
    ]  # no clock, no marker without a package
    summary = s.summary.devices[0]
    assert (summary.lines, summary.entries, summary.unparsed) == (4, 2, 1)
    assert summary.delivered == 2


def test_older_lines_count_in_lines_but_not_in_entries_with_a_condition(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    output = at(0, "older", tag="W") + at(2, "other", tag="X") + at(3, "kept", tag="W")
    server.add_sequence("logcat", staying(("stdout", output)))
    s = mode.device_stream(device, tag="W", since=SINCE).start()
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == ["kept"]
    summary = s.summary.devices[0]
    assert (summary.lines, summary.entries) == (3, 1)


def test_a_chatty_notice_older_than_the_time_gives_no_gap(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    output = at(0, CHATTY, tag="chatty") + at(2, CHATTY, tag="chatty")
    server.add_sequence("logcat", staying(("stdout", output)))
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["device_reported/notice", CHATTY]
    gap = items[0]
    assert isinstance(gap, Gap)
    assert gap.start_at == BASE + timedelta(seconds=2)
    summary = s.summary.devices[0]
    assert (summary.gaps, summary.lost, summary.lines, summary.entries) == (1, 3, 2, 1)


@pytest.mark.usefixtures("fast_backoff")
def test_a_reconnect_resumes_from_the_newest_line_not_from_the_time(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        released(("stdout", at(0, "older") + at(5, "m5") + at(6, "m6"))),
        staying(("stdout", at(5, "m5") + at(6, "m6") + at(7, "m7")), t=expect_t(6)),
    )
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 3)
    assert error is None
    assert shape(items) == ["m5", "m6", "m7"]
    assert logcat_commands(server) == [
        f"{FORMAT} -T {SINCE_T}",
        f"{FORMAT} -T {expect_t(6)}",
    ]
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps, summary.lines, summary.entries) == (
        1,
        0,
        4,
        3,
    )


@pytest.mark.usefixtures("fast_backoff")
def test_a_reconnect_before_any_line_starts_at_the_time_again(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        released(),
        staying(("stdout", at(0, "older") + at(2, "m2")), t=SINCE_T),
    )
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 1)
    assert error is None
    assert shape(items) == ["m2"]
    assert logcat_commands(server) == [f"{FORMAT} -T {SINCE_T}"] * 2


def test_a_time_the_ring_no_longer_reaches_gives_no_gap(
    server: FakeAdbServer, mode: Mode
) -> None:
    """The documented limit: lines all later than ``since`` look like a full log.

    The device's ring starts long after ``since`` (an hour of lines are gone),
    and logcat starts with the oldest line it still holds. Nothing in the output
    shows the loss, so the stream reports no gap.
    """
    (device,) = attach(server, "a")
    since = BASE - timedelta(hours=1)
    server.add_sequence(
        "logcat",
        staying(
            ("stdout", at(0, "m0") + at(1, "m1") + at(2, "m2")),
            t=_resume.t_arg(since),
        ),
    )
    s = mode.device_stream(device, since=since).start()
    items, error = run(s, 3)
    assert error is None
    assert shape(items) == ["m0", "m1", "m2"]
    assert not any(isinstance(item, Gap) for item in items)
    summary = s.summary.devices[0]
    assert (summary.gaps, summary.lines, summary.entries) == (0, 3, 3)
    assert summary.complete


def test_with_a_condition_on_the_app_the_clock_is_read_as_with_since_none(
    server: FakeAdbServer, mode: Mode
) -> None:
    """The backlog from ``since`` on is judged as without ``since``.

    The device clock (``BASE``) tells the backlog from new lines: a backlog
    line of an app id the list does not name belongs to a removed app (no
    count), and no start marker is written.
    """
    since = BASE - timedelta(seconds=10)
    output = (
        uat(-20, "older")
        + uat(-5, "backlog of a")
        + uat(-4, "removed app", uid=NEW)
        + uat(1, "new of a")
    )
    s = begin(
        server,
        mode,
        Package(A),
        uids={A: APP_A},
        logcat=staying(("stdout", output), t=_resume.t_arg(since)),
        since=since,
    )
    items, error = run(s, 2)
    assert error is None
    assert [(e.message, e.package) for e in items if isinstance(e, LogEntry)] == [
        ("backlog of a", A),
        ("new of a", A),
    ]
    assert programs(server) == ["date", "pm", "getprop", "logcat"]
    assert server.logged == []  # no marker
    assert attributor_of(s).boundary == float(CLOCK)
    summary = s.summary.devices[0]
    assert (summary.lines, summary.entries, summary.unattributed) == (4, 2, 0)


# -- Refusals ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "error", "text"),
    [
        (SINCE.replace(tzinfo=None), ValueError, "timezone-aware"),
        ("then", ValueError, "got 'then'"),
        (1_700_000_000.0, TypeError, "not float"),
        (date(2026, 11, 16), TypeError, "not date"),
        (BASE.timestamp, TypeError, "not builtin_function_or_method"),
    ],
    ids=["naive", "string", "float", "date", "callable"],
)
def test_a_stream_refuses_a_bad_since_before_any_io(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    value: object,
    error: type[Exception],
    text: str,
) -> None:
    (device,) = attach(server, "a")
    # A serial string would be looked up on this server: the check comes first.
    monkeypatch.setenv("ADB_SERVER_SOCKET", server.address)
    before = list(server.requests)
    with pytest.raises(error, match=text):
        mode.stream([device], since=value)
    with pytest.raises(error, match=text):
        mode.device_stream(device, since=value)
    with pytest.raises(error, match=text):
        mode.stream(["not-looked-up"], since=value)
    assert server.requests == before
    assert server.records == []


def test_the_public_annotations_name_datetime() -> None:
    for function in (logprobe.stream, logprobe.astream, Device.stream, Device.dump):
        assert "datetime" in str(function.__annotations__["since"])


@pytest.mark.usefixtures("fast_backoff")
def test_a_replayed_line_older_than_the_time_that_was_never_read_is_no_gap(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        released(("stdout", at(1.5, "m1"))),
        # The replay starts before the time and brings a line from before it
        # that the first connection never read: it is not delivered, so it is
        # no loss.
        staying(
            ("stdout", at(0.3, "unseen older") + at(1.5, "m1") + at(3, "m3")),
            t=expect_t(1.5),
        ),
    )
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["m1", "m3"]
    summary = s.summary.devices[0]
    assert (summary.reconnects, summary.gaps) == (1, 0)
    assert summary.complete


def test_a_parsed_line_without_a_zone_is_delivered(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    naive = at(0, "no zone").replace(b" +0000 ", b" ")
    server.add_sequence("logcat", staying(("stdout", naive + at(2, "later"))))
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["no zone", "later"]
    first = items[0]
    assert isinstance(first, LogEntry)
    assert first.parsed
    assert first.logged_at.tzinfo is None


@pytest.mark.usefixtures("fast_backoff")
def test_an_unread_line_older_than_the_time_does_not_end_the_replay_check(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        released(("stdout", at(5, "A") + at(2, "B"))),
        # The older line comes before a replayed one; the check must still
        # drop B as a replay.
        staying(
            ("stdout", at(5, "A") + at(0, "C") + at(2, "B") + at(6, "D")),
            t=expect_t(5),
        ),
    )
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 3)
    assert error is None
    assert shape(items) == ["A", "B", "D"]
    assert s.summary.devices[0].gaps == 0


@pytest.mark.usefixtures("fast_backoff")
def test_a_known_gap_is_still_reported_when_an_older_line_follows(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        released(("stdout", at(5, "A"))),
        # X was never read and is after since but before the replay start: a
        # loss. C is older than since. The gap must come when C ends the check.
        staying(
            ("stdout", at(3, "X") + at(5, "A") + at(0, "C")),
            t=expect_t(5),
        ),
    )
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 3)
    assert error is None
    assert shape(items) == ["A", "X", "continuity_unknown/released"]
    assert s.summary.devices[0].gaps == 1


@pytest.mark.usefixtures("fast_backoff")
def test_a_replayed_older_line_is_counted_once(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    late = datetime(2026, 11, 16, 3, 0, 4, 500000, tzinfo=BASE.tzinfo)
    server.add_sequence(
        "logcat",
        released(("stdout", at(5, "A") + at(2, "B"))),
        staying(
            ("stdout", at(5, "A") + at(4.25, "C") + at(2, "B") + at(6, "D")),
            t=expect_t(5),
        ),
    )
    s = mode.device_stream(device, since=late).start()
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["A", "D"]
    summary = s.summary.devices[0]
    assert (summary.lines, summary.gaps) == (4, 0)  # A, B, C, D: B only once


def test_an_older_line_ends_the_check_with_its_known_gap() -> None:
    """At the check itself: X (never read, after since) is a known loss; once
    A, the last expected replay, came back and no older replay is due, C (from
    before since) ends the check at once with that gap, without waiting for the
    idle limit."""
    from logprobe._framing import FramedLine
    from logprobe._resume import ResumeCheck

    check = ResumeCheck(
        serial="a",
        cursor=BASE + timedelta(seconds=5),
        start=BASE + timedelta(seconds=4),
        expected={b"A": 1},
        older={},
        cause="released",
        detected_at=BASE + timedelta(seconds=10),
        since=BASE + timedelta(seconds=1),
    )
    assert check.admit(FramedLine(b"X"), BASE + timedelta(seconds=3))
    assert not check.admit(FramedLine(b"A"), BASE + timedelta(seconds=5))
    assert check.admit(FramedLine(b"C"), BASE)
    assert check.finished
    gap = check.gap()
    assert gap is not None
    assert gap.reason == "continuity_unknown"


@pytest.mark.usefixtures("fast_backoff")
def test_an_older_line_does_not_end_the_check_before_a_late_unread_line(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        released(("stdout", at(5, "A"))),
        # C is from before since; X was never read, is after since and before
        # the replay start: lines may be missing there, so a gap comes first.
        staying(
            ("stdout", at(5, "A") + at(0.9, "C") + at(1.5, "X") + at(6, "D")),
            t=expect_t(5),
        ),
    )
    s = mode.device_stream(device, since=SINCE).start()
    items, error = run(s, 4)
    assert error is None
    assert shape(items) == ["A", "continuity_unknown/released", "X", "D"]
    assert s.summary.devices[0].gaps == 1


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_a_dump_from_a_time_reads_the_chosen_buffers(
    fake: FakeAdbServer, device: Device, how: str
) -> None:
    fake.add_sequence("logcat", ShellScript(steps=[("stdout", at(2, "later"))]))
    kwargs: dict[str, Any] = {"since": SINCE, "buffers": ("main", "crash")}
    if how == "async":
        entries = asyncio.run(device.adump(**kwargs))
    else:
        entries = device.dump(**kwargs)
    assert [e.message for e in entries] == ["later"]
    assert logcat_commands(fake) == [f"{FORMAT} -b main -b crash -d -T {SINCE_T}"]
