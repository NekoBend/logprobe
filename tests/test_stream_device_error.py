"""``on_device_error``: what one device's failure does to the others."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import DeviceFailed, Gap, LogEntry, LogprobeError
from logprobe import _feed as feed_module
from tests.fake_adb_server import FakeAdbServer, ShellScript, Wait
from tests.stream_support import GUARD, attach, hold, kill_if_hung, lines, wait_until

if TYPE_CHECKING:
    from tests.stream_modes import Mode


def _lost(first: int, count: int) -> ShellScript:
    """A logcat that sends ``count`` lines and then loses its connection."""
    return ShellScript(steps=[("stdout", lines(first, count))], exit_status=None)


def _label(item: LogEntry | Gap | DeviceFailed) -> str:
    if isinstance(item, DeviceFailed):
        return f"failed/{item.serial}/{item.error.code}"
    if isinstance(item, Gap):
        return f"gap/{item.serial}"
    return f"{item.serial}/{item.message}"


def test_continue_lets_the_other_devices_go_on(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 3)), serial="a")
    server.add_sequence("logcat", _lost(10, 2), serial="b")
    s = mode.stream([device_a, device_b], reconnect=0, on_device_error="continue")
    got: list[str] = []
    with caplog.at_level(logging.WARNING, logger="logprobe"), s:
        for item in s.items():  # raises nothing
            got.append(_label(item))
            if isinstance(item, DeviceFailed):
                assert server.wait_reached("hold-a")
                assert server.inject(lines(3, 1), "a") == 1  # a goes on
            if got[-1] == "a/m3":
                s.stop()
    assert sorted(got) == sorted(
        ["a/m0", "a/m1", "a/m2", "a/m3", "b/m10", "b/m11", "failed/b/device_lost"]
    )
    assert got.index("failed/b/device_lost") > got.index("b/m11")  # after b's lines
    summary_a, summary_b = s.summary.devices
    assert (summary_a.end, summary_a.error) == ("stopped", None)
    assert summary_b.end == "failed"
    assert summary_b.error is not None
    assert summary_b.error.code == "device_lost"
    assert not s.summary.complete
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert [m for m in warnings if "on_device_error" in m] == [
        "b failed (device_lost: the log connection to b ended); with "
        "on_device_error='continue' only this device ends"
    ]


def test_plain_iteration_skips_the_failure_record(
    server: FakeAdbServer, mode: Mode
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 1)), serial="a")
    server.add_sequence("logcat", _lost(10, 1), serial="b")
    s = mode.stream([device_a, device_b], reconnect=0, on_device_error="continue")
    got: list[str] = []
    with s:
        for entry in s:
            got.append(f"{entry.serial}/{entry.message}")
            if len(got) == 2:
                # Both lines are in; b's failure record follows or came already.
                wait_until(lambda: s.summary.devices[1].end is not None)
                s.stop()
    assert sorted(got) == ["a/m0", "b/m10"]


def test_continue_raises_the_first_error_once_every_device_failed(
    server: FakeAdbServer, mode: Mode
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", _lost(0, 1), serial="a")
    server.add_sequence(
        "logcat",
        ShellScript(steps=[("stdout", lines(10, 1)), Wait("b-ends")], exit_status=None),
        serial="b",
    )
    s = mode.stream([device_a, device_b], reconnect=0, on_device_error="continue")
    got: list[str] = []

    def take() -> None:
        with s:
            for item in s.items():
                got.append(_label(item))
                if got[-1] == "failed/a/device_lost":
                    server.release("b-ends")  # b fails after a

    with pytest.raises(LogprobeError) as info:
        take()
    summary_a, summary_b = s.summary.devices
    assert info.value is summary_a.error  # the first failure is raised
    with pytest.raises(LogprobeError) as again:
        s.join(GUARD)
    assert again.value is info.value
    assert [summary_a.end, summary_b.end] == ["failed", "failed"]
    # Each device that failed has its record, the last one too.
    assert [label for label in got if label.startswith("failed/")] == [
        "failed/a/device_lost",
        "failed/b/device_lost",
    ]


def test_a_failing_log_handler_does_not_keep_a_device_from_ending(
    server: FakeAdbServer, mode: Mode
) -> None:
    class Raising(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            if "on_device_error" in record.getMessage():
                msg = "handler"
                raise RuntimeError(msg)

        def handleError(self, record: logging.LogRecord) -> None:  # noqa: N802, ARG002
            raise

    handler = Raising()
    logger = logging.getLogger("logprobe")
    logger.addHandler(handler)
    try:
        device_a, device_b = attach(server, "a", "b")
        server.add_sequence("logcat", hold("a", lines(0, 1)), serial="a")
        server.add_sequence("logcat", _lost(10, 1), serial="b")
        s = mode.stream([device_a, device_b], reconnect=0, on_device_error="continue")
        got: list[str] = []
        with kill_if_hung(s), s:
            for item in s.items():
                got.append(_label(item))
                if isinstance(item, DeviceFailed):
                    s.stop()
        assert "failed/b/device_lost" in got
    finally:
        logger.removeHandler(handler)


def test_an_internal_error_stops_every_device_even_with_continue(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    """a fails on its own first; then a fault in logprobe on b ends c too."""
    device_a, device_b, device_c = attach(server, "a", "b", "c")
    server.add_sequence("logcat", _lost(0, 1), serial="a")
    server.add_sequence(
        "logcat",
        ShellScript(steps=[Wait("b-reads"), ("stdout", lines(10, 1)), Wait("b")]),
        serial="b",
    )
    server.add_sequence("logcat", hold("c", lines(20, 1)), serial="c")
    feed = feed_module.Feeder.feed

    def broken(self: feed_module.Feeder, out: bytes) -> list[Any]:
        if self.serial == "b":
            msg = "bug"
            raise ZeroDivisionError(msg)
        return feed(self, out)

    monkeypatch.setattr(feed_module.Feeder, "feed", broken)
    s = mode.stream(
        [device_a, device_b, device_c], reconnect=0, on_device_error="continue"
    )
    got: list[str] = []

    def take() -> None:
        with s:
            for item in s.items():
                got.append(_label(item))
                if got[-1] == "failed/a/device_lost":
                    server.release("b-reads")  # now b's reader fails

    with pytest.raises(LogprobeError) as info:
        take()
    summary_a, summary_b, summary_c = s.summary.devices
    assert info.value.code == "internal_error"
    assert info.value is summary_b.error
    with pytest.raises(LogprobeError) as again:
        s.join(GUARD)
    assert again.value is info.value
    assert [summary_a.end, summary_b.end, summary_c.end] == [
        "failed",
        "failed",
        "stopped_by_other_device",
    ]
    assert "failed/b/internal_error" not in got  # no record for the fault


@pytest.mark.parametrize(
    ("value", "error"),
    [("stop", ValueError), ("", ValueError), (None, TypeError), (1, TypeError)],
)
def test_on_device_error_is_checked_at_call_time(
    server: FakeAdbServer, mode: Mode, value: object, error: type[Exception]
) -> None:
    devices = attach(server, "a", "b")
    before = list(server.requests)
    with pytest.raises(error):
        mode.stream(devices, on_device_error=value)
    assert server.requests == before


def test_the_default_still_stops_every_device(
    server: FakeAdbServer, mode: Mode
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 1)), serial="a")
    server.add_sequence("logcat", _lost(10, 1), serial="b")
    s = mode.stream([device_a, device_b], reconnect=0)
    got: list[str] = []
    with pytest.raises(LogprobeError) as info, s:
        got.extend(_label(item) for item in s.items())
    assert info.value.code == "device_lost"
    assert [device.end for device in s.summary.devices] == [
        "stopped_by_other_device",
        "failed",
    ]
    assert not [label for label in got if label.startswith("failed/")]
