"""``on_device_error``: what one device's failure does to the others."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import DeviceFailed, Gap, LogEntry, LogprobeError
from logprobe import _feed as feed_module
from tests.fake_adb_server import FakeAdbServer, ShellScript
from tests.stream_support import attach, hold, lines, wait_until

if TYPE_CHECKING:
    from tests.stream_modes import Mode, StreamLike


def _lost(first: int, count: int) -> ShellScript:
    """A logcat that sends ``count`` lines and then loses its connection."""
    return ShellScript(steps=[("stdout", lines(first, count))], exit_status=None)


def _label(item: LogEntry | Gap | DeviceFailed) -> str:
    if isinstance(item, DeviceFailed):
        return f"failed/{item.serial}/{item.error.code}"
    if isinstance(item, Gap):
        return f"gap/{item.serial}"
    return f"{item.serial}/{item.message}"


def _items_until_failed(s: StreamLike) -> list[str]:
    """Take items until a device failed, then stop and take the rest."""
    got: list[str] = []
    items = s.items()
    for item in items:
        got.append(_label(item))
        if isinstance(item, DeviceFailed):
            s.stop()
    return got


def test_continue_lets_the_other_devices_go_on(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 3)), serial="a")
    server.add_sequence("logcat", _lost(10, 2), serial="b")
    s = mode.stream([device_a, device_b], reconnect=0, on_device_error="continue")
    with caplog.at_level(logging.WARNING, logger="logprobe"), s:
        got = _items_until_failed(s)  # raises nothing
    assert sorted(got) == sorted(
        ["a/m0", "a/m1", "a/m2", "b/m10", "b/m11", "failed/b/device_lost"]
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
        "b failed (device_lost: the log connection to b ended); the other "
        "devices go on (on_device_error='continue')"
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
    server.add_sequence("logcat", _lost(10, 1), serial="b")
    s = mode.stream([device_a, device_b], reconnect=0, on_device_error="continue")
    got: list[str] = []
    with pytest.raises(LogprobeError) as info, s:
        got.extend(_label(item) for item in s.items())
    errors = [device.error for device in s.summary.devices]
    assert info.value in errors
    assert info.value.code == "device_lost"
    assert [device.end for device in s.summary.devices] == ["failed", "failed"]
    # Only the device that failed while another went on has a record.
    assert len([label for label in got if label.startswith("failed/")]) == 1


def test_an_internal_error_stops_every_device_even_with_continue(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 1)), serial="a")
    server.add_sequence("logcat", hold("b", lines(10, 1)), serial="b")
    feed = feed_module.Feeder.feed

    def broken(self: feed_module.Feeder, out: bytes) -> list[Any]:
        if self.serial == "b":
            msg = "bug"
            raise ZeroDivisionError(msg)
        return feed(self, out)

    monkeypatch.setattr(feed_module.Feeder, "feed", broken)
    s = mode.stream([device_a, device_b], reconnect=0, on_device_error="continue")
    with pytest.raises(LogprobeError) as info, s:
        for _entry in s:
            pass
    assert info.value.code == "internal_error"
    assert [device.end for device in s.summary.devices] == [
        "stopped_by_other_device",
        "failed",
    ]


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
