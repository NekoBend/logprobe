"""``buffers=``: which log buffers dumps and streams read (``logcat -b``)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any

import pytest

import logprobe
from logprobe import Device, LogprobeError, _adb, _resume
from tests.fake_adb_server import FakeAdbServer, ShellScript, program_of
from tests.stream_support import attach, wait_until
from tests.test_stream_resume import at, expect_t, released, run, staying

if TYPE_CHECKING:
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

SERIAL = "emulator-5554"
FORMAT = "logcat -v threadtime -v year -v usec -v zone -v uid"


def logcat_commands(server: FakeAdbServer) -> list[str]:
    return [
        program_of(r.command)
        for r in list(server.records)
        if program_of(r.command).startswith("logcat")
    ]


# -- The argument -------------------------------------------------------------


def test_the_argv_gets_one_dash_b_per_buffer_after_the_format() -> None:
    argv = _adb.logcat_argv(dump=True, tail=5, t=None, buffers=("main", "crash"))
    assert " ".join(argv) == f"{FORMAT} -b main -b crash -d -t 5"
    assert " ".join(_adb.logcat_argv(dump=True, tail=None, t=None)) == f"{FORMAT} -d"


def test_buffers_are_checked_and_repeats_dropped() -> None:
    assert _adb.check_buffers(None) is None
    assert _adb.check_buffers(["crash", "main", "crash"]) == ("crash", "main")
    assert _adb.check_buffers(tuple(_adb.BUFFERS)) == _adb.BUFFERS


@pytest.mark.parametrize(
    ("value", "error", "text"),
    [
        ("main", TypeError, "list or tuple"),  # one string would be its letters
        ({"main"}, TypeError, "list or tuple"),
        (["main", 1], TypeError, "strings"),
        ([], ValueError, "at least one"),
        (["all"], ValueError, "unknown log buffer 'all'"),
        (["Main"], ValueError, "unknown log buffer"),
        (["security"], ValueError, "unknown log buffer"),
    ],
)
def test_invalid_buffers_are_refused(
    value: object, error: type[Exception], text: str
) -> None:
    with pytest.raises(error, match=text):
        _adb.check_buffers(value)


# -- Dumps --------------------------------------------------------------------


@pytest.fixture
def device(fake: FakeAdbServer) -> Device:
    fake.add_device(SERIAL)
    fake.features[SERIAL] = ["shell_v2"]
    return Device(SERIAL, adb_server=fake.address, start_server=False)


def dump(device: Device, how: str, **kwargs: Any) -> list[logprobe.LogEntry]:  # noqa: ANN401
    if how == "async":
        return asyncio.run(device.adump(**kwargs))
    return device.dump(**kwargs)


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_a_dump_reads_the_buffers_it_names(
    fake: FakeAdbServer, device: Device, how: str
) -> None:
    line = at(0, "m").decode()
    for _ in range(2):
        fake.add_sequence("logcat", ShellScript(steps=[("stdout", line.encode())]))
    assert [e.message for e in dump(device, how, buffers=["crash", "main"])] == ["m"]
    assert [e.message for e in dump(device, how)] == ["m"]
    assert logcat_commands(fake) == [f"{FORMAT} -b crash -b main -d", f"{FORMAT} -d"]
    assert fake.wait_idle()


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_a_buffer_the_device_lacks_is_logcat_failed(
    fake: FakeAdbServer, device: Device, how: str
) -> None:
    fake.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stderr", b"Unable to open log device '/dev/log/kernel'\n")],
            exit_status=1,
        ),
    )
    with pytest.raises(LogprobeError) as info:
        dump(device, how, buffers=("kernel",))
    assert info.value.code == "logcat_failed"
    assert "kernel" in str(info.value.details["stderr"])
    assert fake.wait_idle()


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_a_dump_checks_buffers_before_any_io(
    fake: FakeAdbServer, device: Device, how: str
) -> None:
    before = list(fake.requests)
    with pytest.raises(ValueError, match="unknown log buffer 'all'"):
        dump(device, how, buffers=["all"])
    assert fake.requests == before  # nothing was sent to the server


# -- Streams ------------------------------------------------------------------


def test_a_stream_reads_the_buffers_it_names_also_after_a_reconnect(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_resume, "backoff", lambda _failures: 0.01)
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        released(("stdout", at(0, "m0"))),
        staying(("stdout", at(0, "m0") + at(1, "m1")), t=expect_t(0)),
    )
    s = mode.device_stream(device, buffers=("main", "system")).start()
    items, error = run(s, 2)
    assert error is None
    assert len(items) == 2
    first, second = logcat_commands(server)
    assert first == f"{FORMAT} -b main -b system"
    assert second.startswith(f"{FORMAT} -b main -b system -T ")


def test_since_now_without_main_is_refused_before_any_io(
    server: FakeAdbServer, mode: Mode
) -> None:
    (device,) = attach(server, "a")
    before = list(server.requests)
    with pytest.raises(ValueError, match="since='now' needs the main buffer"):
        mode.device_stream(device, since="now", buffers=["crash"])
    with pytest.raises(ValueError, match="unknown log buffer"):
        mode.stream([device], buffers=["all"])
    assert server.requests == before


def test_a_serial_string_is_not_resolved_when_buffers_are_wrong(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ADB_SERVER_SOCKET", server.address)
    server.add_device("a")
    before = list(server.requests)
    with pytest.raises(ValueError, match="unknown log buffer"):
        mode.stream(["a"], buffers=["all"])
    assert server.requests == before  # the serial was not looked up


def test_flush_without_main_is_refused(server: FakeAdbServer, mode: Mode) -> None:
    (device,) = attach(server, "a")
    server.add_sequence("logcat", staying(("stdout", at(0, "m0"))))
    s = mode.device_stream(device, buffers=["crash"]).start()
    wait_until(lambda: logcat_commands(server))
    before = list(server.requests)
    with pytest.raises(ValueError, match="flush needs the main buffer"):
        s.stop(flush=1.0)
    assert server.requests == before  # no flush marker was written
    s.stop()
    s.join(10)
    assert logcat_commands(server) == [f"{FORMAT} -b crash"]


def test_with_continue_a_device_without_the_buffer_fails_alone(
    server: FakeAdbServer, mode: Mode
) -> None:
    devices = attach(server, "a", "b")
    server.add_sequence("logcat", staying(("stdout", at(0, "m0"))), serial="a")
    server.add_sequence(
        "logcat",
        ShellScript(
            steps=[("stderr", b"Unable to open log device '/dev/log/kernel'\n")],
            exit_status=1,
        ),
        serial="b",
    )
    s = mode.stream(
        devices, buffers=("kernel",), reconnect=0.0, on_device_error="continue"
    ).start()
    items = s.items()
    got = [next(items), next(items)]
    failed = [i for i in got if isinstance(i, logprobe.DeviceFailed)]
    assert [f.serial for f in failed] == ["b"]
    assert failed[0].error.code == "logcat_failed"
    assert [i.message for i in got if isinstance(i, logprobe.LogEntry)] == ["m0"]
    # Device a goes on after b failed.
    assert server.inject(at(1, "m1"), serial="a") == 1
    after = next(items)
    assert isinstance(after, logprobe.LogEntry)
    assert (after.serial, after.message) == ("a", "m1")
    s.stop()
    s.join(10)
    assert s.summary.devices[1].end == "failed"
    assert s.summary.devices[0].error is None


@pytest.mark.parametrize("how", ["blocking", "async"])
def test_a_snapshot_reads_the_buffers_it_names(
    fake: FakeAdbServer, device: Device, how: str
) -> None:
    for _ in range(2):
        fake.add_sequence("logcat", ShellScript(steps=[("stdout", at(0, "m"))]))

    def snap(**kwargs: Any) -> logprobe.DumpResult:  # noqa: ANN401
        if how == "async":
            return asyncio.run(device.asnapshot(**kwargs))
        return device.snapshot(**kwargs)

    assert [e.message for e in snap(buffers=["crash", "main"]).entries] == ["m"]
    assert snap().complete
    assert logcat_commands(fake) == [f"{FORMAT} -b crash -b main -d", f"{FORMAT} -d"]
    before = list(fake.requests)
    with pytest.raises(ValueError, match="unknown log buffer 'all'"):
        snap(buffers=["all"])
    assert fake.requests == before
    assert fake.wait_idle()
