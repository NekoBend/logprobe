"""Whether a serial still means the same device after a reconnect.

The first half tests how the answer of a device is read and compared; the second
runs the blocking and the asyncio stream against the fake adb server. A test
that changes the answer between the start and a reconnect gives the command a
script per connection, so nothing depends on how fast the reconnect comes.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pytest
from adbwire.select import DeviceIdentity

from logprobe import DeviceFailed, LogEntry, LogprobeError, _marks, _resume
from logprobe._adb import ShellResult
from logprobe._identity import Seen, compare, read_seen
from tests.fake_adb_server import ShellScript, Wait, identity_of, is_identity
from tests.stream_support import attach
from tests.test_stream_resume import (
    FAST,
    at,
    lost,
    released,
    run,
    shape,
    start,
    staying,
    watched,
)
from tests.test_stream_resume import fast_backoff as fast_backoff
from tests.test_stream_resume import fast_tick as fast_tick
from tests.test_stream_resume import no_threads_left as no_threads_left

if TYPE_CHECKING:
    from collections.abc import Callable

    from logprobe import Gap
    from tests.fake_adb_server import FakeAdbServer, Step
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

_BOOT_1 = "00000001-0000-4000-8000-000000000000"
_BOOT_2 = "00000002-0000-4000-8000-000000000000"


# --- reading the answer ---------------------------------------------------------------


def _result(stdout: bytes, exit_status: int | None = 0) -> ShellResult:
    return ShellResult(exit_status, stdout, b"")


def _read(stdout: bytes) -> Seen:
    seen = read_seen(_result(stdout))
    assert seen is not None
    return seen


@pytest.mark.parametrize(
    "result",
    [
        None,
        _result(identity_of(), exit_status=1),
        _result(identity_of(), exit_status=None),
        _result(b""),
        _result(b"".join(identity_of().splitlines(keepends=True)[:5])),
        _result(identity_of() + b"more\n"),
    ],
    ids=["no-result", "status-1", "no-status", "empty", "five-lines", "seven-lines"],
)
def test_an_answer_that_cannot_be_used_reads_as_none(
    result: ShellResult | None,
) -> None:
    """A half answer must not pass for a device that lacks some values."""
    assert read_seen(result) is None


def test_the_values_of_an_answer_are_read() -> None:
    seen = _read(identity_of(emulator=True, serialno="E1", boot=2, avd=("Pixel", "")))
    identity: DeviceIdentity = seen.identity
    assert identity.emulator
    assert (identity.serialno, identity.fingerprint) == ("E1", "brand/device:16/1")
    assert identity.boot_id == _BOOT_2
    assert seen.avd == "Pixel"


@pytest.mark.parametrize(
    ("names", "expected"),
    [
        (("New", ""), "New"),
        (("", "Old"), "Old"),
        (("New", "Old"), "New"),
        (("", ""), ""),
    ],
    ids=["first", "second", "both", "neither"],
)
def test_the_name_of_a_virtual_device_comes_from_either_property(
    names: tuple[str, str], expected: str
) -> None:
    """New images set one property and old ones another."""
    assert _read(identity_of(avd=names)).avd == expected


def test_crlf_line_ends_are_not_part_of_the_values() -> None:
    answer = identity_of(emulator=True, avd=("", "Pixel"))
    assert _read(answer.replace(b"\n", b"\r\n")) == _read(answer)


@pytest.mark.parametrize(
    ("answer", "emulated"),
    [
        (identity_of(), False),
        (identity_of(emulator=True), True),
        (identity_of(avd=("Pixel", "")), True),
    ],
    ids=["neither", "property", "name-only"],
)
def test_a_name_alone_makes_an_emulator(*, answer: bytes, emulated: bool) -> None:
    assert _read(answer).emulated is emulated


# --- comparing two answers ------------------------------------------------------------

_REAL = identity_of()
_EMULATOR = identity_of(emulator=True, serialno="EMU", avd=("one", ""))


def _changed(
    answer: bytes,
    *,
    boot_id: str | None = None,
    serialno: str | None = None,
    fingerprint: str | None = None,
    avd: str | None = None,
) -> Seen:
    """``answer`` read with some of its values replaced."""
    seen = _read(answer)
    old = seen.identity
    identity = DeviceIdentity(
        old.emulator,
        old.serialno if serialno is None else serialno,
        old.fingerprint if fingerprint is None else fingerprint,
        old.boot_id if boot_id is None else boot_id,
    )
    return Seen(identity, seen.avd if avd is None else avd)


def _without(answer: bytes, *values: str) -> Seen:
    """``answer`` read with some of its values empty."""
    return _changed(answer, **dict.fromkeys(values, ""))


@pytest.mark.parametrize(
    ("before", "now", "expected"),
    [
        # nothing was read
        (None, _read(_REAL), "unknown"),
        (_read(_REAL), None, "unknown"),
        (None, None, "unknown"),
        # the serial number or the name differs, whatever else does
        (_read(_REAL), _changed(_REAL, serialno="X"), "other"),
        (_read(_REAL), _changed(_REAL, serialno="X", fingerprint="f"), "other"),
        (_read(_EMULATOR), _changed(_EMULATOR, avd="two"), "other"),
        (_read(_EMULATOR), _changed(_EMULATOR, avd="two", boot_id=_BOOT_2), "other"),
        # the build differs, or only one side is an emulator
        (_read(_REAL), _changed(_REAL, fingerprint="f"), "unknown"),
        (_read(_REAL), _read(identity_of(emulator=True)), "unknown"),
        (_read(identity_of(emulator=True)), _read(_REAL), "unknown"),
        # the boot id is the same
        (_read(_REAL), _read(_REAL), "same"),
        (_read(_EMULATOR), _read(_EMULATOR), "same"),
        # restarted: an emulator is known by its name, a device by its serial number
        (_read(_EMULATOR), _changed(_EMULATOR, boot_id=_BOOT_2), "same"),
        (_read(_REAL), _changed(_REAL, boot_id=_BOOT_2), "same"),
        # two emulators of one image: the same serial number and build
        (_read(_EMULATOR), _changed(_EMULATOR, boot_id=_BOOT_2, avd="two"), "other"),
        (
            _without(_EMULATOR, "avd"),
            _changed(_EMULATOR, boot_id=_BOOT_2, avd=""),
            "unknown",
        ),
        # no property says emulator, but there is a name: the name decides
        (
            _read(identity_of(avd=("one", ""))),
            _changed(identity_of(avd=("one", "")), boot_id=_BOOT_2),
            "same",
        ),
        (
            _read(identity_of(avd=("one", ""))),
            _changed(identity_of(avd=("one", "")), boot_id=_BOOT_2, avd="two"),
            "other",
        ),
        # without the name only one side looks like an emulator
        (_read(identity_of(avd=("one", ""))), _read(_REAL), "unknown"),
        (_read(_REAL), _read(identity_of(avd=("one", ""))), "unknown"),
        # no boot id and no proof
        (
            _without(_REAL, "boot_id", "serialno"),
            _without(_REAL, "boot_id", "serialno"),
            "unknown",
        ),
        (
            _without(_EMULATOR, "boot_id", "avd"),
            _without(_EMULATOR, "boot_id", "avd"),
            "unknown",
        ),
    ],
)
def test_compare_follows_the_rows_of_the_module(
    before: Seen | None, now: Seen | None, expected: str
) -> None:
    assert compare(before, now) == expected


@pytest.mark.parametrize(
    ("answer", "value", "same_boot", "restarted"),
    [
        (_REAL, "serialno", "same", "unknown"),
        (_REAL, "fingerprint", "same", "same"),
        (_REAL, "boot_id", "same", "same"),
        (_REAL, "avd", "same", "same"),
        (_EMULATOR, "serialno", "same", "same"),
        (_EMULATOR, "fingerprint", "same", "same"),
        (_EMULATOR, "boot_id", "same", "same"),
        (_EMULATOR, "avd", "same", "unknown"),
    ],
    ids=[
        f"{kind}-{value}"
        for kind in ("device", "emulator")
        for value in ("serialno", "fingerprint", "boot_id", "avd")
    ],
)
@pytest.mark.parametrize("side", ["before", "now", "both"])
def test_a_missing_value_proves_nothing(
    answer: bytes, value: str, same_boot: str, restarted: str, side: str
) -> None:
    """A value counts only when it was read both times.

    ``restarted`` is for a second boot id; a missing boot id is no restart that
    could be seen, so the proof of the last row applies.
    """
    for boot, expected in ((_BOOT_1, same_boot), (_BOOT_2, restarted)):
        before = _read(answer)
        now = _changed(answer, boot_id=boot)
        if side != "now":
            before = _without(answer, value)
        if side != "before":
            missing = _without(answer, value)
            kept = "" if value == "boot_id" else boot
            now = Seen(missing.identity._replace(boot_id=kept), missing.avd)
        assert compare(before, now) == expected, boot


# --- the stream -----------------------------------------------------------------------


def _answers(server: FakeAdbServer, *outputs: bytes, serial: str | None = None) -> None:
    """One answer for each time the command runs: the start, then each reconnect."""
    scripts = [ShellScript(steps=[("stdout", output)]) for output in outputs]
    server.add_sequence("sh -c", *scripts, serial=serial)


def _logcat(
    server: FakeAdbServer, end: Callable[..., ShellScript], *, serial: str | None = None
) -> None:
    """A first connection that ends by ``end``, then one with a new line."""
    server.add_sequence(
        "logcat",
        end(("stdout", at(0, "m0"))),
        staying(("stdout", at(0, "m0") + at(1, "m1"))),
        serial=serial,
    )


def _assert_ended(s_error: LogprobeError | None, serial: str, reason: str) -> None:
    assert s_error is not None
    assert s_error.code == "device_lost"
    assert s_error.details == {"serial": serial, "reason": reason}


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize(
    ("first", "second"),
    [
        (identity_of(), identity_of()),
        (identity_of(), identity_of(boot=2)),
        (
            _EMULATOR,
            identity_of(emulator=True, serialno="EMU", boot=2, avd=("one", "")),
        ),
    ],
    ids=["same-boot", "restarted", "emulator-restarted"],
)
def test_the_same_device_goes_on_after_a_lost_connection(
    server: FakeAdbServer, mode: Mode, first: bytes, second: bytes
) -> None:
    _answers(server, first, second)
    _logcat(server, lost)
    s = start(server, mode)
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["m0", "m1"]
    assert s.summary.devices[0].reconnects == 1
    assert len(server.identity_reads) == 2


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("end", [lost, released], ids=["lost", "released"])
def test_another_device_ends_the_stream_before_any_of_its_lines(
    server: FakeAdbServer, mode: Mode, end: Callable[..., ShellScript]
) -> None:
    """Also after a cut-off, where a device that says nothing would go on."""
    _answers(server, identity_of(), identity_of(serialno="OTHER", boot=2))
    _logcat(server, end)
    s = start(server, mode)
    items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "a", "another_device")
    summary = s.summary.devices[0]
    assert summary.error is error
    assert (summary.lines, summary.reconnects) == (1, 0)


# An answer at a reconnect that says nothing: the command printed nothing or failed.
_USELESS = {
    "nothing-printed": ShellScript(),
    "failed": ShellScript(steps=[("stdout", identity_of())], exit_status=1),
}


def _second_read(server: FakeAdbServer, script: ShellScript) -> None:
    """The start is answered; the first reconnect gets ``script``."""
    good = ShellScript(steps=[("stdout", identity_of())])
    server.add_sequence("sh -c", good, script)


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("useless", _USELESS.values(), ids=_USELESS)
def test_an_unreadable_identity_after_a_lost_connection_ends_the_stream(
    server: FakeAdbServer, mode: Mode, useless: ShellScript
) -> None:
    """The command ended, so this is the answer: the device is not asked again
    although the reconnect budget is not used up."""
    _second_read(server, useless)
    _logcat(server, lost)
    s = start(server, mode)
    items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "a", "identity_unknown")
    assert len(server.identity_reads) == 2


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("useless", _USELESS.values(), ids=_USELESS)
def test_an_unreadable_identity_after_a_cut_off_goes_on(
    server: FakeAdbServer, mode: Mode, useless: ShellScript
) -> None:
    """The device answered at once, so it was hardly away."""
    _second_read(server, useless)
    _logcat(server, released)
    s = start(server, mode)
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["m0", "m1"]
    assert s.summary.devices[0].reconnects == 1


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("end", [lost, released], ids=["lost", "released"])
@pytest.mark.parametrize("printed", [b"", identity_of()], ids=["nothing", "all"])
def test_a_dropped_identity_command_is_a_failed_attempt(
    server: FakeAdbServer,
    mode: Mode,
    end: Callable[..., ShellScript],
    printed: bytes,
) -> None:
    """The connection broke, so the device is asked again at the next attempt."""
    good = ShellScript(steps=[("stdout", identity_of())])
    dropped = ShellScript(steps=[("stdout", printed)], exit_status=None)
    server.add_sequence("sh -c", good, dropped, good)
    replay = ("stdout", at(0, "m0") + at(1, "m1"))
    server.add_sequence(
        "logcat",
        end(("stdout", at(0, "m0"))),
        staying(replay, name="dropped"),
        staying(replay, name="retried"),
    )
    s = start(server, mode)
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["m0", "m1"]
    assert s.summary.devices[0].reconnects == 1
    assert len(server.identity_reads) == 3


@pytest.mark.usefixtures("fast_backoff", "fast_tick")
def test_a_stop_while_the_identity_is_read_ends_the_stream_at_once(
    server: FakeAdbServer, mode: Mode
) -> None:
    good = ShellScript(steps=[("stdout", identity_of())])
    server.add_sequence("sh -c", good, ShellScript(steps=[Wait("who")]))
    _logcat(server, lost)
    s = start(server, mode)
    timer = watched(s)
    items = s.items()
    got = [next(items)]
    assert server.wait_reached("who")
    s.stop()
    got += items
    s.join()
    timer.cancel()
    assert shape(got) == ["m0"]
    assert s.summary.devices[0].error is None


def test_a_slow_identity_command_does_not_fail_the_start(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    server.answer("getprop ro.build.version.sdk", b"36\n")
    server.add_sequence("sh -c", ShellScript(steps=[Wait("never")]))
    server.add_sequence("logcat", staying(("stdout", at(0, "m0"))))
    monkeypatch.setattr(_marks, "COMMAND_LIMIT", 0.2)
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        s = start(server, mode)
        items, error = run(s, 1)
    assert error is None
    assert shape(items) == ["m0"]
    assert "could not read which device a is" in caplog.text


@pytest.mark.parametrize(
    ("end", "second", "reason"),
    [
        (lost, identity_of(), None),
        (released, identity_of(), None),
        (lost, b"", "identity_unknown"),
        (released, b"", "identity_unknown"),
    ],
    ids=["lost-same", "released-same", "lost-unknown", "released-unknown"],
)
def test_a_refused_identity_command_is_a_failed_attempt(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    end: Callable[..., ShellScript],
    second: bytes,
    reason: str | None,
) -> None:
    """It is tried again; and after a failed attempt the device may have been
    away, so an unknown one no longer goes on, also after a cut-off."""
    _answers(server, identity_of(), second)
    cut: list[Step] = [("stdout", at(0, "m0")), Wait("cut")]
    replay = ("stdout", at(0, "m0") + at(1, "m1"))
    server.add_sequence(
        "logcat",
        end(*cut),
        # opened by the refused attempt and by the one after it, in either order
        staying(replay, name="refused"),
        staying(replay, name="retried"),
    )
    s = start(server, mode)
    assert server.wait_reached("cut")
    (command,) = [
        r for r in server.requests if is_identity(r.removeprefix("shell,v2,raw:"))
    ]

    def recover(_failures: int) -> float:
        if server.requests.count(command) > 1:  # the refusal has happened
            server.fail.clear()
        return FAST

    monkeypatch.setattr(_resume, "backoff", recover)
    server.fail[command] = "device offline"
    server.release("cut")
    items, error = run(s, 2)
    assert server.requests.count(command) == 3
    if reason is None:
        assert error is None
        assert shape(items) == ["m0", "m1"]
    else:
        assert shape(items) == ["m0"]
        _assert_ended(error, "a", reason)


@pytest.mark.usefixtures("fast_backoff")
def test_an_identity_unread_at_the_start_is_warned_of_once_and_ends_at_a_loss(
    server: FakeAdbServer, mode: Mode, caplog: pytest.LogCaptureFixture
) -> None:
    """The warning comes at the start, while there is still time to act on it."""
    _answers(server, b"", identity_of())
    server.add_sequence(
        "logcat",
        lost(("stdout", at(0, "m0")), Wait("cut")),
        staying(("stdout", at(1, "m1"))),
    )

    def warnings() -> list[str]:
        return [
            r.getMessage()
            for r in caplog.records
            if r.name.startswith("logprobe")
            and r.levelno == logging.WARNING
            and "which device" in r.getMessage()
        ]

    with caplog.at_level(logging.WARNING, logger="logprobe"):
        s = start(server, mode, serial="dev-7")
        (warning,) = warnings()
        assert "dev-7" in warning
        server.release("cut")
        items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "dev-7", "identity_unknown")
    assert len(warnings()) == 1


@pytest.mark.usefixtures("fast_backoff")
def test_only_the_changed_device_of_two_ends_with_a_record(
    server: FakeAdbServer, mode: Mode
) -> None:
    devices = attach(server, "a", "b")
    _answers(server, identity_of(), identity_of(serialno="OTHER"), serial="a")
    _logcat(server, lost, serial="a")
    server.add_sequence("logcat", staying(name="b"), serial="b")
    s = mode.stream(devices, reconnect=60.0, on_device_error="continue").start()
    assert server.wait_reached("b")
    timer = watched(s)
    items: list[LogEntry | Gap | DeviceFailed] = []
    for item in s.items():
        items.append(item)
        if isinstance(item, DeviceFailed):
            assert server.inject(at(5, "from-b"), "b") == 1
        elif isinstance(item, LogEntry) and item.message in {"from-b", "m1"}:
            s.stop()
    s.join()
    timer.cancel()
    assert shape(items) == ["m0", "failed/a", "from-b"]
    failed = items[1]
    assert isinstance(failed, DeviceFailed)
    _assert_ended(failed.error, "a", "another_device")
    a, b = s.summary.devices
    assert (a.end, a.error) == ("failed", failed.error)
    assert b.error is None
