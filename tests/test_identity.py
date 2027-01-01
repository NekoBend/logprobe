"""Whether a serial still means the same device after a reconnect.

The first half tests how what a device says of itself is read and compared; the
second runs the blocking and the asyncio stream against the fake adb server. A
test that changes who the device is gives the fake one answer per connection
(`FakeAdbServer.identities`), so nothing depends on how fast a reconnect comes.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

import pytest
from adbwire.select import DeviceIdentity

from logprobe import DeviceFailed, LogEntry, LogprobeError, _resume
from logprobe._identity import Seen, compare, proves_itself, split, with_identity
from logprobe._stream import reading
from tests.fake_adb_server import (
    IDENTITY_END,
    ShellScript,
    Wait,
    identity_of,
)
from tests.stream_support import LATE, attach
from tests.test_stream_resume import (
    BASE,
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
    from tests.stream_modes import Mode, StreamLike

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

_BOOT_1 = "00000001-0000-4000-8000-000000000000"
_BOOT_2 = "00000002-0000-4000-8000-000000000000"


def _answer(
    *,
    emulator: bool = False,
    serialno: str = "R58M1",
    boot: int = 1,
    avd: tuple[str, str] = ("", ""),
    hardware: str = "qcom",
) -> bytes:
    """What a connection prints before logcat's output, the end line included."""
    said = identity_of(
        emulator=emulator, serialno=serialno, boot=boot, avd=avd, hardware=hardware
    )
    return said + IDENTITY_END


# --- reading what a device says -------------------------------------------------------


def _read(said: bytes) -> Seen:
    found = split(said + IDENTITY_END)
    assert found is not None
    seen, rest = found
    assert seen is not None
    assert rest == b""
    return seen


def test_nothing_is_told_until_the_end_line_is_complete() -> None:
    """The reader may get any part of it first."""
    said = _answer()
    more = b"after\n"
    for cut in range(len(said)):
        assert split(said[:cut]) is None, cut
    found = split(said + more)
    assert found is not None
    seen, rest = found
    assert seen == _read(identity_of())
    assert rest == more


def test_the_output_behind_the_end_line_is_returned_byte_for_byte() -> None:
    behind = b"\r\n\x00\xff half a li" + IDENTITY_END + b"ne\n\n"
    found = split(_answer() + behind)
    assert found is not None
    assert found[1] == behind


def test_crlf_line_ends_are_not_part_of_the_values() -> None:
    said = identity_of(emulator=True, avd=("", "Pixel"))
    crlf = (said + IDENTITY_END).replace(b"\n", b"\r\n")
    found = split(crlf + b"x\r\n")
    assert found == (_read(said), b"x\r\n")


@pytest.mark.parametrize(
    "said",
    [
        b"",
        b"".join(identity_of().splitlines(keepends=True)[:6]),
        identity_of() + b"more\n",
    ],
    ids=["nothing", "six-values", "eight-values"],
)
def test_another_number_of_values_is_no_answer(said: bytes) -> None:
    """A half answer must not pass for a device that lacks some values."""
    assert split(said + IDENTITY_END + b"rest") == (None, b"rest")


def test_too_much_without_an_end_line_is_given_up() -> None:
    limit = 16 * 1024
    assert split(b"x" * limit) is None
    data = b"x" * (limit + 1)
    assert split(data) == (None, data)


def test_the_values_are_read() -> None:
    said = identity_of(
        emulator=True, serialno="E1", boot=2, avd=("Pixel", ""), hardware="ranchu"
    )
    seen = _read(said)
    assert seen.identity == (True, "E1", "brand/device:16/1", _BOOT_2)
    assert (seen.avd, seen.hardware) == ("Pixel", "ranchu")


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


def test_the_command_keeps_the_logcat_command_as_its_arguments() -> None:
    argv = with_identity(["logcat", "-T", "1.5"])
    assert argv[:2] == ["sh", "-c"]
    assert argv[3:] == ["logcat", "-T", "1.5"]


# --- what an answer proves ------------------------------------------------------------


@pytest.mark.parametrize(
    ("said", "emulated"),
    [
        (identity_of(), False),
        (identity_of(emulator=True), True),
        (identity_of(avd=("Pixel", "")), True),
        (identity_of(hardware="goldfish"), True),
        (identity_of(hardware="ranchu"), True),
        (identity_of(serialno="EMULATOR30X1"), True),
        (identity_of(serialno="emulator-5554"), True),
    ],
    ids=["none", "property", "name", "goldfish", "ranchu", "serialno", "port-serial"],
)
def test_any_one_sign_makes_an_emulator(*, said: bytes, emulated: bool) -> None:
    assert _read(said).emulated is emulated


_PLACEHOLDERS = ["unknown", "UNKNOWN", "0123456789ABCDEF", "0", "none", "null", ""]


@pytest.mark.parametrize("serialno", _PLACEHOLDERS)
def test_a_placeholder_serial_number_proves_nothing(serialno: str) -> None:
    seen = _read(identity_of(serialno=serialno))
    assert seen.proof == ""
    assert not proves_itself(seen)


def test_what_proves_a_device_is_its_serial_number_or_its_name() -> None:
    assert _read(identity_of()).proof == "R58M1"
    assert _read(identity_of(emulator=True, avd=("one", ""))).proof == "one"
    assert _read(identity_of(emulator=True)).proof == ""
    assert proves_itself(_read(identity_of()))
    assert not proves_itself(None)


# --- comparing two answers ------------------------------------------------------------

_REAL = identity_of()
_EMULATOR = identity_of(emulator=True, serialno="EMU", avd=("one", ""))
_NAMED = identity_of(avd=("one", ""))
_PLACEHOLDER = identity_of(serialno="unknown")


def _changed(
    said: bytes,
    *,
    boot_id: str | None = None,
    serialno: str | None = None,
    fingerprint: str | None = None,
    avd: str | None = None,
    hardware: str | None = None,
) -> Seen:
    """``said`` read with some of its values replaced."""
    seen = _read(said)
    old = seen.identity
    identity = DeviceIdentity(
        old.emulator,
        old.serialno if serialno is None else serialno,
        old.fingerprint if fingerprint is None else fingerprint,
        old.boot_id if boot_id is None else boot_id,
    )
    return Seen(
        identity,
        seen.avd if avd is None else avd,
        seen.hardware if hardware is None else hardware,
    )


def _without(said: bytes, *values: str) -> Seen:
    """``said`` read with some of its values empty."""
    return _changed(said, **dict.fromkeys(values, ""))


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
        # a placeholder proves nothing, but it can differ
        (_read(_PLACEHOLDER), _changed(_PLACEHOLDER, serialno="0"), "other"),
        (_read(_PLACEHOLDER), _read(_PLACEHOLDER), "same"),
        (_read(_PLACEHOLDER), _changed(_PLACEHOLDER, boot_id=_BOOT_2), "unknown"),
        # the build differs, or only one side is an emulator
        (_read(_REAL), _changed(_REAL, fingerprint="f"), "unknown"),
        (_read(_REAL), _read(identity_of(emulator=True)), "unknown"),
        (_read(identity_of(emulator=True)), _read(_REAL), "unknown"),
        (_read(_REAL), _changed(_REAL, hardware="ranchu"), "unknown"),
        # the boot id is the same
        (_read(_REAL), _read(_REAL), "same"),
        (_read(_EMULATOR), _read(_EMULATOR), "same"),
        # restarted: an emulator is known by its name, a device by its serial number
        (_read(_EMULATOR), _changed(_EMULATOR, boot_id=_BOOT_2), "same"),
        (_read(_REAL), _changed(_REAL, boot_id=_BOOT_2), "same"),
        # two emulators of one image: the same serial number and build
        (
            _without(_EMULATOR, "avd"),
            _changed(_EMULATOR, boot_id=_BOOT_2, avd=""),
            "unknown",
        ),
        # only a name says emulator: the name decides
        (_read(_NAMED), _changed(_NAMED, boot_id=_BOOT_2), "same"),
        (_read(_NAMED), _changed(_NAMED, boot_id=_BOOT_2, avd="two"), "other"),
        # without the name only one side looks like an emulator
        (_read(_NAMED), _read(_REAL), "unknown"),
        (_read(_REAL), _read(_NAMED), "unknown"),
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
    ("said", "value", "same_boot", "restarted"),
    [
        (_REAL, "serialno", "same", "unknown"),
        (_REAL, "fingerprint", "same", "same"),
        (_REAL, "boot_id", "same", "same"),
        (_REAL, "avd", "same", "same"),
        (_REAL, "hardware", "same", "same"),
        (_EMULATOR, "serialno", "same", "same"),
        (_EMULATOR, "fingerprint", "same", "same"),
        (_EMULATOR, "boot_id", "same", "same"),
        (_EMULATOR, "avd", "same", "unknown"),
        (_EMULATOR, "hardware", "same", "same"),
    ],
    ids=[
        f"{kind}-{value}"
        for kind in ("device", "emulator")
        for value in ("serialno", "fingerprint", "boot_id", "avd", "hardware")
    ],
)
@pytest.mark.parametrize("side", ["before", "now", "both"])
def test_a_missing_value_proves_nothing(
    said: bytes, value: str, same_boot: str, restarted: str, side: str
) -> None:
    """A value counts only when it was read both times.

    ``restarted`` is for a second boot id; a missing boot id is no restart that
    could be seen, so the proof of the last row applies.
    """
    for boot, expected in ((_BOOT_1, same_boot), (_BOOT_2, restarted)):
        before = _read(said)
        now = _changed(said, boot_id=boot)
        if side != "now":
            before = _without(said, value)
        if side != "before":
            missing = _without(said, value)
            kept = "" if value == "boot_id" else boot
            now = Seen(
                missing.identity._replace(boot_id=kept), missing.avd, missing.hardware
            )
        assert compare(before, now) == expected, boot


# --- the stream -----------------------------------------------------------------------

_HALF = _answer()[:20]  # a connection that has said only part of who it is
_NOTHING_TOLD = IDENTITY_END  # no values at all


def _says(server: FakeAdbServer, *answers: bytes, serial: str | None = None) -> None:
    """What the connections say of themselves, in their order."""
    server.identities[serial] = list(answers)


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


def _connections(server: FakeAdbServer) -> int:
    return sum("logcat" in record.command for record in list(server.records))


def _assert_ended(error: LogprobeError | None, serial: str, reason: str) -> None:
    assert error is not None
    assert error.code == "device_lost"
    assert error.details == {"serial": serial, "reason": reason}


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name.startswith("logprobe")
        and r.levelno == logging.WARNING
        and "does not say enough to be recognized" in r.getMessage()
    ]


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize(
    ("first", "second"),
    [
        (_answer(), _answer()),
        (_answer(), _answer(boot=2)),
        (
            _answer(emulator=True, serialno="EMU", avd=("one", "")),
            _answer(emulator=True, serialno="EMU", boot=2, avd=("one", "")),
        ),
    ],
    ids=["same-boot", "restarted", "emulator-restarted"],
)
def test_the_same_device_goes_on_after_a_lost_connection(
    server: FakeAdbServer,
    mode: Mode,
    first: bytes,
    second: bytes,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _says(server, first, second)
    _logcat(server, lost)
    s = start(server, mode)
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["m0", "m1"]
    assert s.summary.devices[0].reconnects == 1
    assert _connections(server) == 2
    assert _warnings(caplog) == []  # each of these proves itself


def _in_packets(server: FakeAdbServer) -> list[Step]:
    """The identity in three packets, the log lines behind it."""
    said = _answer()
    _says(server, said[:5], said[:5])
    return [("stdout", said[5:40]), ("stdout", said[40:])]


def _in_one_packet(server: FakeAdbServer) -> list[Step]:
    """The identity and the first log lines in one packet."""
    server.identity = b""
    return []


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("how", ["packets", "one-packet", "small-reads"])
def test_however_the_identity_arrives_the_lines_are_the_same(
    server: FakeAdbServer, mode: Mode, monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    head: list[Step] = []
    together = b""
    if how == "packets":
        head = _in_packets(server)
    elif how == "one-packet":
        _in_one_packet(server)
        together = _answer()
    else:
        mode.patch_read_size(monkeypatch, 7)
    server.add_sequence(
        "logcat",
        lost(*head, ("stdout", together + at(0, "m0") + at(0.5, "m1"))),
        staying(
            *head, ("stdout", together + at(0, "m0") + at(0.5, "m1") + at(1, "m2"))
        ),
    )
    s = start(server, mode)
    items, error = run(s, 3)
    assert error is None
    assert shape(items) == ["m0", "m1", "m2"]
    summary = s.summary.devices[0]
    assert (summary.lines, summary.unparsed, summary.reconnects) == (3, 0, 1)


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("together", [False, True], ids=["apart", "one-packet"])
@pytest.mark.parametrize("end", [lost, released], ids=["lost", "released"])
def test_another_device_ends_the_stream_before_any_of_its_lines(
    server: FakeAdbServer,
    mode: Mode,
    end: Callable[..., ShellScript],
    *,
    together: bool,
) -> None:
    """Also after a cut-off, where a device that says nothing would go on."""
    other = _answer(serialno="OTHER", boot=2)
    line = at(1, "theirs")
    if together:
        _says(server, _answer(), other + line)
        replay = staying()
    else:
        _says(server, _answer(), other)
        replay = staying(("stdout", line))
    server.add_sequence("logcat", end(("stdout", at(0, "m0"))), replay)
    s = start(server, mode)
    items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "a", "another_device")
    summary = s.summary.devices[0]
    assert summary.error is error
    assert (summary.lines, summary.entries) == (1, 1)
    feeder = s._core.units[0].feeder
    assert (feeder.history_lines, feeder.cursor) == (1, BASE)  # nothing remembered


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize(
    "useless",
    [_NOTHING_TOLD, b"one value\n" + IDENTITY_END],
    ids=["no-values", "one-value"],
)
def test_an_unreadable_identity_after_a_lost_connection_ends_the_stream(
    server: FakeAdbServer, mode: Mode, useless: bytes
) -> None:
    """The connection said all it will, so the device is not asked again."""
    _says(server, _answer(), useless)
    _logcat(server, lost)
    s = start(server, mode)
    items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "a", "identity_unknown")
    assert _connections(server) == 2


@pytest.mark.usefixtures("fast_backoff")
def test_an_unreadable_identity_after_a_cut_off_goes_on(
    server: FakeAdbServer, mode: Mode
) -> None:
    """The device answered at once, so it was hardly away."""
    _says(server, _answer(), _NOTHING_TOLD)
    _logcat(server, released)
    s = start(server, mode)
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["m0", "m1"]
    assert s.summary.devices[0].reconnects == 1


@pytest.mark.usefixtures("fast_backoff")
def test_a_device_seen_again_is_no_longer_taken_to_have_been_away(
    server: FakeAdbServer, mode: Mode
) -> None:
    """Lost, then seen as the same, then cut off: an unknown one goes on."""
    _says(server, _answer(), _answer(), _NOTHING_TOLD)
    replay = at(0, "m0") + at(1, "m1")
    server.add_sequence(
        "logcat",
        lost(("stdout", at(0, "m0"))),
        released(("stdout", replay)),
        staying(("stdout", replay + at(2, "m2"))),
    )
    s = start(server, mode)
    items, error = run(s, 3)
    assert error is None
    assert shape(items) == ["m0", "m1", "m2"]


@pytest.mark.usefixtures("fast_backoff")
def test_a_connection_that_said_nothing_does_not_end_having_been_away(
    server: FakeAdbServer, mode: Mode
) -> None:
    """Lost, then cut off before the identity was complete: still not seen."""
    _says(server, _answer(), _HALF, _NOTHING_TOLD)
    server.add_sequence(
        "logcat",
        lost(("stdout", at(0, "m0"))),
        released(),
        staying(("stdout", at(1, "m1"))),
    )
    s = start(server, mode)
    items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "a", "identity_unknown")
    assert _connections(server) == 3


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("exit_status", [None, 1], ids=["dropped", "status-1"])
@pytest.mark.parametrize("end", [lost, released], ids=["lost", "released"])
@pytest.mark.parametrize(
    ("third", "reason"),
    [
        (_answer(), None),
        (_NOTHING_TOLD, "identity_unknown"),
        (_answer(serialno="OTHER"), "another_device"),
    ],
    ids=["same", "unknown", "other"],
)
def test_a_connection_that_ends_within_the_identity_is_tried_again(
    server: FakeAdbServer,
    mode: Mode,
    end: Callable[..., ShellScript],
    exit_status: int | None,
    third: bytes,
    reason: str | None,
) -> None:
    """One that drops, or whose command fails, may mean that the device went
    away, so an unknown one no longer goes on, also when a cut-off came first."""
    _says(server, _answer(), _HALF, third)
    server.add_sequence(
        "logcat",
        end(("stdout", at(0, "m0"))),
        ShellScript(exit_status=exit_status),
        staying(("stdout", at(0, "m0") + at(1, "m1"))),
    )
    s = start(server, mode)
    items, error = run(s, 2)
    assert _connections(server) == 3
    if reason is None:
        assert error is None
        assert shape(items) == ["m0", "m1"]
    else:
        assert shape(items) == ["m0"]
        _assert_ended(error, "a", reason)


@pytest.mark.parametrize(
    ("third", "reason"),
    [(_answer(), None), (_NOTHING_TOLD, "identity_unknown")],
    ids=["same", "unknown"],
)
def test_after_a_refused_attempt_a_device_counts_as_away(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    third: bytes,
    reason: str | None,
) -> None:
    _says(server, _answer(), third)
    server.add_sequence(
        "logcat",
        released(("stdout", at(0, "m0")), Wait("cut")),
        staying(("stdout", at(0, "m0") + at(1, "m1"))),
    )

    def recover(_failures: int) -> float:
        if server.requests.count("host:transport:a") >= 3:  # it was refused
            server.fail.clear()
        return FAST

    monkeypatch.setattr(_resume, "backoff", recover)
    s = start(server, mode)
    assert server.wait_reached("cut")
    server.fail["host:transport:a"] = "device offline"
    server.release("cut")
    items, error = run(s, 2)
    assert server.requests.count("host:transport:a") == 4  # getprop and 3 logcat
    if reason is None:
        assert error is None
        assert shape(items) == ["m0", "m1"]
    else:
        assert shape(items) == ["m0"]
        _assert_ended(error, "a", reason)


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize(
    "first",
    [_NOTHING_TOLD, _answer(serialno="unknown")],
    ids=["nothing-told", "placeholder"],
)
def test_a_device_that_cannot_prove_itself_is_warned_of_once(
    server: FakeAdbServer,
    mode: Mode,
    first: bytes,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The warning comes at the first connection, and not again at later ones."""
    _says(server, first, first, first)
    server.add_sequence(
        "logcat",
        released(("stdout", at(0, "m0")), Wait("cut")),
        released(("stdout", at(0, "m0") + at(1, "m1"))),
        staying(("stdout", at(0, "m0") + at(1, "m1") + at(2, "m2"))),
    )
    with caplog.at_level(logging.WARNING, logger="logprobe"):
        s = start(server, mode, serial="dev-7")
        assert server.wait_reached("cut")
        timer = watched(s)
        items = s.items()
        got = [next(items)]
        (warning,) = _warnings(caplog)
        assert "dev-7" in warning
        server.release("cut")
        got += [next(items), next(items)]
        s.stop()
        s.join()
        timer.cancel()
    assert shape(got) == ["m0", "m1", "m2"]
    assert len(_warnings(caplog)) == 1


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize(
    ("first", "later", "goes_on"),
    [
        (_NOTHING_TOLD, _answer(), False),
        (_answer(serialno="unknown"), _answer(serialno="unknown"), True),
        (_answer(serialno="unknown"), _answer(serialno="unknown", boot=2), False),
    ],
    ids=["nothing-told", "placeholder-same-boot", "placeholder-restarted"],
)
def test_a_device_that_cannot_prove_itself_ends_once_it_is_not_known(
    server: FakeAdbServer, mode: Mode, first: bytes, later: bytes, *, goes_on: bool
) -> None:
    _says(server, first, later)
    _logcat(server, lost)
    s = start(server, mode)
    items, error = run(s, 2)
    if goes_on:
        assert error is None
        assert shape(items) == ["m0", "m1"]
    else:
        assert shape(items) == ["m0"]
        _assert_ended(error, "a", "identity_unknown")


@pytest.mark.usefixtures("fast_backoff")
def test_the_first_connection_that_says_who_it_is_sets_what_is_compared(
    server: FakeAdbServer, mode: Mode
) -> None:
    _says(server, _HALF, _answer(), _answer(serialno="OTHER"))
    server.add_sequence(
        "logcat",
        ShellScript(exit_status=None),
        lost(("stdout", at(0, "m0"))),
        staying(("stdout", at(1, "m1"))),
    )
    s = start(server, mode)
    items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "a", "another_device")


@pytest.mark.parametrize("exit_status", [1, 2])
def test_a_first_logcat_that_fails_before_any_output_is_not_retried(
    server: FakeAdbServer, mode: Mode, exit_status: int
) -> None:
    """The identity is no output of logcat."""
    server.add_sequence(
        "logcat",
        ShellScript(steps=[("stderr", b"usage\n")], exit_status=exit_status),
    )
    s = start(server, mode, reconnect=60.0)
    items, error = run(s, 1)
    assert items == []
    assert error is not None
    assert error.code == "logcat_failed"
    assert _connections(server) == 1


@pytest.mark.usefixtures("fast_backoff", "fast_tick")
def test_a_connection_that_went_silent_within_the_identity_shows_nothing(
    server: FakeAdbServer, mode: Mode
) -> None:
    """The reader closed it for its silence, but the device had not answered: one
    that then does not say who it is may be another."""
    _says(server, _answer(), _HALF, _NOTHING_TOLD)
    server.add_sequence(
        "logcat",
        released(("stdout", at(0, "m0"))),
        staying(name="silent"),
        staying(("stdout", at(1, "m1"))),
    )
    (device,) = attach(server, "a")
    s = mode.device_stream(device, reconnect=60.0, idle_timeout=0.1).start()
    items, error = run(s, 2)
    assert shape(items) == ["m0"]
    _assert_ended(error, "a", "identity_unknown")


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("first", [True, False], ids=["first", "reconnect"])
def test_silence_within_the_identity_reconnects_after_idle_timeout(
    server: FakeAdbServer, mode: Mode, *, first: bool
) -> None:
    (device,) = attach(server, "a")
    replay = staying(("stdout", at(0, "m0") + at(1, "m1")))
    quiet = staying(name="half")
    if first:
        _says(server, _HALF, _answer())
        server.add_sequence("logcat", quiet, replay)
    else:
        _says(server, _answer(), _HALF, _answer())
        server.add_sequence("logcat", lost(("stdout", at(0, "m0"))), quiet, replay)
    s = mode.device_stream(device, idle_timeout=0.3).start()
    items, error = run(s, 2)
    assert error is None
    assert shape(items) == ["m0", "m1"]
    assert _connections(server) == (2 if first else 3)


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("request_name", ["stop", "kill"])
@pytest.mark.parametrize("first", [True, False], ids=["first", "reconnect"])
def test_a_stop_while_the_identity_is_incomplete_ends_at_once(
    server: FakeAdbServer, mode: Mode, request_name: str, *, first: bool
) -> None:
    quiet = staying(name="half")
    if first:
        _says(server, _HALF)
        server.add_sequence("logcat", quiet)
    else:
        _says(server, _answer(), _HALF)
        server.add_sequence("logcat", lost(("stdout", at(0, "m0"))), quiet)
    s = start(server, mode)
    timer = watched(s)
    assert server.wait_reached("half")
    began = time.monotonic()
    getattr(s, request_name)()
    items = list(s.items())
    s.join()
    assert time.monotonic() - began < LATE
    timer.cancel()
    assert shape(items) == ([] if first or request_name == "kill" else ["m0"])
    assert s.summary.devices[0].error is None


@pytest.mark.usefixtures("fast_backoff")
@pytest.mark.parametrize("request_name", ["stop", "kill"])
def test_a_stop_wins_over_another_device(
    server: FakeAdbServer,
    mode: Mode,
    monkeypatch: pytest.MonkeyPatch,
    request_name: str,
) -> None:
    """The stop comes while the reader judges the new connection."""
    _says(server, _answer(), _answer(serialno="OTHER") + at(1, "theirs"))
    server.add_sequence("logcat", lost(("stdout", at(0, "m0"))), staying())
    judge = reading.not_the_same
    judged: list[str] = []
    streams: list[StreamLike] = []

    def stopping(
        serial: str, before: Seen | None, now: Seen | None, *, gone: bool
    ) -> LogprobeError | None:
        judged.append(serial)
        getattr(streams[0], request_name)()
        return judge(serial, before, now, gone=gone)

    monkeypatch.setattr(reading, "not_the_same", stopping)
    s = mode.device_stream(attach(server, "a")[0], reconnect=60.0)
    streams.append(s)
    s.start()
    timer = watched(s)
    items = list(s.items())
    s.join()
    timer.cancel()
    assert judged == ["a"]
    assert "theirs" not in shape(items)
    summary = s.summary.devices[0]
    assert (summary.error, summary.lines) == (None, 1)


@pytest.mark.usefixtures("fast_backoff")
def test_a_flush_ends_with_its_marker_on_a_stream_that_has_reconnected(
    server: FakeAdbServer, mode: Mode
) -> None:
    server.echo_logged = lambda tag, message: at(2, message, tag=tag)
    _says(server, _answer(), _answer())
    _logcat(server, lost)
    s = start(server, mode)
    timer = watched(s)
    items = s.items()
    got = [next(items), next(items)]
    assert server.wait_reached("end")  # the new connection can take the marker
    s.stop(flush=30.0)
    got += items
    s.join()
    timer.cancel()
    assert shape(got) == ["m0", "m1"]
    summary = s.summary.devices[0]
    assert (summary.flush, summary.error, summary.reconnects) == ("done", None, 1)


@pytest.mark.usefixtures("fast_backoff")
def test_only_the_changed_device_of_two_ends_with_a_record(
    server: FakeAdbServer, mode: Mode
) -> None:
    devices = attach(server, "a", "b")
    _says(server, _answer(), _answer(serialno="OTHER"), serial="a")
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
