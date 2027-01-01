"""Whether a serial still means the same device after a reconnect.

A stream connects again by serial, and another device can have taken it: the
serial of an emulator is only its port. So the command of every logcat
connection of a stream first prints who the device is and then becomes logcat
(`with_identity`). The reader takes these lines off (`split`) before the feeder
sees any: they come from the very connection that the log comes from, so no
device can change places in between. The first connection that says who the
device is gives the answer that the later ones are compared with.

The values come from adbwire's `IDENTITY_COMMAND`, from the name of the virtual
device and from the hardware name. A value that is missing proves nothing, so a
value counts only when it was read both times. `compare` goes through these
rows; the first one that fits decides:

- the device's own serial number, or the name of the virtual device, differs:
  another device;
- the build differs, or only one of the two looks like an emulator: not known
  (an update, a missing value, or another device);
- the boot id is the same: the same device, not restarted;
- an emulator: the same one when its name was read both times;
- else the same one when its serial number was read both times.

Two emulators of one image have the same serial number, so for an emulator the
serial number proves nothing, and neither do the serial numbers that stand for
"none" (`_NO_SERIALNO`, and only zeros). Two virtual devices of one name and
image cannot be told apart, nor two physical devices whose maker gave them one
serial number.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Final, Literal, NamedTuple

from adbwire.select import IDENTITY_COMMAND, DeviceIdentity, parse_identity

from ._errors import LogprobeError

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = ["Seen", "compare", "not_the_same", "proves_itself", "split", "with_identity"]

_END: Final = b"logprobe: end of the identity"
# Follows each value, with the exit status of the command that printed it.
_VALUE_END: Final = "logprobe: end of a value, status"
# The name of a virtual device: new images have the first property, old ones the
# second. What getprop or cat complain about is no part of logcat's errors. The
# function adds the line behind every getprop, so that one that prints nothing, or
# too much, costs only its own value; the shell never prints a value itself,
# which could change it.
_SCRIPT: Final = (
    f'getprop() {{ command getprop "$1"; echo "{_VALUE_END} $?"; }};'
    f' {{ {IDENTITY_COMMAND}; echo "{_VALUE_END} 0"; getprop ro.boot.qemu.avd_name;'
    " getprop ro.kernel.qemu.avd_name; getprop ro.hardware; } 2>/dev/null;"
    f' echo "{_END.decode()}"; exec "$0" "$@"'
)
_SPLIT_VALUES: Final = re.compile(rf"{_VALUE_END} (\d+)\r?\n".encode())
_VALUES: Final = 7
#: More than this without the end line is no answer.
_LIMIT: Final = 16 * 1024
_EMULATOR_HARDWARE: Final = frozenset({"goldfish", "ranchu"})
_NO_SERIALNO: Final = frozenset({"unknown", "0123456789abcdef", "none", "null"})


class Seen(NamedTuple):
    """Who a device said it is."""

    identity: DeviceIdentity
    avd: str
    hardware: str

    @property
    def emulated(self) -> bool:
        """Images differ in which of these signs they have."""
        return (
            self.identity.emulator
            or bool(self.avd)
            or self.hardware in _EMULATOR_HARDWARE
            or self.identity.serialno.upper().startswith("EMULATOR")
        )

    @property
    def proof(self) -> str:
        """What stays the same over a restart and is this device's own, or ""."""
        if self.emulated:
            return self.avd
        serialno = self.identity.serialno
        if serialno.lower() in _NO_SERIALNO or not serialno.strip("0"):
            return ""
        return serialno


def with_identity(argv: Sequence[str]) -> list[str]:
    """``argv`` as a command that first prints who the device is."""
    return ["sh", "-c", _SCRIPT, *argv]


def split(data: bytes) -> tuple[Seen | None, bytes] | None:
    """Who the device is and the output of logcat behind it.

    None while the end line is still to come. The answer is None when it cannot
    be used.
    """
    head, end, rest = data.partition(_END)
    if not end:
        return (None, data) if len(data) > _LIMIT else None
    _, newline, rest = rest.partition(b"\n")
    return (_parse(head), rest) if newline else None


def _parse(head: bytes) -> Seen | None:
    # value, status, value, status, ..., and what follows the last one: nothing
    parts = _SPLIT_VALUES.split(head)
    if len(parts) != 2 * _VALUES + 1 or parts[-1]:
        return None
    values = [
        _one_line(value) if status == b"0" else b""
        for value, status in zip(parts[:-1:2], parts[1::2], strict=True)
    ]
    identity = parse_identity(b"".join(value + b"\n" for value in values[:4]))
    if identity is None:
        return None
    new, old, hardware = (
        value.decode(errors="replace").strip() for value in values[4:]
    )
    return Seen(identity, new or old, hardware)


def _one_line(value: bytes) -> bytes:
    """A value without its line end; empty when it has more than one line."""
    value = value.removesuffix(b"\n")
    return b"" if b"\n" in value else value


def compare(
    before: Seen | None, now: Seen | None
) -> Literal["same", "other", "unknown"]:
    """Whether ``now`` is the device that ``before`` was (see the module docs)."""
    if before is None or now is None:
        return "unknown"
    old, new = before.identity, now.identity

    def differs(a: str, b: str) -> bool:
        return bool(a and b) and a != b

    if differs(old.serialno, new.serialno) or differs(before.avd, now.avd):
        return "other"
    if differs(old.fingerprint, new.fingerprint) or before.emulated != now.emulated:
        return "unknown"
    if old.boot_id and old.boot_id == new.boot_id:
        return "same"
    return "same" if before.proof and now.proof else "unknown"


def proves_itself(seen: Seen | None) -> bool:
    """Whether the device could be recognized after a restart."""
    return seen is not None and bool(seen.proof)


def not_the_same(
    serial: str, before: Seen | None, now: Seen | None, *, gone: bool
) -> LogprobeError | None:
    """The error that ends the stream of ``serial``; None when it may go on.

    ``gone``: the device may have been away since the last connection. When only
    that connection ended (logd or the reader closed it) and the next one came at
    the first attempt, a device that does not say who it is goes on.
    """
    found = compare(before, now)
    if found == "same" or (found == "unknown" and not gone):
        return None
    if found == "other":
        reason = "another_device"
        message = f"after a reconnect, {serial} is another device than before"
    else:
        reason = "identity_unknown"
        message = (
            f"after a reconnect, it cannot be told whether {serial} is still the "
            "same device"
        )
    return LogprobeError("device_lost", message, {"serial": serial, "reason": reason})
