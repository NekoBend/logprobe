"""Whether a serial still means the same device after a reconnect.

A stream connects again by serial, and another device can have taken it: the
serial of an emulator is only its port. So the stream reads who the device is
when it starts, and again after each reconnect, before it takes a line.

The values come from adbwire's `IDENTITY_COMMAND` and, for emulators, from the
name of the virtual device. A value that is missing proves nothing, so a value
counts only when it was read both times. `compare` goes through these rows; the
first one that fits decides:

- the device's own serial number, or the name of the virtual device, differs:
  another device;
- the build differs, or only one of the two says that it is an emulator: not
  known (an update, a missing value, or another device);
- the boot id is the same: the same device, not restarted;
- an emulator: the same one when its name was read both times;
- else the same one when its serial number was read both times.

Two emulators of one image have the same serial number, so for an emulator the
serial number proves nothing. A virtual device that runs twice at once (two
read-only copies) cannot be told from itself.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Final, Literal, NamedTuple

from adbwire.select import IDENTITY_COMMAND, DeviceIdentity, parse_identity

from ._errors import LogprobeError

if TYPE_CHECKING:
    from ._adb import ShellResult

__all__ = [
    "READ_IDENTITY",
    "Seen",
    "answered",
    "compare",
    "not_the_same",
    "read_seen",
]

# The name of the virtual device: new images have the first, old ones the second.
READ_IDENTITY: Final = (
    "sh",
    "-c",
    f"{IDENTITY_COMMAND}; getprop ro.boot.qemu.avd_name;"
    " getprop ro.kernel.qemu.avd_name",
)
_LINES: Final = 6


class Seen(NamedTuple):
    """Who a device said it is."""

    identity: DeviceIdentity
    avd: str

    @property
    def emulated(self) -> bool:
        """New images leave the property for it empty but have a name."""
        return self.identity.emulator or bool(self.avd)


def read_seen(result: ShellResult | None) -> Seen | None:
    """What the command `READ_IDENTITY` printed; None when that cannot be used."""
    if result is None or result.exit_status != 0:
        return None
    lines = result.stdout.removesuffix(b"\n").split(b"\n")
    if len(lines) != _LINES:
        return None
    identity = parse_identity(b"\n".join(lines[:4]) + b"\n")
    if identity is None:
        return None
    names = [line.decode(errors="replace").strip() for line in lines[4:]]
    return Seen(identity, names[0] or names[1])


def answered(serial: str, result: ShellResult) -> Seen | None:
    """`read_seen` for a reconnect, where a broken connection is a failed attempt.

    Raises:
        LogprobeError: ``device_lost``: the connection ended before the command did.
    """
    if result.exit_status is None:
        raise LogprobeError(
            "device_lost",
            f"the connection to {serial} ended while reading which device it is",
            {"serial": serial},
        )
    return read_seen(result)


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
    proof = (before.avd, now.avd) if now.emulated else (old.serialno, new.serialno)
    return "same" if all(proof) else "unknown"


def not_the_same(
    serial: str, before: Seen | None, now: Seen | None, *, gone: bool
) -> LogprobeError | None:
    """The error that ends the stream of ``serial``; None when it may go on.

    ``gone``: the device may have been away since the last connection. When only
    that connection ended (logd or the reader closed it) and the device answered
    at once, a device that does not say who it is goes on.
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
