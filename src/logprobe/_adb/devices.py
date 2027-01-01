"""The device list and the features of one device."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING

from adbwire import adb as _wire

from logprobe._errors import LogprobeError

from .limits import _MAX_PAYLOAD, DEFAULT_TIMEOUT
from .protocol import check_token, exchange, features_request, host_query

if TYPE_CHECKING:
    import socket
    from collections.abc import Callable

    from .address import ServerAddress


@dataclass(frozen=True, slots=True)
class DeviceInfo:
    """A device as reported by the adb server.

    ``state`` is adb's own word (``device``, ``offline``, ``unauthorized``,
    ...). The other fields are None when adb did not report them.
    """

    serial: str
    state: str
    model: str | None = None
    product: str | None = None
    device: str | None = None
    transport_id: str | None = None


_NO_SERIAL = b"(no serial number)"


def _usable(serial: str) -> bool:
    """True when a request can carry ``serial`` (adbwire checks only its bytes).

    Not with a NUL character or a carriage return, which the request check
    refuses, nor when the longest request with it exceeds the request limit.
    """
    if "\0" in serial or "\r" in serial:
        return False
    return len(features_request(serial).encode()) <= _MAX_PAYLOAD


def decode_devices(reply: bytes) -> list[_wire.DeviceInfo]:
    """Parse the reply to `DEVICES_REQUEST` with adbwire.

    ``serial_exact`` is False for every device that a request by its serial
    cannot reach: also for one whose serial is too long for a request or holds a
    character that no request may hold.
    """
    result: list[_wire.DeviceInfo] = []
    for line in reply.split(b"\n"):
        # adbwire 0.1.0a2 drops spaces before a serial and takes any white space
        # for the end of a word. A line could then name another device, or make one
        # ready that is not. The next version does neither: these checks can go.
        named = not line.startswith(_NO_SERIAL)
        serial = line.partition(b" ")[0] if named else _NO_SERIAL
        after = line[len(serial) :]
        if not serial or not after.startswith(b" "):
            continue
        for info in _wire.parse_devices(line):
            rest = after.removesuffix(b"\r").decode(errors="replace")
            if rest.split() != [word for word in rest.split(" ") if word]:
                info = replace(info, state=rest.strip(" "))
            if info.serial_exact and not _usable(info.serial):
                info = replace(info, serial_exact=False)
            result.append(info)
    return result


def public_info(info: _wire.DeviceInfo) -> DeviceInfo:
    """``info`` as logprobe shows it."""
    transport = info.transport_id
    return DeviceInfo(
        info.serial,
        info.state,
        info.model,
        info.product,
        info.device,
        None if transport is None else str(transport),
    )


DEVICES_REQUEST = "host:devices-l"


def list_devices(
    sock: socket.socket, timeout: float = DEFAULT_TIMEOUT
) -> list[_wire.DeviceInfo]:
    """Return every device the server knows, in any state (``host:devices-l``).

    ``sock`` is an open connection to the server; it is closed.
    """
    return decode_devices(exchange(sock, DEVICES_REQUEST, timeout=timeout))


def parse_features(reply: bytes) -> frozenset[str]:
    """Return the feature names in the reply to a features request."""
    return frozenset(
        name for name in reply.decode(errors="replace").strip().split(",") if name
    )


def device_features(
    address: ServerAddress,
    serial: str,
    timeout: float = DEFAULT_TIMEOUT,
    cancelled: Callable[[], bool] | None = None,
) -> frozenset[str]:
    """Return the device's feature names (``host-serial:<serial>:features``)."""
    check_token(serial, "serial")
    reply = host_query(
        address,
        features_request(serial),
        serial=serial,
        timeout=timeout,
        cancelled=cancelled,
    )
    return parse_features(reply)


SHELL_V2 = "shell_v2"


def check_shell_v2(features: frozenset[str], serial: str) -> None:
    """Raise ``adb_error`` unless ``features`` lists ``shell_v2``."""
    if SHELL_V2 not in features:
        raise LogprobeError(
            "adb_error",
            f"the device {serial} does not support the adb feature {SHELL_V2}, "
            "which logprobe needs to read logcat output",
            {"serial": serial, "missing_feature": SHELL_V2},
        )


def require_shell_v2(
    address: ServerAddress,
    serial: str,
    timeout: float = DEFAULT_TIMEOUT,
    cancelled: Callable[[], bool] | None = None,
) -> None:
    """Check that the device supports the shell protocol v2.

    Raises:
        LogprobeError: ``adb_error`` if the device does not list the
            ``shell_v2`` feature; ``details["missing_feature"]`` names it.
    """
    check_shell_v2(device_features(address, serial, timeout, cancelled), serial)
