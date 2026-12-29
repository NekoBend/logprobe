"""The device list and the features of one device."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, overload

from adbwire.adb import parse_devices_l

from logprobe._errors import LogprobeError

from .limits import _MAX_PAYLOAD, DEFAULT_TIMEOUT
from .protocol import check_token, features_request, host_query

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    import adbwire.adb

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


def _usable_serial(serial: str) -> bool:
    """True when ``serial`` from a device list can be used in a request.

    Not: a NUL character, which the request check refuses; bytes that were not
    UTF-8 (kept as surrogate escapes by `decode_devices`), which no request could
    send back unchanged; or a length that makes the longest request with it
    exceed the request limit. (Line breaks cannot occur: the reply is split
    into lines first.)
    """
    if "\0" in serial:
        return False
    try:
        size = len(features_request(serial).encode())
    except UnicodeEncodeError:
        return False
    return size <= _MAX_PAYLOAD


@overload
def _readable(text: str) -> str: ...
@overload
def _readable(text: None) -> None: ...
def _readable(text: str | None) -> str | None:
    """``text`` with surrogate escapes (bytes that were not UTF-8) as U+FFFD."""
    if text is None:
        return None
    return text.encode(errors="surrogateescape").decode(errors="replace")


def usable_devices(found: Iterable[adbwire.adb.DeviceInfo]) -> list[DeviceInfo]:
    """adbwire's records as logprobe's, in the same order.

    A device whose serial could not be sent back to the server in a request is
    skipped (`_usable_serial`).
    """
    return [
        DeviceInfo(
            info.serial,
            _readable(info.state),
            _readable(info.model),
            _readable(info.product),
            _readable(info.device),
            None if info.transport_id is None else str(info.transport_id),
        )
        for info in found
        if info.serial_exact and _usable_serial(info.serial)
    ]


DEVICES_REQUEST = "host:devices-l"


def decode_devices(reply: bytes) -> list[DeviceInfo]:
    """Parse the reply to `DEVICES_REQUEST`, for the asyncio client."""
    # Bytes that are not UTF-8 stay recognizable (surrogate escapes), so that
    # a serial holding them is skipped rather than sent back changed.
    return usable_devices(parse_devices_l(reply.decode(errors="surrogateescape")))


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
