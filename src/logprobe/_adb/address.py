"""The adb server's address: adbwire's rules with logprobe's errors."""

from __future__ import annotations

from adbwire import adb as _wire
from adbwire.errors import AdbVariableError

from logprobe._errors import LogprobeError

ServerAddress = _wire.ServerAddress


def resolve_server_address(explicit: str | None = None) -> ServerAddress:
    """Work out the adb server address.

    Order: the explicit ``tcp:HOST:PORT`` argument, the environment variable
    ``ADB_SERVER_SOCKET`` (same form), ``ANDROID_ADB_SERVER_ADDRESS`` (host
    only, with the port from ``ANDROID_ADB_SERVER_PORT`` or 5037),
    ``ANDROID_ADB_SERVER_PORT`` (port only, host 127.0.0.1), then
    127.0.0.1:5037. HOST is an IP address or ``localhost``: no name is ever
    looked up. The rules are those of ``adbwire.adb.resolve_server_address``.

    Raises:
        TypeError: If ``explicit`` is neither None nor a string.
        ValueError: If ``explicit`` is malformed or its HOST is not allowed.
        LogprobeError: ``usage_error`` if one of the variables is malformed;
            ``details["variable"]`` names it.
    """
    try:
        return _wire.resolve_server_address(explicit)
    except AdbVariableError as error:
        raise LogprobeError(
            "usage_error", str(error), {"variable": error.variable}
        ) from None
