"""Listing devices through adbwire, which starts the adb server if needed.

adbwire finds the ``adb`` executable, runs ``adb start-server`` and reads the
device list. This module sets the limits that logprobe documents and turns
adbwire's errors and records into logprobe's.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from adbwire.adb import AdbClient, find_adb
from adbwire.errors import AdbError, AdbServerUnavailableError

from .devices import DeviceInfo, usable_devices
from .limits import DEFAULT_TIMEOUT, START_OUTPUT_LIMIT, START_SERVER_TIMEOUT
from .protocol import failure, invalid_status, protocol_error, server_timeout
from .sockets import unavailable

if TYPE_CHECKING:
    from pathlib import Path

    from logprobe._errors import LogprobeError

    from .address import ServerAddress

# The variable that names adb for logprobe alone. adbwire reads its own,
# ADBWIRE_ADB, after it.
_ADB_VARIABLE = "LOGPROBE_ADB"

_DISABLED = "start_server is disabled"
_ADDRESS_CHOSEN = "the server address was set explicitly, so it is not started"
_ADB_NOT_FOUND = "the adb executable was not found"
_START_FAILED = "'adb start-server' failed"
_STILL_UNREACHABLE = "the server is still unreachable after 'adb start-server'"

# adbwire's words for why it did not run ``adb start-server``.
_SKIPPED = {
    "disabled": _DISABLED,
    "address_not_default": _ADDRESS_CHOSEN,
    "adb_not_found": _ADB_NOT_FOUND,
}
_CONNECT_PREFIX = "cannot connect to the adb server: "


def check_start_allowed(
    address: ServerAddress, *, start_server: bool, error: OSError
) -> None:
    """Raise unless ``adb start-server`` may run, apart from finding adb.

    ``error`` is why the server did not accept a connection. This contacts
    nothing: it looks at ``start_server`` and the address only.

    Raises:
        LogprobeError: ``adb_server_unavailable`` when ``start_server`` is
            false or the address is not the default one.
    """
    if start_server and address.is_default:
        return
    raise unavailable(
        address,
        allowed=start_server and address.is_default,
        reason=_ADDRESS_CHOSEN if start_server else _DISABLED,
        error=error,
    )


def _unavailable(
    error: AdbServerUnavailableError, address: ServerAddress, *, start_server: bool
) -> LogprobeError:
    """logprobe's ``adb_server_unavailable`` for adbwire's."""
    details = error.details
    extra: dict[str, object] = {}
    if (skipped := details.get("start_skipped")) is not None:
        reason = _SKIPPED.get(str(skipped), str(skipped))
    elif (status := details.get("start_exit_status")) is not None:
        reason = _STILL_UNREACHABLE
        extra["start_server_returncode"] = status
        extra["start_server_output"] = details.get("start_output", "")
    else:  # adb could not be run, or did not end in time
        reason = _START_FAILED
        if "start_output" in details:
            extra["start_server_output"] = details["start_output"]
    return unavailable(
        address,
        allowed=start_server and address.is_default,
        reason=reason,
        error=str(details.get("reason", error)).removeprefix(_CONNECT_PREFIX),
        extra=extra,
    )


def _adb_error(error: AdbError) -> LogprobeError:
    """logprobe's error for a reply that adbwire could not use."""
    details = error.details
    if "message" in details:  # the server refused the request
        return failure(str(details["message"]), None)
    if details.get("reason") == "timeout":
        return server_timeout()
    if "status" in details:  # four bytes, in hex
        return invalid_status(bytes.fromhex(str(details["status"])))
    return protocol_error(error.message)


def _find_adb(adb: str | None) -> Path | None:
    """The adb to run, or None.

    An argument or a variable that names no usable file is not replaced by
    another adb: the server is then not started.
    """
    try:
        return find_adb(adb, tool_variable=_ADB_VARIABLE)
    except ValueError:
        return None


def _request_devices(
    address: ServerAddress, executable: Path | None, *, start_server: bool
) -> list[DeviceInfo]:
    client = AdbClient(
        address,
        adb_path=executable,
        start_server=start_server,
        timeout=DEFAULT_TIMEOUT,
        tool_variable=_ADB_VARIABLE,
        start_timeout=START_SERVER_TIMEOUT,
        start_output_limit=START_OUTPUT_LIMIT,
    )
    return usable_devices(client.devices())


def list_devices(
    address: ServerAddress, *, adb: str | None, start_server: bool
) -> list[DeviceInfo]:
    """Return every device the server knows, starting the server if allowed.

    ``adb start-server`` runs once, and only when all of these hold: the
    caller allows it, the address is the default one (no ``adb_server``
    argument and none of ``ADB_SERVER_SOCKET``, ``ANDROID_ADB_SERVER_ADDRESS``
    and ``ANDROID_ADB_SERVER_PORT`` set), the server does not accept a TCP
    connection, and the adb executable is found. adb is looked for only then.

    Raises:
        LogprobeError: ``adb_server_unavailable`` when the server stays
            unreachable; ``details`` says why no start was attempted or why
            it did not help. ``adb_error`` when the server refuses the
            request, breaks the protocol or does not answer in time.
    """
    allowed = bool(start_server)
    try:
        try:
            return _request_devices(address, None, start_server=allowed)
        except AdbServerUnavailableError as error:
            if error.details.get("start_skipped") != "adb_not_found":
                raise
            executable = _find_adb(adb)
            if executable is None:
                raise
        return _request_devices(address, executable, start_server=allowed)
    except AdbServerUnavailableError as error:
        raise _unavailable(error, address, start_server=start_server) from error
    except AdbError as error:
        raise _adb_error(error) from error
