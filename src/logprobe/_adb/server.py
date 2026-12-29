"""Starting the adb server through adbwire.

adbwire finds the ``adb`` executable and runs ``adb start-server``. This module
sets the limits that logprobe documents and turns adbwire's errors into
logprobe's.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from adbwire.adb import AdbClient, find_adb
from adbwire.errors import AdbError, AdbServerUnavailableError

from .limits import DEFAULT_TIMEOUT, START_OUTPUT_LIMIT, START_SERVER_TIMEOUT
from .sockets import _try_connect, unavailable

if TYPE_CHECKING:
    import socket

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
_GONE_AGAIN = "the adb server stopped accepting connections"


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


def _start_failed(
    error: AdbServerUnavailableError, address: ServerAddress
) -> LogprobeError:
    """logprobe's ``adb_server_unavailable`` for a start that did not help."""
    details = error.details
    allowed = True
    extra: dict[str, object] = {}
    if (status := details.get("start_exit_status")) is not None:
        reason = _STILL_UNREACHABLE
        extra["start_server_returncode"] = status
        extra["start_server_output"] = details.get("start_output", "")
    elif details.get("start_skipped") == "address_not_default":
        allowed = False  # a variable was set since the first look
        reason = _ADDRESS_CHOSEN
    else:  # adb could not be run, or did not end in time
        reason = _START_FAILED
        if "start_output" in details:
            extra["start_server_output"] = details["start_output"]
    return unavailable(
        address,
        allowed=allowed,
        reason=reason,
        error=details.get("reason", error),
        extra=extra,
    )


def _start(address: ServerAddress, executable: Path) -> None:
    """Run ``adb start-server`` and return once the server answers.

    adbwire looks for the server once more before it runs adb. It has no call
    that only starts the server, so this asks for the server's version.

    Raises:
        LogprobeError: ``adb_server_unavailable`` if no server came up.
    """
    client = AdbClient(
        address,
        adb_path=executable,
        timeout=DEFAULT_TIMEOUT,
        start_timeout=START_SERVER_TIMEOUT,
        start_output_limit=START_OUTPUT_LIMIT,
    )
    try:
        client.server_version()
    except AdbServerUnavailableError as error:
        raise _start_failed(error, address) from error
    except AdbError:
        # Something accepted the connection, which is all this is for. The
        # caller's own request says what is wrong with it.
        return


def _with_exe(name: str) -> str:
    """On Windows, complete a path such as ``C:\\sdk\\platform-tools\\adb``.

    adbwire adds ``.exe`` only to a name without a directory. Windows users
    leave it out of a path too, because the shell finds the file all the same.
    A path with an ending, such as ``adb.cmd``, names that file and no other.
    """
    complete = name + ".exe"
    if (
        sys.platform == "win32"
        and os.path.dirname(name)  # noqa: PTH120  (Path drops a leading ".\\")
        and not Path(name).suffix
        and os.path.isfile(complete)  # noqa: PTH113  (never raises)
    ):
        return complete
    return name


def _find_adb(adb: str | None) -> Path | None:
    """The adb to run, or None.

    An argument or a variable that names no usable file is not replaced by
    another adb: the server is then not started.
    """
    named = adb if adb is not None else os.environ.get(_ADB_VARIABLE) or None
    if named is not None:
        named = _with_exe(os.fspath(named))
    try:
        return find_adb(named, tool_variable=_ADB_VARIABLE)
    except ValueError:
        return None


def connect_or_start(
    address: ServerAddress,
    *,
    adb: str | None,
    start_server: bool,
    timeout: float = DEFAULT_TIMEOUT,
) -> socket.socket:
    """Connect to the adb server, starting it first if needed and allowed.

    Returns the open connection; the caller closes it.

    ``adb start-server`` runs once, and only when all of these hold: the
    caller allows it, the address is the default one (no ``adb_server``
    argument and none of ``ADB_SERVER_SOCKET``, ``ANDROID_ADB_SERVER_ADDRESS``
    and ``ANDROID_ADB_SERVER_PORT`` set), the server does not accept a TCP
    connection, and the adb executable is found. adbwire runs it, with a copy
    of the environment without these three variables and with ``ADB_MDNS=0``.

    Raises:
        LogprobeError: ``adb_server_unavailable`` when the server stays
            unreachable; ``details`` says why no start was attempted or why
            it did not help.
    """
    first = _try_connect(address, timeout)
    if not isinstance(first, OSError):
        return first
    check_start_allowed(address, start_server=start_server, error=first)
    executable = _find_adb(adb)
    if executable is None:
        raise unavailable(address, allowed=True, reason=_ADB_NOT_FOUND, error=first)
    _start(address, executable)
    second = _try_connect(address, timeout)
    if isinstance(second, OSError):  # it was there a moment ago
        raise unavailable(address, allowed=True, reason=_GONE_AGAIN, error=second)
    return second
