"""A minimal client for the adb server's "smart socket" protocol.

Instead of running the ``adb`` command for every operation, this module talks
to the adb server over TCP. A request is four lowercase hex digits giving the
payload length, followed by the payload. The server answers ``OKAY`` or
``FAIL`` (the latter followed by a four-digit length and a message).

The server's address, the search for the ``adb`` executable, the start of the
server (`address`, `server`), the requests, the reading of lengths, statuses
and refusals and the shell protocol v2 come from adbwire. The only subprocess
ever started is ``adb start-server``.
"""

from __future__ import annotations

from adbwire.shellv2 import (
    CLOSE_STDIN,
    MAX_SHELL_PACKET,
    ShellEvent,
    ShellV2Decoder,
    collect_events,
    collect_parts,
    shell_request,
)
from adbwire.wire import (
    DEVICES_REQUEST,
    encode_request,
    features_request,
    parse_features,
    transport_request,
)

from .address import ServerAddress, resolve_server_address
from .devices import (
    DeviceInfo,
    check_shell_v2,
    decode_devices,
    device_features,
    list_devices,
    public_info,
    require_shell_v2,
)
from .limits import (
    COMMAND_OUTPUT_LIMIT,
    DEFAULT_TIMEOUT,
    RECV_SIZE,
    TICK,
)
from .logcat import BUFFERS, check_buffers, logcat_argv, without_main
from .protocol import (
    _send_all,
    broken_protocol,
    check_token,
    connect,
    connect_failed,
    connection_failed,
    decode_length,
    failure,
    host_query,
    server_closed,
    server_timeout,
    server_version,
    status_is_okay,
)
from .server import (
    check_start_allowed,
    connect_or_start,
)
from .shell import (
    CommandTimeoutError,
    ShellResult,
    ShellStream,
    check_output,
    device_command,
    open_shell,
    run_shell,
)
from .sockets import (
    Cancelled,
    _connect_sliced,
    _open_numeric,
    _try_connect,
    _wait_writable,
    numeric_addrinfo,
    send_at_once,
)

__all__ = [
    "BUFFERS",
    "CLOSE_STDIN",
    "COMMAND_OUTPUT_LIMIT",
    "DEFAULT_TIMEOUT",
    "DEVICES_REQUEST",
    "MAX_SHELL_PACKET",
    "RECV_SIZE",
    "TICK",
    "Cancelled",
    "CommandTimeoutError",
    "DeviceInfo",
    "ServerAddress",
    "ShellEvent",
    "ShellResult",
    "ShellStream",
    "ShellV2Decoder",
    "_connect_sliced",
    "_open_numeric",
    "_send_all",
    "_try_connect",
    "_wait_writable",
    "broken_protocol",
    "check_buffers",
    "check_output",
    "check_shell_v2",
    "check_start_allowed",
    "check_token",
    "collect_events",
    "collect_parts",
    "connect",
    "connect_failed",
    "connect_or_start",
    "connection_failed",
    "decode_devices",
    "decode_length",
    "device_command",
    "device_features",
    "encode_request",
    "failure",
    "features_request",
    "host_query",
    "list_devices",
    "logcat_argv",
    "numeric_addrinfo",
    "open_shell",
    "parse_features",
    "public_info",
    "require_shell_v2",
    "resolve_server_address",
    "run_shell",
    "send_at_once",
    "server_closed",
    "server_timeout",
    "server_version",
    "shell_request",
    "status_is_okay",
    "transport_request",
    "without_main",
]
