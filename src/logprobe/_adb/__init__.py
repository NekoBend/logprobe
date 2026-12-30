"""A minimal client for the adb server's "smart socket" protocol.

Instead of running the ``adb`` command for every operation, this module talks
to the adb server over TCP. A request is four lowercase hex digits giving the
payload length, followed by the payload. The server answers ``OKAY`` or
``FAIL`` (the latter followed by a four-digit length and a message).

The server's address, the search for the ``adb`` executable and the start of
the server come from adbwire (`address`, `server`). The only subprocess ever
started is ``adb start-server``.
"""

from __future__ import annotations

from .address import ServerAddress, resolve_server_address
from .devices import (
    DEVICES_REQUEST,
    DeviceInfo,
    DeviceList,
    check_shell_v2,
    decode_devices,
    device_features,
    list_devices,
    parse_devices,
    parse_features,
    require_shell_v2,
)
from .limits import (
    COMMAND_OUTPUT_LIMIT,
    DEFAULT_TIMEOUT,
    MAX_SHELL_PACKET,
    RECV_SIZE,
    TICK,
)
from .logcat import BUFFERS, check_buffers, logcat_argv, without_main
from .protocol import (
    _send_all,
    check_token,
    connect,
    connect_failed,
    connection_failed,
    decode_length,
    encode_request,
    failure,
    features_request,
    host_query,
    server_closed,
    server_timeout,
    server_version,
    shell_request,
    status_is_okay,
    transport_request,
)
from .server import (
    check_start_allowed,
    connect_or_start,
)
from .shell import (
    CLOSE_STDIN,
    CommandTimeoutError,
    ShellEvent,
    ShellResult,
    ShellStream,
    ShellV2Decoder,
    check_output,
    collect_events,
    collect_parts,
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
    "DeviceList",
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
    "parse_devices",
    "parse_features",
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
