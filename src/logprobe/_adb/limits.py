"""Timeouts and size limits of the adb client."""

from __future__ import annotations

DEFAULT_TIMEOUT = 10.0
# One limit for ``adb start-server`` and for the server to answer after it.
START_SERVER_TIMEOUT = 20.0
# The most characters kept of what ``adb start-server`` printed.
START_OUTPUT_LIMIT = 2000
RECV_SIZE = 64 * 1024
# With a ``cancelled`` callback, no blocking wait lasts longer than this many
# seconds before the callback is asked again.
TICK = 0.25
# The most output (stdout and stderr together) that a command logprobe runs
# itself may produce: the package lists, getprop, date and the markers. The
# largest such output seen was `dumpsys package packages`: about 0.95 MB for
# 254 packages on an API 36 emulator. It is checked per whole packet, so the
# reader may hold up to one more packet (adbwire's ``MAX_SHELL_PACKET``) meanwhile.
COMMAND_OUTPUT_LIMIT = 64 * 1024 * 1024
