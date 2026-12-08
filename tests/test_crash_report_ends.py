"""``Crash(report=True)`` at the end of a read, through the fake adb server.

Only the public API is used, so the same tests run against earlier versions.
The asyncio stream feeds one network read in batches of about 8 KiB; a line
the condition matched, held back for a possible crash report at the end of
a batch, must still be delivered when the batches after it bring no stdout
(only stderr, then the exit status).
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

import pytest

from logprobe import Crash, Message
from tests.fake_adb_server import FakeAdbServer, ShellScript
from tests.stream_support import attach
from tests.test_stream_resume import run, shape

if TYPE_CHECKING:
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

BASE = datetime(2026, 11, 16, 3, 0, 0, tzinfo=UTC)


def line(seconds: float, message: str, *, pid: int, tag: str, level: str) -> str:
    moment = BASE + timedelta(seconds=seconds)
    clock = f"{moment:%Y-%m-%d %H:%M:%S}.{moment.microsecond:06d} +0000"
    return f"{clock}  1000 {pid:5d} {pid:5d} {level} {tag}: {message}"


@pytest.mark.parametrize(
    "stderr", [b"", b"a warning on stderr\n"], ids=["exit", "stderr"]
)
def test_a_held_matched_line_is_delivered_when_the_read_ends_without_stdout(
    server: FakeAdbServer, mode: Mode, stderr: bytes
) -> None:
    # More than one batch of stdout, ending with a line that may start a
    # report (DEBUG at level F) and that the condition matches on its own.
    filler = [
        line(n / 1000, f"filler line {n:04d} " + "x" * 60, pid=7, tag="T", level="I")
        for n in range(150)
    ]
    held = line(1.0, "an interesting frame", pid=500, tag="DEBUG", level="F")
    stdout = "".join(f"{text}\n" for text in [*filler, held]).encode()
    assert len(stdout) > 8 * 1024
    steps: list[tuple[str, bytes]] = [("stdout", stdout)]
    if stderr:
        steps.append(("stderr", stderr))
    (device,) = attach(server, "a")
    server.add_sequence(
        "logcat",
        ShellScript(steps=steps, exit_status=0, coalesce=True),  # ty: ignore[invalid-argument-type]
    )
    where = Crash(report=True) | Message.contains("interesting")
    s = mode.device_stream(device, where, reconnect=0.0).start()

    items, error = run(s, 0)

    # Without reconnecting, the end of logcat ends the stream with an error.
    assert error is not None
    assert error.code == "device_lost"
    assert shape(items) == ["an interesting frame"]
    summary = s.summary.devices[0]
    assert (summary.lines, summary.entries, summary.delivered) == (151, 1, 1)
