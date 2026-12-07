"""Shared helpers of the tests of streams with a condition on the app.

The constants, the fake package lists and the helpers that start and end a
stream, and the fixtures that `tests/test_stream_packages*.py` share. It holds
no tests."""

from __future__ import annotations

import asyncio
import threading
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    DeviceFailed,
    Gap,
    LogEntry,
    _stream,
)
from logprobe._attribution import PackageAttributor
from logprobe._attribution import attributor as attributor_module
from tests.device_facts import level_dir, load, step
from tests.fake_adb_server import (
    FakeAdbServer,
    ShellScript,
    program_of,
)
from tests.stream_modes import patch_astream, patch_stream
from tests.stream_support import (
    GUARD,
    attach,
    stream_threads,
    wait_until,
)
from tests.test_stream_resume import BASE, staying

if TYPE_CHECKING:
    from collections.abc import Iterator

    from logprobe import Condition
    from tests.fake_adb_server import ConnectionRecord, Step
    from tests.stream_modes import Mode, StreamLike


PM = "pm list packages -U"
DUMPSYS = "dumpsys package packages"
CLOCK = b"%d\n" % int(
    BASE.timestamp()
)  # the device clock: lines at 0 s and later are new
A = "com.example.a"
B = "com.example.b"
C = "com.example.c"
APP_A = 10053
NEW = 19990  # app ids no list names until a test says so
NEW2 = 19991
GMS = "com.google.android.gms"
UNATTRIBUTED = "counted as unattributed (first:"
LIST_FAILED = "could not list the packages of"
TOO_LATE = "the package list did not come within the time a read may wait"


def uat(seconds: float, message: str, uid: int = APP_A, tag: str = "T") -> bytes:
    """One line ``seconds`` after ``BASE`` (the device clock) with ``uid``."""
    moment = BASE + timedelta(seconds=seconds)
    clock = f"{moment:%Y-%m-%d %H:%M:%S}.{moment.microsecond:06d} +0000"
    return f"{clock} {uid:5d}   100   100 I {tag}: {message}\n".encode()


def pm_list(uids: dict[str, int], *steps: Step) -> ShellScript:
    """``pm list packages -U`` naming ``uids`` and an unrelated app."""
    listed = {"com.example.unrelated": 10500, **uids}
    text = "".join(f"package:{name} uid:{uid}\n" for name, uid in listed.items())
    return ShellScript(steps=[*steps, ("stdout", text.encode())])


def recorded(level: int, name: str) -> list[str]:
    return step(load(level_dir(level), "C03"), name)["stdout"]


def text(lines: list[str]) -> bytes:
    return "".join(f"{line}\n" for line in lines).encode()


def records(server: FakeAdbServer, program: str) -> list[ConnectionRecord]:
    return [
        r for r in list(server.records) if program_of(r.command).startswith(program)
    ]


def programs(server: FakeAdbServer) -> list[str]:
    return [program_of(r.command).split()[0] for r in list(server.records)]


def live(name: str = "live") -> ShellScript:
    """A logcat that stays open and forwards the injected lines."""
    return staying(name=name)


def begin(
    server: FakeAdbServer,
    mode: Mode,
    where: Condition | None,
    *,
    logcat: ShellScript | None = None,
    uids: dict[str, int] | None = None,
    **kwargs: Any,  # noqa: ANN401
) -> StreamLike:
    """Start a stream of device ``a``; ``uids`` answers every list (when given)."""
    (device,) = attach(server, "a")
    server.answer("date +%s", CLOCK)
    if uids is not None:
        server.oneoff[PM] = pm_list(uids)
    server.add_sequence("logcat", live() if logcat is None else logcat)
    return mode.device_stream(device, where, **kwargs).start()


def finish(
    s: StreamLike, items: Iterator[LogEntry | Gap | DeviceFailed] | None = None
) -> list[LogEntry | Gap | DeviceFailed]:
    """Stop ``s`` and take what is left (from ``items``, an open iteration)."""
    s.stop()
    rest = list(s.items() if items is None else items)
    s.join(GUARD)
    return rest


def attributor_of(s: StreamLike) -> PackageAttributor:
    attributor = s._core.units[0].attributor
    assert attributor is not None
    return attributor


def logged(caplog: pytest.LogCaptureFixture, part: str) -> list[str]:
    return [r.getMessage() for r in caplog.records if part in r.getMessage()]


@pytest.fixture(autouse=True)
def no_threads_left() -> Iterator[None]:
    before = stream_threads()
    yield
    wait_until(lambda: stream_threads() == before, GUARD)


@pytest.fixture(autouse=True)
def quick(monkeypatch: pytest.MonkeyPatch) -> None:
    """Short reader ticks, and no pacing between two lists (tests set their own)."""
    patch_stream(monkeypatch, "TICK", 0.02)
    patch_astream(monkeypatch, "TICK", 0.02)
    monkeypatch.setattr(attributor_module, "LIST_INTERVAL", 0.0)


def command_starts(server: FakeAdbServer, program: str) -> list[float]:
    """When the fake began to serve each command starting with ``program``."""
    return [r.started_at for r in records(server, program)]


# The fake sees a command a little after the client started it, and the delay
# varies: two commands paced 0.4 s apart may reach it a few ms closer.
COMMAND_JITTER = 0.05


# -- asyncio only --------------------------------------------------------------------


# -- The regular list beside the reader ------------------------------------------


def regular_soon(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the regular list due 0.3 s after the start list."""
    monkeypatch.setattr(attributor_module, "RECHECK_INTERVAL", 0.3)


def no_more_regular(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the list after the running one due only in 30 s (no third list)."""
    monkeypatch.setattr(attributor_module, "RECHECK_INTERVAL", 30.0)


def waiting_for_regular(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """An event set once a read waits for the regular list (either reader)."""
    waiting = threading.Event()
    original = _stream._listing_wait_step

    def watched(*args: Any) -> Any:  # noqa: ANN401
        waiting.set()
        return original(*args)

    patch_stream(monkeypatch, "_listing_wait_step", watched)
    patch_astream(monkeypatch, "_listing_wait_step", watched)
    return waiting


def loop_tasks(mode: Mode) -> set[str]:
    """The names of the tasks on the asyncio mode's loop (none when blocking)."""
    loop = mode._loop
    if loop is None:
        return set()

    async def names() -> set[str]:
        current = asyncio.current_task()
        return {t.get_name() for t in asyncio.all_tasks() if t is not current}

    return loop.call(names())
