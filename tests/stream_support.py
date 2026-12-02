"""Shared helpers of the stream tests.

The guard and wait helpers, the fake device scripts and the fixtures that
`tests/test_stream*.py` and the other stream tests share. It holds no tests."""

from __future__ import annotations

import _thread
import contextlib
import signal
import threading
import time
from typing import TYPE_CHECKING, Any

import pytest

import logprobe
from logprobe import (
    Device,
    LogprobeError,
    stream,
)
from logprobe._adb import TICK
from tests.fake_adb_server import FakeAdbServer, ShellScript, Wait

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterator

    from tests.stream_modes import StreamLike


# A reader or a start must react to a request within a tick; the bound allows
# for a slow machine.
LATE = TICK + 1.5
# The bound for a reaction to stop() or kill(): one tick plus two ticks of the
# Windows clock (15.6 ms each) and a fixed margin for a busy machine.
PROMPT = TICK + 2 * 0.016 + 0.2
# A Ctrl-C leaves a with block within a second.
CTRL_C = 1.0
GUARD = 10.0


# --- helpers -----------------------------------------------------------------


def logline(
    n: int, *, tag: str = "T", level: str = "I", message: str | None = None
) -> bytes:
    text = f"m{n}" if message is None else message
    return (
        f"2026-11-16 12:00:00.{n:06d} +0900  1000  100  101 {level} {tag}: {text}\n"
    ).encode()


def lines(first: int, count: int, *, tag: str = "T", level: str = "I") -> bytes:
    return b"".join(
        logline(n, tag=tag, level=level) for n in range(first, first + count)
    )


def names(first: int, count: int) -> list[str]:
    return [f"m{n}" for n in range(first, first + count)]


def wait_until(condition: Callable[[], object], timeout: float = GUARD) -> None:
    """Poll ``condition`` until it holds; a guard against hanging tests only."""
    deadline = time.monotonic() + timeout
    pause = threading.Event()
    while not condition():
        assert time.monotonic() < deadline, "condition not reached in time"
        pause.wait(0.005)


def stream_threads() -> list[threading.Thread]:
    return [t for t in threading.enumerate() if t.name.startswith("logprobe-")]


def wait_threads_gone(timeout: float = LATE) -> None:
    wait_until(lambda: not stream_threads(), timeout)


def attach(fake: FakeAdbServer, *serials: str) -> list[Device]:
    devices = []
    for serial in serials:
        fake.add_device(serial)
        fake.features[serial] = ["shell_v2"]
        devices.append(Device(serial, adb_server=fake.address, start_server=False))
    return devices


def hold(serial: str, first: bytes = b"", name: str | None = None) -> ShellScript:
    """A logcat that sends ``first`` and then stays open until released."""
    steps: list[Any] = [("stdout", first)] if first else []
    steps.append(Wait(name or f"hold-{serial}", live=True))
    return ShellScript(steps=steps, exit_status=0)


def collect(s: StreamLike) -> tuple[list[str], BaseException | None]:
    got: list[str] = []
    try:
        got.extend(entry.message for entry in s)
    except LogprobeError as error:
        return got, error
    return got, None


@contextlib.contextmanager
def kill_if_hung(s: StreamLike, seconds: float = GUARD) -> Generator[None]:
    """Kill ``s`` when the body takes longer than ``seconds``; that fails the test."""
    fired = threading.Event()

    def kill() -> None:
        fired.set()
        s.kill()

    timer = threading.Timer(seconds, kill)
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()
    assert not fired.is_set(), "the guard had to kill the stream"


@pytest.fixture(autouse=True)
def no_threads_left() -> Iterator[None]:
    before = stream_threads()
    yield
    wait_until(lambda: stream_threads() == before, GUARD)


@pytest.fixture(autouse=True)
def single_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the tests of this module without reconnecting.

    They are about one connection: a script that ends must end the stream. The
    tests of reconnection live in ``test_stream_resume`` and pass the value they
    mean.
    """
    for entry_point in (Device.stream, stream, Device.astream, logprobe.astream):
        monkeypatch.setitem(entry_point.__kwdefaults__, "reconnect", 0.0)  # ty: ignore[invalid-argument-type]


@contextlib.contextmanager
def real_sigint() -> Generator[None]:
    """Make ``_thread.interrupt_main`` raise KeyboardInterrupt in this thread."""
    if threading.current_thread() is not threading.main_thread():
        pytest.skip("needs the main thread")
    previous = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous)


@contextlib.contextmanager
def interrupt_main_when(ready: Callable[[], bool]) -> Generator[None]:
    """Send Ctrl-C to the main thread from another thread once ``ready()`` is true.

    ``ready`` must turn true only after the main thread has left this call's
    ``Thread.start()`` and reached the wait under test. ``Thread.start()``
    waits in a ``threading.Condition``, and an interrupt that lands after that
    wait let go of its lock but before the ``finally`` that takes it back is
    running makes the ``with`` block raise ``RuntimeError: release unlocked
    lock`` instead of KeyboardInterrupt. Without the GIL the sending thread
    runs at the same time as the main thread, so the interrupt can land there.
    A short pause after ``ready()`` gives the main thread time to block (best
    effort). On leaving, a sender that has not sent yet is cancelled, and the
    sender is joined while the caller's SIGINT handler is still in place.
    """
    cancel = threading.Event()
    sending = threading.Lock()  # cancel and send never overlap

    def send() -> None:
        deadline = time.monotonic() + GUARD
        while not ready():
            if cancel.wait(0.001) or time.monotonic() > deadline:
                return
        time.sleep(0.01)
        with sending:
            if not cancel.is_set():
                _thread.interrupt_main()

    sender = threading.Thread(target=send, daemon=True)
    sender.start()
    try:
        yield
    finally:
        # A Ctrl-C sent just before the cancel can still arrive here, once; it
        # should neither replace the test's own outcome nor skip the join (best
        # effort: an asynchronous exception can land between any two steps).
        try:
            with sending:
                cancel.set()
            sender.join(GUARD)
        except KeyboardInterrupt:
            with sending:
                cancel.set()
            sender.join(GUARD)
        assert not sender.is_alive(), "the Ctrl-C sender did not end"
