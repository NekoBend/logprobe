"""Shared fixtures: a clean environment and a fake adb server."""

from __future__ import annotations

import gc
from typing import TYPE_CHECKING, Any

import pytest

from logprobe._stream import reading
from tests.default_server import (
    at_default,  # noqa: F401  (a fixture)
    closed_port,  # noqa: F401  (a fixture)
    default_route,  # noqa: F401  (a fixture)
    network_guard,  # noqa: F401  (a fixture)
    stand_in,  # noqa: F401  (a fixture)
)
from tests.fake_adb_server import FakeAdbServer, IdentityGate
from tests.stream_modes import Mode

if TYPE_CHECKING:
    from collections.abc import Iterator

# Helpers with asserts that live outside the test modules: rewrite their asserts
# too, as pytest does for the test modules, so that a failure shows the values.
pytest.register_assert_rewrite(
    "tests.parsers_support",
    "tests.stream_packages_support",
    "tests.stream_skips_support",
    "tests.stream_support",
)

_ENV_VARIABLES = (
    "ADB_SERVER_SOCKET",
    "ANDROID_ADB_SERVER_ADDRESS",
    "ANDROID_ADB_SERVER_PORT",
    "LOGPROBE_ADB",
    "ADBWIRE_ADB",
    "ANDROID_HOME",
    "ANDROID_SDK_ROOT",
    "ANDROID_SERIAL",
)


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove every variable the library reads, so tests start from defaults."""
    for name in _ENV_VARIABLES:
        monkeypatch.delenv(name, raising=False)


@pytest.fixture(autouse=True)
def identity_read_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the identity of every stream connection a network read of its own.

    Many tests count or time reads, packets and receive calls of the log output;
    the fake holds that output back until the reader has taken the identity.
    """
    gate = IdentityGate()
    take = reading._take_identity

    def taken(unit: Any, run: Any, stdout: bytes) -> bytes:  # noqa: ANN401
        output = take(unit, run, stdout)
        if run.head is None:
            gate.taken(unit.serial)
        return output

    monkeypatch.setattr(reading, "_take_identity", taken)
    monkeypatch.setattr(FakeAdbServer, "gate", gate)


@pytest.fixture
def fake() -> Iterator[FakeAdbServer]:
    server = FakeAdbServer().start()
    try:
        yield server
    finally:
        server.stop()
    # Tests that provoke violations on purpose clear the list themselves.
    assert server.violations == []


@pytest.fixture
def server(fake: FakeAdbServer) -> Iterator[FakeAdbServer]:
    """The fake server; at the end every connection must be closed."""
    yield fake
    assert fake.wait_idle(10.0), "a connection to the adb server stayed open"


@pytest.fixture(params=["blocking", "async"])
def mode(
    request: pytest.FixtureRequest,
    server: FakeAdbServer,  # noqa: ARG001  (it must outlive the streams)
    caplog: pytest.LogCaptureFixture,
) -> Iterator[Mode]:
    """The version of the stream a shared test body runs against.

    At the end every stream the test made is killed and the helper event loop
    of the asyncio version is closed; a task or a transport that is left behind
    (an asyncio log record or a ResourceWarning) fails the test.
    """
    made = Mode(request.param)
    yield made
    made.close()
    gc.collect()
    problems = [r.getMessage() for r in caplog.records if r.name == "asyncio"]
    assert problems == []
