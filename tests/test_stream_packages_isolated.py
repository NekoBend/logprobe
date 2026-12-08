"""``DeviceSummary.isolated``: lines of isolated processes under a condition on the app.

Every test runs against the blocking and the asyncio stream (``mode``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from logprobe import Package, Tag
from tests.stream_packages_support import APP_A, A, begin, uat
from tests.stream_packages_support import no_threads_left as no_threads_left
from tests.stream_packages_support import quick as quick
from tests.test_stream_resume import run, shape, staying

if TYPE_CHECKING:
    from logprobe import Condition
    from tests.fake_adb_server import FakeAdbServer
    from tests.stream_modes import Mode

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

#: Isolated processes: the first and last app id of the range, one from
#: Android 8 and 9 (99000 and up), and one of another user (user 10).
ISOLATED = [90000, 99999, 99001, 10 * 100_000 + 90123]
#: Not isolated: the system, a shell, a sandbox below the range.
OTHERS = [1000, 2000, 89999]


def lines() -> bytes:
    out = uat(-5, "app", APP_A)
    for n, uid in enumerate(ISOLATED):
        out += uat(-4 + n * 0.1, f"iso{uid}", uid, tag="W")
    for n, uid in enumerate(OTHERS):
        out += uat(-3 + n * 0.1, f"other{uid}", uid)
    return out + uat(-1, "last", APP_A)


@pytest.mark.parametrize(
    ("where", "delivered"),
    [
        (Package(A), ["app", "last"]),
        # A term that accepts the isolated lines: kept, and still counted.
        (Package(A) | Tag("W"), ["app", *(f"iso{uid}" for uid in ISOLATED), "last"]),
    ],
    ids=["package", "package-or-tag"],
)
def test_isolated_lines_are_counted_apart_and_change_no_verdict(
    server: FakeAdbServer, mode: Mode, where: Condition, delivered: list[str]
) -> None:
    s = begin(server, mode, where, logcat=staying(("stdout", lines())), uids={A: APP_A})
    items, error = run(s, len(delivered))
    assert error is None
    assert shape(items) == delivered
    summary = s.summary.devices[0]
    assert summary.isolated == len(ISOLATED)
    assert summary.unattributed == 0
    assert summary.complete  # isolated lines make nothing incomplete
    assert summary.to_dict()["isolated"] == len(ISOLATED)


@pytest.mark.parametrize("where", [None, Tag("W")], ids=["none", "tag"])
def test_without_a_condition_on_the_app_nothing_is_counted(
    server: FakeAdbServer, mode: Mode, where: Condition | None
) -> None:
    s = begin(server, mode, where, logcat=staying(("stdout", lines())))
    count = 2 + len(ISOLATED) + len(OTHERS) if where is None else len(ISOLATED)
    items, error = run(s, count)
    assert error is None
    assert len(items) == count
    assert s.summary.devices[0].isolated == 0
