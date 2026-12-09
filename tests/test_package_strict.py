"""``Package(..., strict=True)``: the term, its JSON form, and what a dump keeps.

The dumps run against the fake adb server, blocking and asyncio (the ``dump``
fixture of `tests/test_dump.py`), and through ``Device.snapshot`` and
``Device.asnapshot``. The streams are in
`tests/test_stream_packages_owners.py`.
"""

from __future__ import annotations

import asyncio
import copy
import pickle
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from logprobe import (
    Condition,
    Crash,
    Device,
    LogEntry,
    Not,
    Package,
    Tag,
)
from tests.test_dump import device as device
from tests.test_dump import dump as dump
from tests.test_dump import script
from tests.test_dump import streams as streams
from tests.test_ownership import (
    ALONE,
    NFC,
    PM,
    PM_LIST,
    SETTINGS,
    SHARED_A,
    SHARED_B,
    line,
    owned,
    wire,
)

if TYPE_CHECKING:
    from tests.fake_adb_server import FakeAdbServer
    from tests.test_dump import Dump

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

MOMENT = datetime(2026, 11, 4, 4, 21, 0, tzinfo=UTC)


def entry(package: str | None, ownership: str | None) -> LogEntry:
    return LogEntry(
        MOMENT,
        1,
        2,
        "I",
        "T",
        "m",
        "raw",
        uid=10146,
        serial="s",
        package=package,
        owners=None if ownership is None else (SHARED_A,),
        ownership=ownership,  # ty: ignore[invalid-argument-type]
    )


# -- The term --------------------------------------------------------------------------


@pytest.mark.parametrize("value", [1, 0, None, "yes"])
def test_strict_must_be_a_bool(value: object) -> None:
    with pytest.raises(TypeError, match="strict must be a bool"):
        Package("com.a", strict=value)


def test_strict_shows_in_repr_equality_and_hash_only_when_true() -> None:
    plain = Package("com.a", "com.b")
    assert Package("com.a", "com.b", strict=False) == plain
    assert hash(Package("com.a", "com.b", strict=False)) == hash(plain)
    assert repr(Package("com.a", "com.b", strict=False)) == "Package('com.a', 'com.b')"
    strict = Package("com.a", "com.b", strict=True)
    assert repr(strict) == "Package('com.a', 'com.b', strict=True)"
    assert strict != plain
    assert strict == Package("com.b", "com.a", strict=True)
    assert hash(strict) == hash(Package("com.b", "com.a", strict=True))
    assert len({strict, plain}) == 2
    assert repr(Package("com.a", strict=True) | Tag("x")) == (
        "(Package('com.a', strict=True) | Tag('x'))"
    )


def test_strict_json_form_and_round_trips() -> None:
    plain = Package("com.a", "com.b")
    assert plain.to_json() == {"package": ["com.a", "com.b"]}
    strict = Package("com.a", "com.b", strict=True)
    assert strict.to_json() == {
        "package": {"names": ["com.a", "com.b"], "strict": True}
    }
    nested = Not(strict) & (Tag("x") | Package("com.c"))
    for condition in (plain, strict, nested):
        assert Condition.from_json(condition.to_json()) == condition
        assert pickle.loads(pickle.dumps(condition)) == condition  # noqa: S301
        assert copy.deepcopy(condition) is condition
    back = pickle.loads(pickle.dumps(strict))  # noqa: S301
    assert repr(back) == "Package('com.a', 'com.b', strict=True)"
    assert Condition.from_json({"package": {"names": ["com.a"]}}) == Package("com.a")
    assert Condition.from_json(
        {"package": {"names": ["com.a"], "strict": False}}
    ) == Package("com.a")


@pytest.mark.parametrize(
    ("obj", "problem"),
    [
        ({"package": {"names": ["com.a"], "strict": 1}}, r"\$\.package\.strict: "),
        ({"package": {"names": ["com.a"], "strict": "true"}}, "expected true or false"),
        ({"package": {"names": ["com.a"], "other": True}}, r"\$\.package\.other: "),
        ({"package": {"names": ["com.a"], "other": True}}, "only 'names' and 'strict'"),
        ({"package": {"strict": True}}, r"\$\.package: expected a 'names' key"),
        ({"package": {"names": [], "strict": True}}, r"\$\.package\.names: expected"),
        ({"package": {"names": "com.a"}}, r"\$\.package\.names: expected a non-empty"),
        ({"package": {"names": [7]}}, r"\$\.package\.names\[0\]: expected string"),
        ({"package": {"names": ["com.a:x"]}}, r"\$\.package\.names: 'com.a:x' is not"),
        (
            {"any": [{"package": {"names": ["a"], "strict": None}}]},
            r"any\[0\]\.package",
        ),
    ],
)
def test_from_json_refuses_a_bad_package_object(obj: object, problem: str) -> None:
    with pytest.raises(ValueError, match=problem):
        Condition.from_json(obj)


def test_strict_reads_ownership_when_called_on_an_entry() -> None:
    strict = Package(SHARED_A, strict=True)
    assert strict.fields() == frozenset({"package", "ownership"})
    assert Package(SHARED_A).fields() == frozenset({"package"})
    assert not strict(entry(SHARED_A, "ambiguous"))
    assert strict(entry(SHARED_A, "listed"))
    assert strict(entry(SHARED_A, "certain"))
    assert strict(entry(SHARED_A, None))
    assert not strict(entry(None, "unknown"))
    assert Package(SHARED_A)(entry(SHARED_A, "ambiguous"))
    assert (strict | Tag("T"))(entry(SHARED_A, "ambiguous"))
    assert (~strict)(entry(SHARED_A, "ambiguous"))


def test_membership_asks_ambiguous_only_for_a_strict_term_that_owns_the_line() -> None:
    asked: list[str] = []

    def member(_entry: LogEntry, names: frozenset[str]) -> bool | None:
        return {"owned": True, "other": False, "unknown": None}[min(names)]

    def ambiguous(e: LogEntry) -> bool:
        asked.append(e.message)
        return True

    e = entry(None, None)
    judge = Package("owned", strict=True)._compile_membership(member, ambiguous)
    assert judge(e) is False
    assert (
        Package("other", strict=True)._compile_membership(member, ambiguous)(e) is False
    )
    assert (
        Package("unknown", strict=True)._compile_membership(member, ambiguous)(e)
        is None
    )
    assert asked == ["m"]
    assert Package("owned")._compile_membership(member, ambiguous)(e) is True
    combined = Package("owned", strict=True) | Package("owned")
    assert combined._compile_membership(member, ambiguous)(e) is True
    assert Package("owned", strict=True)._compile_membership(member)(e) is True


# -- Dumps -----------------------------------------------------------------------------

LINES = wire(
    line(1, "alone", 10200),
    line(2, "shared", 10146),
    line(3, "settings", 1000),
    line(4, "nfc", 1027, tag="x"),
    line(5, "root", 0),
)


@pytest.mark.parametrize("strict", [False, True])
def test_a_strict_dump_drops_ambiguous_lines_and_keeps_listed_ones(
    fake: FakeAdbServer, device: Device, dump: Dump, *, strict: bool
) -> None:
    fake.answer(PM, PM_LIST)
    script(fake, ("stdout", LINES))
    where = Package(ALONE, SHARED_A, SETTINGS, NFC, strict=strict)
    expected: list[tuple[str, str | None, object, object]] = [
        ("alone", ALONE, (ALONE,), "listed")
    ]
    if not strict:
        expected += [
            ("shared", SHARED_A, (SHARED_A, SHARED_B), "ambiguous"),
            ("settings", SETTINGS, ("android", SETTINGS), "ambiguous"),
            ("nfc", NFC, (NFC,), "ambiguous"),
        ]
    assert owned(dump(device, where)) == expected


@pytest.mark.parametrize("strict", [False, True])
def test_strict_acts_on_its_own_term_only(
    fake: FakeAdbServer, device: Device, dump: Dump, *, strict: bool
) -> None:
    fake.answer(PM, PM_LIST)
    script(fake, ("stdout", LINES))
    either = Package(SHARED_A, NFC, strict=strict) | Tag("x")
    expected = [
        ("shared", SHARED_A, (SHARED_A, SHARED_B), "ambiguous"),
        ("nfc", NFC, (NFC,), "ambiguous"),
    ]
    assert owned(dump(device, either)) == (expected if not strict else expected[1:])
    script(fake, ("stdout", LINES))
    both = Package(ALONE, SHARED_A, strict=strict) & Tag("T")
    kept = owned(dump(device, both))
    assert [k[0] for k in kept] == (["alone"] if strict else ["alone", "shared"])
    script(fake, ("stdout", LINES))
    negated = Not(Package(ALONE, SHARED_A, strict=strict))
    kept = owned(dump(device, negated))
    assert [k[0] for k in kept] == (
        ["shared", "settings", "nfc", "root"] if strict else ["settings", "nfc", "root"]
    )
    assert kept[-1] == ("root", None, (), "unknown")


@pytest.mark.parametrize("strict", [False, True])
def test_a_strict_term_leaves_the_lines_of_a_crash_report_alone(
    fake: FakeAdbServer, device: Device, dump: Dump, *, strict: bool
) -> None:
    fake.answer(PM, PM_LIST)
    head = f"Process: {SHARED_A}, PID: 600"
    report = [
        line(1, "FATAL EXCEPTION: main", 10146, tag="AndroidRuntime", pid=600),
        line(1, head, 10146, tag="AndroidRuntime", pid=600),
        line(1, "java.lang.Error: x", 10146, tag="AndroidRuntime", pid=600),
    ]
    script(fake, ("stdout", wire(*[r.replace(" I ", " E ") for r in report])))
    where = Crash(report=True) | Package(SHARED_A, strict=strict)
    found = owned(dump(device, where))
    assert [f[0] for f in found] == [
        "FATAL EXCEPTION: main",
        head,
        "java.lang.Error: x",
    ]
    assert {f[1:] for f in found} == {(SHARED_A, (SHARED_A, SHARED_B), "ambiguous")}


def test_snapshots_take_strict_too(fake: FakeAdbServer, device: Device) -> None:
    fake.answer(PM, PM_LIST)
    script(fake, ("stdout", LINES))
    where = Package(ALONE, SHARED_A, strict=True)
    result = device.snapshot(where)
    assert owned(list(result.entries)) == [("alone", ALONE, (ALONE,), "listed")]
    script(fake, ("stdout", LINES))
    result = asyncio.run(device.asnapshot(where))
    assert owned(list(result.entries)) == [("alone", ALONE, (ALONE,), "listed")]
