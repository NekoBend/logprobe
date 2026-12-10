"""``App``: an app's own lines and the crash and ANR reports written about it.

``App(*names)`` stands for ``Package(*names) | Crash(package=n, report=True)
| Anr(package=n, report=True)`` for each name n. These tests check its own
identity (repr, equality, JSON, pickle, errors) and that it delivers what
that explicit ``Or`` delivers on the recordings in
``tests/fixtures/device/api{24,36}/C07_crash_anr.json``: in the dumps and the
snapshots (blocking and asyncio), the streams (the ``mode`` fixture) and
`select`.

The recorded app, ``com.android.settings``, runs under the system uid 1000,
as system_server does. With the package list naming it under 1000, its
``Package`` part matches every line of that uid; with the list naming it
under an app uid that no recorded line has, only the report parts match.
"""

from __future__ import annotations

import inspect
import io
import logging
import pickle
from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from logprobe import (
    And,
    Anr,
    App,
    Condition,
    Crash,
    Device,
    LogEntry,
    Not,
    Or,
    Package,
    Tag,
    parse_lines,
    select,
)
from logprobe._conditions import MAX_NESTING, report_heads
from tests.fake_adb_server import ShellScript
from tests.stream_packages_support import APP_A, begin, pm_list
from tests.test_crash_report import everything, java_report, merged, native_report
from tests.test_crash_report import wire as wire_of
from tests.test_dump import device as device
from tests.test_dump import dump as dump
from tests.test_dump import script
from tests.test_dump import snap as snap
from tests.test_dump import streams as streams
from tests.test_stream_resume import run, shape, staying

if TYPE_CHECKING:
    from collections.abc import Callable

    from tests.fake_adb_server import FakeAdbServer
    from tests.stream_modes import Mode
    from tests.test_dump import Dump, Snap

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

APP = "com.android.settings"
OTHER = "com.example.other"
PM = "pm list packages -U"
OFFLINE = "has a Package term, but this entry has no serial and no package"
ANR_HEAD = "ANR in com.android.settings (com.android.settings/.Settings)"


def explicit(*names: str, strict: bool = False) -> Or:
    """The condition ``App(*names, strict=strict)`` stands for."""
    terms: list[Condition] = [Package(*names, strict=strict)]
    for name in dict.fromkeys(names):
        terms += [Crash(name, report=True), Anr(name, report=True)]
    return Or(*terms)


def lines_of(level: int) -> list[str]:
    """The recorded ANR and crashes of one API level, in recording order."""
    kinds = ["anr", "native_crash", "java_crash_bad_fragment"]
    if level == 36:
        kinds.insert(2, "java_crash_am_crash")
    found: list[str] = []
    for kind in kinds:
        found.extend(merged(level, kind))
    return found


def reports_of(lines: list[str]) -> list[str]:
    """The raw lines of the recorded reports about the app, in order."""
    entries = everything(lines)
    keep = set(native_report(lines)) | set(java_report(lines))
    anr = [e for e in entries if Anr(APP)(e)]
    headers = {(e.logged_at, e.pid, e.tid, e.level, e.tag) for e in anr}
    return [
        e.raw
        for e in entries
        if e.message in keep or (e.logged_at, e.pid, e.tid, e.level, e.tag) in headers
    ]


def raws(found: list[LogEntry]) -> list[str]:
    return [e.raw for e in found]


# --- the condition itself -------------------------------------------------------------


def test_the_signature() -> None:
    assert str(inspect.signature(App)) == (
        "(*names: 'str', strict: 'bool' = False) -> 'None'"
    )


def test_it_is_the_or_of_its_terms() -> None:
    app = App(APP, OTHER)
    assert isinstance(app, Or)
    assert app.conditions == explicit(APP, OTHER).conditions
    assert app.conditions[0] == Package(APP, OTHER)
    assert App(APP, strict=True).conditions[0] == Package(APP, strict=True)
    assert app.packages() == frozenset({APP, OTHER})
    assert app._package_names() == frozenset({APP, OTHER})
    assert app.fields() == explicit(APP, OTHER).fields()
    assert "ownership" in App(APP, strict=True).fields()
    heads = report_heads(app)
    assert heads is not None
    assert (heads.crash, heads.anr) == (True, True)


def test_repr_equality_and_hash() -> None:
    assert repr(App(APP)) == "App('com.android.settings')"
    assert repr(App("a.b", "c.d")) == "App('a.b', 'c.d')"
    assert repr(App("a.b", strict=True)) == "App('a.b', strict=True)"
    assert repr(App("a.b", strict=False)) == "App('a.b')"
    assert App("a.b", "c.d") == App("c.d", "a.b")
    assert hash(App("a.b", "c.d")) == hash(App("c.d", "a.b"))
    assert App("a.b", "a.b") == App("a.b")
    assert App("a.b", "a.b").conditions == App("a.b").conditions
    assert App("a.b") != App("a.b", strict=True)
    assert App("a.b") != App("c.d")
    assert App("a.b") != explicit("a.b")
    assert explicit("a.b") != App("a.b")
    assert App("a.b") != Package("a.b")


def deepest(start: Condition, wrap: Callable[[Condition], Condition]) -> int:
    """How many times ``wrap`` can be applied to ``start`` before it raises."""
    condition = start
    for count in range(2 * MAX_NESTING):
        try:
            condition = wrap(condition)
        except ValueError:
            return count
    pytest.fail("the nesting limit was never reached")


WRAPS: list[Callable[[Condition], Condition]] = [
    Not,
    lambda c: And(Tag("y"), Not(c)),
    lambda c: Or(Tag("y"), And(Tag("z"), c)),
    lambda c: Not(Or(c, App("q"))),  # an App beside it
]


@pytest.mark.parametrize("wrap", WRAPS)
@pytest.mark.parametrize(
    "build",
    [
        lambda app: app,
        lambda app: app | Tag("x"),
        lambda app: app & Tag("x"),
        lambda app: Or(Tag("x"), And(app, Tag("w"))),
    ],
)
def test_it_nests_as_deep_as_the_or_it_stands_for(
    wrap: Callable[[Condition], Condition],
    build: Callable[[Condition], Condition],
) -> None:
    app, plain = build(App("p.q")), build(explicit("p.q"))
    depth = deepest(app, wrap)
    assert depth == deepest(plain, wrap)
    assert depth < MAX_NESTING  # the loop reached the limit
    # At the limit both are built, compiled and read back from JSON.
    for condition in (app, plain):
        for _ in range(depth):
            condition = wrap(condition)
        assert condition._nesting <= MAX_NESTING
        condition.compile()
        assert Condition.from_json(condition.to_json()) == condition
        with pytest.raises(ValueError, match="nest more than 32 levels"):
            wrap(condition)
        assert app._nesting == plain._nesting


def test_json_too_deep_names_the_path() -> None:
    obj: dict[str, object] = {"app": ["a.b"]}
    for _ in range(MAX_NESTING - 1):
        obj = {"not": obj}
    assert isinstance(Condition.from_json(obj), Not)  # at the limit
    with pytest.raises(ValueError, match=r"^\$: conditions nest more than 32"):
        Condition.from_json({"not": obj})
    # The levels of a JSON document start at its root, so the condition
    # that is one level too deep is the root's.
    with pytest.raises(ValueError, match=r"^\$: conditions nest more than 32"):
        Condition.from_json({"all": [{"tag": ["x"]}, obj]})
    # The same depth written with the Or it stands for fails in the same way.
    plain: dict[str, object] = explicit("a.b").to_json()
    for _ in range(MAX_NESTING - 1):
        plain = {"not": plain}
    assert isinstance(Condition.from_json(plain), Not)
    with pytest.raises(ValueError, match=r"^\$\.not(\.not)*: nested more than 32"):
        Condition.from_json({"not": plain})


def test_operators_keep_it_whole() -> None:
    app = App(APP)
    assert repr(app | Tag("x")) == "(App('com.android.settings') | Tag('x'))"
    assert (app | Tag("x")).conditions == (app, Tag("x"))
    assert Or(app, app).conditions == (app, app)
    assert repr(app & Tag("x")) == "(App('com.android.settings') & Tag('x'))"
    assert isinstance(app & Tag("x"), And)
    assert repr(~app) == "~App('com.android.settings')"
    assert isinstance(~app, Not)


def test_json_and_pickle() -> None:
    assert App("a.b", "c.d").to_json() == {"app": ["a.b", "c.d"]}
    assert App("a.b", strict=True).to_json() == {
        "app": {"names": ["a.b"], "strict": True}
    }
    for condition in (
        App(APP),
        App("a.b", "c.d"),
        App(APP, strict=True),
        App(APP) | Tag("x"),
        ~App(APP) & Tag("x"),
    ):
        assert Condition.from_json(condition.to_json()) == condition
        assert repr(Condition.from_json(condition.to_json())) == repr(condition)
        assert pickle.loads(pickle.dumps(condition)) == condition  # noqa: S301
    assert Condition.from_json({"app": {"names": ["a.b"]}}) == App("a.b")
    assert Condition.from_json({"app": {"names": ["a.b"], "strict": False}}) == App(
        "a.b"
    )
    assert type(Condition.from_json({"app": ["a.b"]})) is App


@pytest.mark.parametrize(
    ("obj", "message"),
    [
        ({"app": []}, r"\$\.app: expected a non-empty list of strings"),
        ({"app": "a.b"}, r"\$\.app: expected a non-empty list of strings"),
        ({"app": [1]}, r"\$\.app\[0\]: expected string, got int"),
        ({"app": ["a:b"]}, r"\$\.app: 'a:b' is not a package name"),
        ({"app": {"names": ["a:b"]}}, r"\$\.app\.names: 'a:b' is not a package"),
        ({"app": {"strict": True}}, r"\$\.app: expected a 'names' key"),
        ({"app": {"names": ["a.b"], "x": 1}}, r"\$\.app\.x: unknown key"),
        ({"app": {"names": ["a.b"], "strict": 1}}, r"\$\.app\.strict: expected true"),
        ({"any": [{"app": ["a b"]}]}, r"\$\.any\[0\]\.app: 'a b' is not a package"),
    ],
)
def test_json_errors(obj: object, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Condition.from_json(obj)


def test_errors_are_those_of_package() -> None:
    with pytest.raises(ValueError, match=r"App\(\) needs at least one value"):
        App()
    with pytest.raises(TypeError, match=r"App\(\) takes str values, not int"):
        App(APP, 1)
    with pytest.raises(TypeError, match="strict must be a bool, not int"):
        App(APP, strict=1)
    for name in ("com.example.app:remote", "not a name", "", "1abc"):
        with pytest.raises(ValueError, match="is not a package name") as raised:
            App(name)
        with pytest.raises(ValueError, match=r"\S") as by_package:
            Package(name)
        assert str(raised.value) == str(by_package.value)


@pytest.mark.parametrize("level", [24, 36])
def test_calling_it_is_calling_the_or(level: int) -> None:
    entries = everything(lines_of(level))
    with_package = [replace(e, package=APP) for e in entries[::3]]
    app, plain = App(APP), explicit(APP)
    for entry in [*entries, *with_package]:
        assert app(entry) == plain(entry)
        assert app.compile()(entry) == plain.compile()(entry)


@pytest.mark.parametrize("level", [24, 36])
@pytest.mark.parametrize("strict", [False, True])
def test_the_package_list_verdicts_are_those_of_the_or(
    level: int, *, strict: bool
) -> None:
    entries = everything(lines_of(level))

    def member(entry: LogEntry, names: frozenset[str]) -> bool | None:
        assert names == frozenset({APP})
        return None if entry.pid % 3 == 0 else entry.pid % 3 == 1

    def ambiguous(entry: LogEntry) -> bool:
        return entry.tid % 2 == 0

    for where in (App(APP, strict=strict), App(APP, strict=strict) | Tag("x")):
        plain = explicit(APP, strict=strict)
        if where != App(APP, strict=strict):
            plain = Or(plain, Tag("x"))
        got = where._compile_membership(member, ambiguous)
        expected = plain._compile_membership(member, ambiguous)
        assert [got(e) for e in entries] == [expected(e) for e in entries]
        negated = (~where)._compile_membership(member, ambiguous)
        assert [negated(e) for e in entries] == [
            None if expected(e) is None else not expected(e) for e in entries
        ]


def test_calling_it_on_an_entry_from_text_warns_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    entries = everything(lines_of(36))
    offline = [replace(e, serial=None) for e in entries]
    app = App(APP)
    with caplog.at_level(logging.WARNING, "logprobe.conditions"):
        found = [e for e in offline if app(e)]
    assert [r.getMessage() for r in caplog.records].count(
        f"{app!r} {OFFLINE} (it was read from a file or text, or built by hand), "
        "so the term is never true for it. Filter by uid with Uid(...) if the "
        "lines carry one."
    ) == 1
    assert len(caplog.records) == 1
    # Only the report heads match: the Package part is never true.
    assert [e.message for e in found] == [
        e.message for e in offline if Crash(APP)(e) or Anr(APP)(e)
    ]


# --- the dumps and the snapshots ------------------------------------------------------


@pytest.mark.parametrize("level", [24, 36])
@pytest.mark.parametrize("strict", [False, True])
@pytest.mark.parametrize("uid", [1000, APP_A], ids=["system-uid", "app-uid"])
def test_a_dump_delivers_what_the_or_delivers(
    fake: FakeAdbServer,
    device: Device,
    dump: Dump,
    level: int,
    *,
    strict: bool,
    uid: int,
) -> None:
    lines = lines_of(level)
    fake.oneoff[PM] = pm_list({APP: uid, OTHER: APP_A + 1})
    script(fake, ("stdout", wire_of(lines)))
    script(fake, ("stdout", wire_of(lines)))

    got = dump(device, App(APP, strict=strict))
    expected = dump(device, explicit(APP, strict=strict))

    assert raws(got) == raws(expected)
    assert [(e.package, e.owners, e.ownership) for e in got] == [
        (e.package, e.owners, e.ownership) for e in expected
    ]
    reports = reports_of(lines)
    if uid == APP_A or strict:
        # No line has the app's uid, or every line of the system uid is
        # ambiguous: only the reports come, whole, and strict drops none.
        assert raws(got) == reports
    else:
        assert set(reports) < set(raws(got))
    if uid == APP_A:
        # The report lines keep the package of their writer: none is watched.
        assert {e.package for e in got} == {None}
    if level == 36:
        assert any(e.message == ANR_HEAD for e in got)


def test_the_app_part_watches_only_its_names(
    fake: FakeAdbServer, device: Device, caplog: pytest.LogCaptureFixture
) -> None:
    fake.oneoff[PM] = pm_list({OTHER: 1000})
    script(fake, ("stdout", wire_of(lines_of(36))))
    with caplog.at_level(logging.INFO):
        got = device.dump(App(APP))
    assert raws(got) == reports_of(lines_of(36))
    assert {e.package for e in got} == {None}
    assert any(f"{APP} is not installed" in r.getMessage() for r in caplog.records)
    assert not any(OTHER in r.getMessage() for r in caplog.records)


def test_a_snapshot_delivers_what_the_or_delivers(
    fake: FakeAdbServer, device: Device, snap: Snap
) -> None:
    lines = lines_of(36)
    fake.oneoff[PM] = pm_list({APP: 1000})
    script(fake, ("stdout", wire_of(lines)))
    script(fake, ("stdout", wire_of(lines)))

    got = snap(device, App(APP) | Tag("nothing"))
    expected = snap(device, explicit(APP) | Tag("nothing"))

    assert raws(list(got.entries)) == raws(list(expected.entries))
    assert (got.complete, got.reports_cut) == (expected.complete, 0)
    assert got.to_dict()["count"] == len(expected.entries)


# --- the streams --------------------------------------------------------------------


@pytest.mark.parametrize("strict", [False, True])
def test_a_stream_delivers_what_the_dump_delivers(
    server: FakeAdbServer, mode: Mode, *, strict: bool
) -> None:
    lines = lines_of(36)
    data = wire_of(lines)
    where = App(APP, strict=strict)
    # What a dump of the same lines delivers, through the explicit Or.
    server.add_device("d")
    server.features["d"] = ["shell_v2"]
    server.oneoff[PM] = pm_list({APP: 1000})
    server.add_sequence(
        "logcat", ShellScript(steps=[("stdout", data)], exit_status=0), serial="d"
    )
    expected = Device("d", adb_server=server.address, start_server=False).dump(
        explicit(APP, strict=strict)
    )
    assert any(e.message == ANR_HEAD for e in expected)

    s = begin(server, mode, where, logcat=staying(("stdout", data)), uids={APP: 1000})
    items, error = run(s, len(expected))

    assert error is None
    assert shape(items) == [e.message for e in expected]
    summary = s.summary.devices[0]
    assert (summary.delivered, summary.reports_cut) == (len(expected), 0)


@pytest.mark.parametrize("level", [24, 36])
@pytest.mark.parametrize("where", [App(APP), explicit(APP)], ids=repr)
def test_a_stream_delivers_the_reports_with_their_writers_package(
    server: FakeAdbServer, mode: Mode, level: int, where: Condition
) -> None:
    lines = lines_of(level)
    expected = reports_of(lines)
    s = begin(
        server,
        mode,
        where,
        logcat=staying(("stdout", wire_of(lines))),
        uids={APP: APP_A},
    )
    items, error = run(s, len(expected))
    assert error is None
    assert [e.raw for e in items if isinstance(e, LogEntry)] == expected
    assert {e.package for e in items if isinstance(e, LogEntry)} == {None}


# --- select ---------------------------------------------------------------------------


def text_entries(lines: list[str]) -> list[LogEntry]:
    """The entries of ``lines`` as `parse_lines` reads them (no serial)."""
    return list(parse_lines(io.StringIO("".join(f"{line}\n" for line in lines))))


@pytest.mark.parametrize("level", [24, 36])
def test_select_on_text_delivers_the_reports_and_warns_once(
    caplog: pytest.LogCaptureFixture, level: int
) -> None:
    lines = lines_of(level)
    entries = text_entries(lines)
    app = App(APP)
    with caplog.at_level(logging.WARNING):
        got = list(select(entries, app))
    assert raws(got) == reports_of(lines)
    assert raws(got) == raws(list(select(entries, explicit(APP))))
    warned = [r for r in caplog.records if OFFLINE in r.getMessage()]
    assert len(warned) == 2  # one for each condition
    assert warned[0].getMessage().startswith(repr(app))


def test_select_on_entries_with_a_package_takes_the_apps_lines() -> None:
    lines = lines_of(36)
    entries = [
        replace(e, serial="emu", package=APP if e.uid == 1000 else None)
        for e in text_entries(lines)
    ]
    got = list(select(entries, App(APP)))
    assert raws(got) == raws(list(select(entries, explicit(APP))))
    own = [e.raw for e in entries if e.package == APP]
    assert set(own) <= set(raws(got))
    assert set(reports_of(lines)) <= set(raws(got))
    assert [e.raw for e in entries if e.raw in set(raws(got))] == raws(got)
    # A report line keeps its own package.
    assert all(e.package in {APP, None} for e in got)


def test_select_with_strict_drops_ambiguous_lines_but_no_report_line() -> None:
    lines = lines_of(36)
    entries = [
        replace(e, serial="emu", package=APP, ownership="ambiguous", owners=(APP,))
        for e in text_entries(lines)
    ]
    assert raws(list(select(entries, App(APP, strict=True)))) == reports_of(lines)
    assert raws(list(select(entries, App(APP)))) == raws(entries)
