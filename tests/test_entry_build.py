"""`device_entry` gives what the constructor of `LogEntry` gives."""

from __future__ import annotations

import copy
import dataclasses
import gc
import pickle
import sys
import threading
import time
import weakref
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pytest

from logprobe import LogEntry
from logprobe._parse.build import _Draft, device_entry

WHEN = datetime(2026, 12, 14, 3, 50, 59, 89552, tzinfo=UTC)
ARGUMENTS: list[tuple[Any, ...]] = [
    (WHEN, 1, 2, "I", "tag", "message", "raw", 1000, "1000", "emulator-5554"),
    (WHEN, 0, 0, "V", "", "", "", None, None, None),
    (
        WHEN.astimezone(timezone(-timedelta(hours=3, minutes=30))),
        9_999_999,
        1,
        "F",
        "タグ",
        "\ud83d\x00\u2028",
        "x" * 70_000,
        None,
        "oem_x",
        "127.0.0.1:5555",
    ),
]


@pytest.fixture(params=ARGUMENTS, ids=["usual", "empty", "odd"])
def pair(request):
    return device_entry(*request.param), LogEntry(*request.param)


def test_every_field_is_the_same_object_or_equal(pair):
    made, usual = pair
    for field in dataclasses.fields(LogEntry):  # a new field fails here
        value = getattr(made, field.name)
        assert type(value) is type(getattr(usual, field.name)), field.name
        assert value == getattr(usual, field.name), field.name


def test_the_draft_has_exactly_the_slots_of_the_entry():
    """A field that is added to `LogEntry` has to be added to the draft."""
    names = [field.name for field in dataclasses.fields(LogEntry)]
    draft = _Draft(*ARGUMENTS[0])
    assert list(_Draft.__slots__) == names
    assert [name for name in names if hasattr(draft, name)] == names
    assert not hasattr(draft, "__dict__")


def test_type(pair):
    made, _usual = pair
    assert type(made) is LogEntry
    assert made.__class__ is LogEntry
    assert isinstance(made, LogEntry)
    match made:
        case LogEntry(logged_at=when):
            assert when is made.logged_at
        case _:
            pytest.fail("no match")


def test_compare_hash_and_text(pair):
    made, usual = pair
    assert made == usual
    assert usual == made
    assert hash(made) == hash(usual)
    assert {made, usual} == {usual}
    assert repr(made) == repr(usual)
    assert made != dataclasses.replace(usual, pid=77)


def test_copies(pair):
    made, usual = pair
    for other in (
        copy.copy(made),
        copy.deepcopy(made),
        dataclasses.replace(made),
        *(
            pickle.loads(pickle.dumps(made, protocol))  # noqa: S301
            for protocol in range(2, pickle.HIGHEST_PROTOCOL + 1)
        ),
    ):
        assert type(other) is LogEntry
        assert other == usual
    assert dataclasses.replace(made, pid=5) == dataclasses.replace(usual, pid=5)
    assert dataclasses.asdict(made) == dataclasses.asdict(usual)
    assert dataclasses.astuple(made) == dataclasses.astuple(usual)
    if usual.message.isprintable():
        assert made.to_json() == usual.to_json()
    assert made.to_dict() == usual.to_dict()


def test_frozen(pair):
    made, _usual = pair
    for field in dataclasses.fields(LogEntry):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(made, field.name, None)
        with pytest.raises(dataclasses.FrozenInstanceError):
            delattr(made, field.name)
    # Only the frozen __setattr__ is asked for a name that is no field. What it
    # raises for one differs between Python versions, so compare the two.
    raised = []
    for entry in pair:
        with pytest.raises((AttributeError, TypeError)) as caught:
            entry.another = 1
        raised.append(caught.type)
    assert raised[0] is raised[1]


def test_memory(pair):
    made, usual = pair
    assert sys.getsizeof(made) == sys.getsizeof(usual)
    assert gc.is_tracked(made) == gc.is_tracked(usual)
    with pytest.raises(TypeError):
        weakref.ref(made)
    with pytest.raises(TypeError):
        weakref.ref(usual)


def test_an_entry_gives_its_values_free():
    """The object is destroyed as a `LogEntry`, and with it what it held."""

    class Text(str):  # can be referred to weakly; a str cannot
        __slots__ = ("__weakref__",)

    text = Text("message")
    gone = weakref.ref(text)
    made = device_entry(WHEN, 1, 2, "I", "tag", text, "raw", None, None, None)
    del text
    assert gone() is not None
    del made
    gc.collect()
    assert gone() is None


def test_a_subclass_still_works():
    class Special(LogEntry):
        __slots__ = ()

    entry = Special(*ARGUMENTS[0])
    assert (type(entry), entry.pid) == (Special, 1)
    assert dataclasses.astuple(entry) == dataclasses.astuple(
        device_entry(*ARGUMENTS[0])
    )


def test_many_threads_at_once():
    """Entries made by several threads at the same time are whole."""
    expected = [
        LogEntry(WHEN, n, n, "I", "t", "m", "r", n, None, "s") for n in range(500)
    ]
    wrong = []
    start = threading.Barrier(4)

    def make():
        start.wait(10)
        for _ in range(10):
            made = [
                device_entry(WHEN, n, n, "I", "t", "m", "r", n, None, "s")
                for n in range(500)
            ]
            if made != expected or any(type(each) is not LogEntry for each in made):
                wrong.append(made)

    threads = [threading.Thread(target=make) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not any(thread.is_alive() for thread in threads)
    assert wrong == []


def test_it_is_faster_than_the_constructor():
    """The only reason for the draft. Where this fails, `device_entry` should be
    the constructor: a Python without the interpreter lock, for example, could have
    to stop its other threads to change a class."""

    def cost(make):
        start = time.thread_time()
        for _ in range(100_000):
            make(*ARGUMENTS[0])
        return time.thread_time() - start

    turns = [(cost(device_entry), cost(LogEntry)) for _ in range(5)]
    assert min(made for made, _ in turns) < min(usual for _, usual in turns), turns
