"""The annotations of the public API resolve at run time with typing.get_type_hints."""

from __future__ import annotations

import inspect
import typing
from typing import Any

import logprobe

# Methods that are part of the public API although their names start with "_":
# the protocols a user calls through syntax (iteration, with, calls, comparisons
# and the condition operators).
_DUNDERS = frozenset(
    {
        "__init__",
        "__call__",
        "__iter__",
        "__next__",
        "__aiter__",
        "__anext__",
        "__enter__",
        "__exit__",
        "__aenter__",
        "__aexit__",
        "__eq__",
        "__ne__",
        "__lt__",
        "__le__",
        "__gt__",
        "__ge__",
        "__and__",
        "__or__",
        "__invert__",
    }
)

# Device.astream returns an AsyncLogStream, a name that logprobe._device does not
# import at run time (it would import asyncio with logprobe); it is passed in.
_NEEDS_LOCALNS = frozenset({"Device.astream"})


def _public_callables() -> list[tuple[str, Any]]:
    """Every public function, class and method of ``logprobe.__all__``.

    Methods are looked up through the class's MRO, so inherited ones are
    included (from logprobe's own classes, not from ``object`` or the standard
    library). For a name bound to an object that is not a class or a function
    (such as ``Level``), the methods of its type are taken.
    """
    found: list[tuple[str, Any]] = []
    for name in sorted(logprobe.__all__):
        obj = getattr(logprobe, name)
        if inspect.isfunction(obj):
            found.append((name, obj))
            continue
        cls = obj if inspect.isclass(obj) else type(obj)
        if cls is obj:
            found.append((name, cls))
        seen: set[str] = set()
        for base in cls.__mro__:
            if not base.__module__.startswith("logprobe"):
                continue
            for attr, member in vars(base).items():
                if attr in seen or (attr.startswith("_") and attr not in _DUNDERS):
                    continue
                seen.add(attr)
                target = member.fget if isinstance(member, property) else member
                target = getattr(target, "__func__", target)
                if inspect.isfunction(target):
                    found.append((f"{name}.{attr}", target))
    return found


def test_public_annotations_resolve() -> None:
    failures: list[str] = []
    for label, target in _public_callables():
        if label in _NEEDS_LOCALNS:
            continue
        try:
            typing.get_type_hints(target)
        except Exception as error:  # noqa: BLE001  (collected and reported below)
            failures.append(f"{label}: {type(error).__name__}: {error}")
    assert failures == []


def test_the_public_api_has_many_annotated_callables() -> None:
    """The walk above finds the API (a guard against it finding nothing)."""
    labels = {label for label, _ in _public_callables()}
    assert {"stream", "astream", "parse_lines", "export_logs"} <= labels
    assert {"Device.dump", "LogStream.items", "AsyncLogStream.items"} <= labels
    assert {"Level.__ge__", "And.conditions", "Tag.__and__"} <= labels
    assert "Device.astream" in labels


def test_device_astream_resolves_with_its_return_type_passed_in() -> None:
    hints = typing.get_type_hints(
        logprobe.Device.astream, localns={"AsyncLogStream": logprobe.AsyncLogStream}
    )
    assert hints["return"] is logprobe.AsyncLogStream


def test_device_shell_returns_the_public_shell_result() -> None:
    """The return type of Device.shell is importable from logprobe."""
    hints = typing.get_type_hints(logprobe.Device.shell)
    assert hints["return"] is logprobe.ShellResult
    assert typing.get_type_hints(logprobe.ShellResult) == {
        "exit_status": int | None,
        "stdout": bytes,
        "stderr": bytes,
    }
