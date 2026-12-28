"""Benchmark rows for importing logprobe, connecting and the installed size.

Run from the repository root, inside the project's environment::

    uv run python -m bench.connect_bench                      # every row
    uv run python -m bench.connect_bench import size          # chosen rows
    uv run python -m bench.connect_bench devices --repeat 3 --json

Rows:

``import``
    ``import logprobe`` in a fresh interpreter process per run, timed inside
    that process, with the number of modules the import loaded and, on Linux,
    the resident memory before and after it. The first 3 processes are
    discarded.
``devices``
    ``logprobe.devices(adb_server=...)`` against the fake adb server (its own
    process) that lists 1 device and 20 devices.
``device``
    ``logprobe.Device(serial, adb_server=...)`` against the same.
``aopen``
    ``await logprobe.Device.aopen(serial, adb_server=...)``, all runs inside
    one event loop.
``size``
    Files and bytes (``*.py`` and ``py.typed``) of the imported logprobe
    package and of each of its installed dependencies.

Starting an adb server is not measured: logprobe starts one only at the default
address, 127.0.0.1:5037, which the benchmark leaves alone.

The rows use logprobe's public API only, and logprobe is imported as the
interpreter finds it, so another source tree can be measured with
``PYTHONPATH``.

Each timed row prints one line per variant: the median of ``--repeat`` runs and
the range. ``--json`` prints one JSON object per run instead (``size``: one per
package and one for the total).
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata
import importlib.util
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import time
import tomllib
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final

import logprobe
from bench.fake_adb import DEFAULT_SERIAL, FakeAdbProcess

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

#: Processes of the import row, after `IMPORT_DISCARDED` discarded ones.
DEFAULT_IMPORT_REPEAT: Final = 50
IMPORT_DISCARDED: Final = 3
#: Runs of the other timed rows.
DEFAULT_REPEAT: Final = 5
#: Calls per run.
DEFAULT_CALLS: Final = 1_000
#: Calls made before the first timed run of a variant.
WARMUP_CALLS: Final = 10
#: How many devices the fake server lists, one variant each.
DEVICE_COUNTS: Final = (1, 20)

# Run with ``python -c``. It imports nothing but the built-in ``sys`` and
# ``time`` before logprobe, so that the import pays for all it needs.
_IMPORT_PROBE: Final = """\
import sys
import time


def resident_pages():
    try:
        with open("/proc/self/statm", "rb") as file:
            return int(file.read().split()[1])
    except OSError:
        return -1


pages_before = resident_pages()
modules_before = len(sys.modules)
start = time.perf_counter_ns()
import logprobe
elapsed = time.perf_counter_ns() - start
modules = len(sys.modules) - modules_before
print(elapsed, modules, pages_before, resident_pages())
"""

type Record = dict[str, Any]


def _page_kib() -> int:
    """The size of a memory page in KiB (asked only where /proc was read)."""
    return os.sysconf("SC_PAGE_SIZE") // 1024


def _import_once() -> Record:
    done = subprocess.run(
        [sys.executable, "-c", _IMPORT_PROBE],
        stdout=subprocess.PIPE,  # stderr is inherited: a failure shows its traceback
        text=True,
        check=True,
    )
    elapsed, modules, before, after = map(int, done.stdout.split())
    record: Record = {
        "row": "import",
        "label": "fresh interpreter",
        "import_us": elapsed / 1000,
        "modules": modules,
    }
    if before >= 0 and after >= 0:
        page = _page_kib()
        record["rss_before_kib"] = before * page
        record["rss_after_kib"] = after * page
        record["rss_growth_kib"] = (after - before) * page
    return record


def row_import(args: argparse.Namespace) -> list[Record]:
    """``import logprobe`` in one fresh process per run."""
    for _ in range(IMPORT_DISCARDED):
        _import_once()
    return [_import_once() for _ in range(args.repeat or DEFAULT_IMPORT_REPEAT)]


def _call_record(row: str, count: int, calls: int, seconds: float) -> Record:
    return {
        "row": row,
        "label": f"{count} device{'' if count == 1 else 's'}",
        "calls": calls,
        "seconds": seconds,
        "us_per_call": seconds / calls * 1e6,
    }


def _timed_runs(
    row: str, count: int, args: argparse.Namespace, call: Callable[[], object]
) -> list[Record]:
    for _ in range(min(args.calls, WARMUP_CALLS)):
        call()
    records = []
    for _ in range(args.repeat or DEFAULT_REPEAT):
        start = time.perf_counter()
        for _ in range(args.calls):
            call()
        seconds = time.perf_counter() - start
        records.append(_call_record(row, count, args.calls, seconds))
    return records


async def _aopen_runs(
    count: int, args: argparse.Namespace, address: str
) -> list[Record]:
    for _ in range(min(args.calls, WARMUP_CALLS)):
        await logprobe.Device.aopen(DEFAULT_SERIAL, adb_server=address)
    records = []
    for _ in range(args.repeat or DEFAULT_REPEAT):
        start = time.perf_counter()
        for _ in range(args.calls):
            await logprobe.Device.aopen(DEFAULT_SERIAL, adb_server=address)
        seconds = time.perf_counter() - start
        records.append(_call_record("aopen", count, args.calls, seconds))
    return records


def _server(count: int) -> FakeAdbProcess:
    """A fake server that lists ``count`` devices and has no log lines."""
    return FakeAdbProcess("live", 0, devices=count)


def row_devices(args: argparse.Namespace) -> list[Record]:
    """``logprobe.devices()``."""
    records: list[Record] = []
    for count in DEVICE_COUNTS:
        with _server(count) as srv:
            address = srv.address
            listed = len(logprobe.devices(adb_server=address))
            if listed != count:
                msg = f"the fake adb server listed {listed} devices, not {count}"
                raise RuntimeError(msg)
            records += _timed_runs(
                "devices",
                count,
                args,
                lambda address=address: logprobe.devices(adb_server=address),
            )
    return records


def row_device(args: argparse.Namespace) -> list[Record]:
    """``logprobe.Device(serial)``."""
    records: list[Record] = []
    for count in DEVICE_COUNTS:
        with _server(count) as srv:
            address = srv.address
            records += _timed_runs(
                "device",
                count,
                args,
                lambda address=address: logprobe.Device(
                    DEFAULT_SERIAL, adb_server=address
                ),
            )
    return records


def row_aopen(args: argparse.Namespace) -> list[Record]:
    """``await logprobe.Device.aopen(serial)`` in one event loop."""
    records: list[Record] = []
    for count in DEVICE_COUNTS:
        with _server(count) as srv:
            records += asyncio.run(_aopen_runs(count, args, srv.address))
    return records


def _source_files(directory: Path) -> list[Path]:
    return [*directory.rglob("*.py"), *directory.rglob("py.typed")]


def _size_record(label: str, files: Sequence[Path]) -> Record:
    return {
        "row": "size",
        "label": label,
        "files": len(files),
        "bytes": sum(path.stat().st_size for path in files),
    }


def _requirements(package: Path) -> list[str]:
    """The requirement strings of the logprobe that is imported.

    A source tree (``src/logprobe`` below a ``pyproject.toml`` of logprobe)
    declares them there; an installed package in its metadata.
    """
    pyproject = package.parent.parent / "pyproject.toml"
    if pyproject.is_file():
        project = tomllib.loads(pyproject.read_text(encoding="utf-8"))["project"]
        if project["name"] == "logprobe":
            return list(project.get("dependencies", []))
    return importlib.metadata.requires("logprobe") or []


def _dependency_names(requirements: Sequence[str]) -> list[str]:
    """The names of the requirements, those of optional extras left out."""
    names = []
    for requirement in requirements:
        name = re.match(r"\s*([A-Za-z0-9._-]+)", requirement)
        marker = requirement.partition(";")[2]
        if name and not re.search(r"\bextra\s*==", marker):
            names.append(name[1])
    return names


def _normalized(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _dependency_files(name: str) -> list[Path] | None:
    """The source files of an installed distribution, or None if not installed."""
    wanted = _normalized(name)
    modules = [
        module
        for module, owners in importlib.metadata.packages_distributions().items()
        if wanted in {_normalized(owner) for owner in owners}
    ]
    files: set[Path] = set()
    for module in modules:
        spec = importlib.util.find_spec(module)
        if spec is None:
            continue
        if spec.submodule_search_locations is not None:
            for location in spec.submodule_search_locations:
                files.update(_source_files(Path(location)))
        elif spec.origin is not None and spec.origin.endswith(".py"):
            files.add(Path(spec.origin))
    return sorted(files) if files else None


def row_size(args: argparse.Namespace) -> list[Record]:  # noqa: ARG001
    """Files and bytes of logprobe and of its installed dependencies."""
    package = Path(logprobe.__file__).resolve().parent
    records = [_size_record("logprobe", _source_files(package))]
    for name in _dependency_names(_requirements(package)):
        files = _dependency_files(name)
        if files is None:
            records.append({"row": "size", "label": name, "installed": False})
        else:
            records.append(_size_record(name, files))
    total: Record = {"row": "size", "label": "total"}
    for key in ("files", "bytes"):
        total[key] = sum(int(record.get(key, 0)) for record in records)
    return [*records, total]


ROW_FUNCTIONS: Final[dict[str, Callable[[argparse.Namespace], list[Record]]]] = {
    "import": row_import,
    "devices": row_devices,
    "device": row_device,
    "aopen": row_aopen,
    "size": row_size,
}


# -- report ----------------------------------------------------------------------


def environment_line() -> str:
    """Describe where the numbers come from, and which logprobe is measured."""
    getter = getattr(os, "getloadavg", None)
    load = "n/a" if getter is None else ", ".join(f"{v:.2f}" for v in getter())
    return (
        f"logprobe connect benchmark; Python {platform.python_version()}"
        f" ({platform.python_implementation()}); {platform.platform()};"
        f" {os.cpu_count()} logical CPUs; load average {load};"
        f" logprobe from {Path(logprobe.__file__).parent}"
    )


def _spread(records: Sequence[Record], key: str, digits: int = 0) -> str:
    values = [record[key] for record in records]
    return (
        f"{statistics.median(values):,.{digits}f}"
        f" ({min(values):,.{digits}f}..{max(values):,.{digits}f})"
    )


def format_group(records: Sequence[Record]) -> str:
    """Summarise the runs of one variant of one row as a line of text."""
    first = records[0]
    head = f"{first['row']:<12} {first['label']:<28}"
    if first["row"] == "size":
        if first.get("installed") is False:
            return f"{head} not installed"
        return f"{head} {first['files']:,} files, {first['bytes']:,} bytes"
    if first["row"] == "import":
        text = (
            f"{head} us median (min..max) {_spread(records, 'import_us')};"
            f" modules {_spread(records, 'modules')}"
        )
        if "rss_growth_kib" in first:
            text += "; " + "; ".join(
                f"{name} KiB {_spread(records, key)}"
                for name, key in (
                    ("RSS before", "rss_before_kib"),
                    ("RSS after", "rss_after_kib"),
                    ("RSS growth", "rss_growth_kib"),
                )
            )
    else:
        text = f"{head} us/call median (min..max) {_spread(records, 'us_per_call', 1)}"
    return f"{text}; {len(records)} run(s)"


def print_records(records: Sequence[Record]) -> None:
    """Print the records grouped by row and variant, in the order they came."""
    groups: dict[tuple[str, str], list[Record]] = {}
    for record in records:
        groups.setdefault((record["row"], record["label"]), []).append(record)
    for group in groups.values():
        print(format_group(group))


# -- entry point -----------------------------------------------------------------


def _positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        msg = f"must be at least 1, got {value}"
        raise argparse.ArgumentTypeError(msg)
    return value


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    """Parse the command line (see the module docs)."""
    parser = argparse.ArgumentParser(
        prog="python -m bench.connect_bench",
        description="Benchmark rows for import time, connecting and size.",
    )
    parser.add_argument(
        "rows",
        nargs="*",
        metavar="ROW",
        choices=tuple(ROW_FUNCTIONS),
        help=f"rows to run (default: {' '.join(ROW_FUNCTIONS)})",
    )
    parser.add_argument(
        "--repeat",
        type=_positive_int,
        help=f"runs per variant (default: {DEFAULT_IMPORT_REPEAT} for import,"
        f" {DEFAULT_REPEAT} for the other timed rows)",
    )
    parser.add_argument(
        "--calls",
        type=_positive_int,
        default=DEFAULT_CALLS,
        help="calls per run of devices, device and aopen (default: %(default)s)",
    )
    parser.add_argument("--json", action="store_true", help="one JSON object per run")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """Entry point; returns the process exit status."""
    args = parse_args(argv)
    if not args.json:
        print(environment_line())
    try:
        for name in args.rows or list(ROW_FUNCTIONS):
            records = ROW_FUNCTIONS[name](args)
            if args.json:
                for record in records:
                    print(json.dumps(record))
            else:
                print_records(records)
            sys.stdout.flush()
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
