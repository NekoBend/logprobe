"""Benchmark rows for importing logprobe, connecting and the size of its source.

Run from the repository root, inside the project's environment::

    uv run python -m bench.connect_bench                      # every row
    uv run python -m bench.connect_bench import size          # chosen rows
    uv run python -m bench.connect_bench devices --repeat 3 --json

Rows:

``import``
    ``import logprobe`` in a fresh interpreter process per run, timed inside
    that process, with the number of modules the import loaded and, on Linux,
    the resident memory of the process before and after it (an estimate from
    ``/proc/self/statm``). The first 3 processes are discarded. The processes
    get a byte code cache of their own (``PYTHONPYCACHEPREFIX``, a temporary
    folder removed after the row; ``PYTHONDONTWRITEBYTECODE`` is not passed
    on), so the discarded ones fill it and every timed one uses it, for a
    read-only source tree too.
``devices``
    ``logprobe.devices(adb_server=...)`` against the fake adb server (its own
    process) that lists 1 device and 20 devices.
``device``
    ``logprobe.Device(serial, adb_server=...)`` against the same.
``aopen``
    ``await logprobe.Device.aopen(serial, adb_server=...)``, the runs of a
    variant inside one event loop.
``size``
    The source files (``*.py`` and ``py.typed``) of the imported logprobe
    package and of each of its installed dependencies: how many and their
    bytes. This is not the installed footprint: byte code, metadata and other
    files are left out. A dependency is a requirement without a marker, and
    its files are those its distribution lists. The total counts a file that
    two of them list once, and names how many dependencies it leaves out
    because their files are not known.

``devices``, ``device`` and ``aopen`` time warmed-up calls: each variant makes
up to 10 untimed calls first (``devices`` one more, to check the list). The
start of the server and, for ``aopen``, of the variant's one event loop are
outside the timer.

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
import ast
import asyncio
import importlib.metadata
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import tempfile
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
DEFAULT_CALLS: Final = 200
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
print(ascii(logprobe.__path__[0]))
"""

type Record = dict[str, Any]


def _import_once(environment: dict[str, str]) -> Record:
    done = subprocess.run(
        [sys.executable, "-c", _IMPORT_PROBE],
        stdout=subprocess.PIPE,  # stderr is inherited: a failure shows its traceback
        text=True,
        check=True,
        env=environment,
    )
    numbers, package = done.stdout.splitlines()
    elapsed, modules, before, after = map(int, numbers.split())
    record: Record = {
        "row": "import",
        "label": "fresh interpreter",
        "import_us": elapsed / 1000,
        "modules": modules,
        "logprobe": str(Path(ast.literal_eval(package)).resolve()),
    }
    if sys.platform == "linux" and before >= 0 and after >= 0:
        page = os.sysconf("SC_PAGE_SIZE") // 1024
        record["rss_before_kib"] = before * page
        record["rss_after_kib"] = after * page
        record["rss_growth_kib"] = (after - before) * page
    return record


def row_import(args: argparse.Namespace) -> list[Record]:
    """``import logprobe`` in one fresh process per run."""
    with tempfile.TemporaryDirectory(prefix="connect-bench-pyc-") as cache:
        environment = {**os.environ, "PYTHONPYCACHEPREFIX": cache}
        environment.pop("PYTHONDONTWRITEBYTECODE", None)
        for _ in range(IMPORT_DISCARDED):
            _import_once(environment)
        repeat = args.repeat or DEFAULT_IMPORT_REPEAT
        return [_import_once(environment) for _ in range(repeat)]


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
    return FakeAdbProcess("dense", 0, devices=count)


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
    if not hasattr(logprobe.Device, "aopen"):  # an older source tree
        return [{"row": "aopen", "label": "Device.aopen", "available": False}]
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
    """The names of the requirements without a marker, normalized, each once."""
    names: dict[str, None] = {}
    for requirement in requirements:
        name = re.match(r"\s*([A-Za-z0-9._-]+)", requirement)
        if name and ";" not in requirement:
            names[_normalized(name[1])] = None
    return list(names)


def _normalized(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _dependency_files(name: str) -> list[Path] | None:
    """The source files a distribution lists, or None if there is no such list.

    Either the distribution is not installed, or its metadata names no files.
    """
    try:
        listed = importlib.metadata.distribution(name).files
    except importlib.metadata.PackageNotFoundError:
        return None
    if listed is None:
        return None
    paths = (
        Path(str(entry.locate())).resolve()
        for entry in listed
        if entry.suffix == ".py" or entry.name == "py.typed"
    )
    return [path for path in paths if path.is_file()]


def row_size(args: argparse.Namespace) -> list[Record]:  # noqa: ARG001
    """The source files of logprobe and of its installed dependencies."""
    package = Path(logprobe.__file__).resolve().parent
    counted = set(_source_files(package))
    records = [_size_record("logprobe", sorted(counted))]
    unknown = 0
    for name in _dependency_names(_requirements(package)):
        files = _dependency_files(name)
        if files is None:
            records.append({"row": "size", "label": name, "counted": False})
            unknown += 1
        else:
            records.append(_size_record(name, files))
            counted.update(files)
    # A file that two distributions list counts once.
    total = _size_record("total", sorted(counted))
    if unknown:
        total["not_counted"] = unknown
    return [{**record, "logprobe": str(package)} for record in [*records, total]]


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
        f" logprobe from {Path(logprobe.__file__).resolve().parent}"
    )


def _spread(
    records: Sequence[Record], key: str, digits: int = 0, sign: str = ""
) -> str:
    values = [record[key] for record in records]
    form = f"{sign},.{digits}f"
    return (
        f"{statistics.median(values):{form}}"
        f" ({min(values):{form}}..{max(values):{form}})"
    )


def format_group(records: Sequence[Record]) -> str:
    """Summarise the runs of one variant of one row as a line of text."""
    first = records[0]
    head = f"{first['row']:<12} {first['label']:<28}"
    if first.get("available") is False:
        return f"{head} not in this version of logprobe"
    if first["row"] == "size":
        if first.get("counted") is False:
            return f"{head} not counted: not installed, or its files are not listed"
        text = f"{head} {first['files']:,} source files, {first['bytes']:,} bytes"
        if "not_counted" in first:
            text += f" (without {first['not_counted']} not counted)"
        return text
    if first["row"] == "import":
        text = (
            f"{head} us median (min..max) {_spread(records, 'import_us')};"
            f" modules {_spread(records, 'modules')}"
        )
        if "rss_growth_kib" in first:
            text += (
                "; resident memory KiB (estimated)"
                f" before {_spread(records, 'rss_before_kib')},"
                f" after {_spread(records, 'rss_after_kib')},"
                f" growth {_spread(records, 'rss_growth_kib', sign='+')}"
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
        description="Benchmark rows for import time, connecting and source size.",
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
    package = str(Path(logprobe.__file__).resolve().parent)
    if not args.json:
        # The path in it may hold characters that the output encoding lacks.
        print(environment_line().encode("ascii", "backslashreplace").decode())
    try:
        for name in args.rows or list(ROW_FUNCTIONS):
            records = ROW_FUNCTIONS[name](args)
            if args.json:
                for record in records:
                    # Every line names the source tree, whatever its row.
                    print(json.dumps({"logprobe": package, **record}))
            else:
                print_records(records)
            sys.stdout.flush()
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    sys.exit(main())
