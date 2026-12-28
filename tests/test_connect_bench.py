"""Tests for the benchmark of import time, connecting and size."""

from __future__ import annotations

import importlib.metadata
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import logprobe
from bench import connect_bench, fake_adb
from bench.fake_adb import FakeAdbProcess

ROOT = Path(__file__).resolve().parent.parent


def records_of(capsys, *args: str) -> list[dict]:
    assert connect_bench.main([*args, "--json"]) == 0
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_the_fake_server_lists_as_many_devices_as_asked():
    with FakeAdbProcess("dense", 0, serial="s", devices=20) as srv:
        infos = logprobe.devices(adb_server=srv.address)
        device = logprobe.Device("s", adb_server=srv.address)
    assert [info.serial for info in infos] == ["s", *(f"s-{n}" for n in range(2, 21))]
    assert {info.state for info in infos} == {"device"}
    assert [info.transport_id for info in infos] == [str(n) for n in range(1, 21)]
    assert device.serial == "s"


def test_the_fake_server_lists_as_many_devices_as_a_reply_holds():
    with FakeAdbProcess("dense", 0, serial="s", devices=700) as srv:
        assert len(logprobe.devices(adb_server=srv.address)) == 700


@pytest.mark.parametrize(
    ("count", "message"), [(0, "at least 1"), (1000, "longer than 65535 bytes")]
)
def test_the_fake_server_refuses_a_bad_number_of_devices(count, message, capsys):
    with pytest.raises(SystemExit) as info:
        fake_adb._main(["--lines", "0", "--devices", str(count)])
    assert info.value.code == 2
    out, err = capsys.readouterr()
    assert out == ""  # no port was announced
    assert message in err


def test_the_call_rows_time_each_variant(capsys):
    records = records_of(
        capsys, "devices", "device", "aopen", "--repeat", "2", "--calls", "3"
    )
    assert [(r["row"], r["label"]) for r in records] == [
        (row, label)
        for row in ("devices", "device", "aopen")
        for label in ("1 device", "20 devices")
        for _ in range(2)
    ]
    assert all(r["calls"] == 3 and r["us_per_call"] > 0 for r in records)


def test_the_import_row_reports_time_modules_and_memory(capsys):
    records = records_of(capsys, "import", "--repeat", "2")
    assert len(records) == 2
    assert all(r["import_us"] > 0 and r["modules"] > 0 for r in records)
    package = str(Path(logprobe.__file__).resolve().parent)
    assert {r["logprobe"] for r in records} == {package}
    if Path("/proc/self/statm").exists():
        for r in records:
            assert r["rss_before_kib"] > 0
            assert r["rss_after_kib"] > 0
            assert r["rss_growth_kib"] == r["rss_after_kib"] - r["rss_before_kib"]


def test_the_import_processes_use_a_byte_code_cache_of_the_row(monkeypatch, capsys):
    monkeypatch.setenv("PYTHONDONTWRITEBYTECODE", "1")
    real = subprocess.run
    seen = []

    def spy(command, **kwargs):
        done = real(command, **kwargs)
        environment = kwargs["env"]
        assert "PYTHONDONTWRITEBYTECODE" not in environment
        cache = Path(environment["PYTHONPYCACHEPREFIX"])
        seen.append((cache, any(cache.rglob("_device.*.pyc"))))
        return done

    monkeypatch.setattr(connect_bench.subprocess, "run", spy)
    records_of(capsys, "import", "--repeat", "2")
    assert len(seen) == connect_bench.IMPORT_DISCARDED + 2
    assert all(written for _cache, written in seen)
    (cache,) = {cache for cache, _written in seen}
    assert not cache.exists()


def test_a_source_tree_chosen_by_pythonpath_is_the_one_measured(tmp_path):
    package = tmp_path / "src" / "logprobe"
    shutil.copytree(
        Path(logprobe.__file__).parent,
        package,
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    shutil.copy(ROOT / "pyproject.toml", tmp_path)
    command = [sys.executable, "-m", "bench.connect_bench", "import", "size"]
    done = subprocess.run(
        [*command, "--repeat", "1", "--json"],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(package.parent)},
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    )
    records = [json.loads(line) for line in done.stdout.splitlines()]
    assert {r["row"] for r in records} == {"import", "size"}
    assert {r["logprobe"] for r in records} == {str(package.resolve())}


def test_the_size_row_counts_the_imported_package(capsys):
    records = records_of(capsys, "size")
    package = Path(logprobe.__file__).parent
    sources = [*package.rglob("*.py"), *package.rglob("py.typed")]
    assert records[0] == {
        "row": "size",
        "label": "logprobe",
        "files": len(sources),
        "bytes": sum(path.stat().st_size for path in sources),
        "logprobe": str(package.resolve()),
    }
    assert records[-1]["label"] == "total"
    assert records[-1]["files"] == sum(r.get("files", 0) for r in records[:-1])


def test_the_size_row_counts_dependencies_and_names_missing_ones(monkeypatch, capsys):
    monkeypatch.setattr(
        connect_bench,
        "_requirements",
        lambda _package: [
            "pytest>=9",
            "PyTest",
            "No_Such.Distribution",
            "left-out; extra == 'x'",
            "also-left-out; python_version >= '3'",
        ],
    )
    records = records_of(capsys, "size")
    assert [r["label"] for r in records] == [
        "logprobe",
        "pytest",
        "no-such-distribution",
        "total",
    ]
    listed = importlib.metadata.distribution("pytest").files or []
    sources = [f for f in listed if f.suffix == ".py" or f.name == "py.typed"]
    assert records[1]["files"] == len(sources) > 0
    assert records[2]["installed"] is False


def test_the_text_output_has_one_line_per_variant(capsys):
    args = ["devices", "size", "--repeat", "2", "--calls", "2"]
    assert connect_bench.main(args) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("logprobe connect benchmark; Python ")
    assert [line.split()[0] for line in lines[1:3]] == ["devices", "devices"]
    assert all("us/call median (min..max)" in line for line in lines[1:3])
    assert all(line.endswith("2 run(s)") for line in lines[1:3])
    assert " source files, " in lines[3]


def test_ctrl_c_ends_the_run_with_status_130(monkeypatch):
    def interrupted(_args):
        raise KeyboardInterrupt

    monkeypatch.setitem(connect_bench.ROW_FUNCTIONS, "size", interrupted)
    assert connect_bench.main(["size"]) == 130
