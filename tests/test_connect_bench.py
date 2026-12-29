"""Tests for the benchmark of import time, connecting and size."""

from __future__ import annotations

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
    package = str(Path(logprobe.__file__).resolve().parent)
    assert {r["logprobe"] for r in records} == {package}


def test_a_version_without_aopen_skips_that_row(monkeypatch, capsys):
    monkeypatch.delattr(logprobe.Device, "aopen")
    skipped, *others = records_of(capsys, "aopen", "size")
    assert (skipped["row"], skipped["available"]) == ("aopen", False)
    assert {r["row"] for r in others} == {"size"}
    assert connect_bench.main(["aopen"]) == 0
    assert "not in this version" in capsys.readouterr().out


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
    # A name that the console encoding of Windows may not have.
    package = tmp_path / "\u674e" / "src" / "logprobe"
    shutil.copytree(
        Path(logprobe.__file__).parent,
        package,
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    shutil.copy(ROOT / "pyproject.toml", package.parent.parent)
    command = [sys.executable, "-m", "bench.connect_bench", "import", "size"]
    environment = {
        **os.environ,
        "PYTHONPATH": str(package.parent),
        "PYTHONIOENCODING": "cp1252",
    }

    def output(*args: str) -> str:
        return subprocess.run(
            [*command, "--repeat", "1", *args],
            cwd=ROOT,
            env=environment,
            stdout=subprocess.PIPE,
            encoding="cp1252",
            check=True,
        ).stdout

    assert "\\u674e" in output().splitlines()[0]
    records = [json.loads(line) for line in output("--json").splitlines()]
    assert {r["row"] for r in records} == {"import", "size"}
    assert {r["logprobe"] for r in records} == {str(package.resolve())}


def test_the_size_row_counts_the_imported_package(monkeypatch, capsys):
    monkeypatch.setattr(connect_bench, "_requirements", lambda _package: [])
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
    assert len(records) == 2
    assert records[-1]["files"] == len(sources)


def install(site: Path, name: str, record: list[str] | None) -> None:
    """Write the metadata of a distribution that lists the files ``record``."""
    metadata = site / f"{name.replace('-', '_')}-1.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {name}\n")
    if record is not None:
        (metadata / "RECORD").write_text("".join(f"{file},,\n" for file in record))


def test_the_size_row_counts_dependencies(monkeypatch, capsys, tmp_path):
    (tmp_path / "shared").mkdir()
    for file, size in (("shared/both.py", 10), ("shared/one.py", 5), ("one.txt", 99)):
        (tmp_path / file).write_bytes(b"#" * size)
    install(tmp_path, "bench-one", ["shared/both.py", "shared/one.py", "one.txt"])
    install(tmp_path, "bench-two", ["shared/both.py"])
    install(tmp_path, "bench-unlisted", None)
    monkeypatch.syspath_prepend(tmp_path)
    monkeypatch.setattr(
        connect_bench,
        "_requirements",
        lambda _package: [
            "bench-one>=1",
            "Bench_One",
            "bench.two",
            "bench-unlisted",
            "bench-missing",
            "left-out; extra == 'x'",
        ],
    )
    own, one, two, unlisted, missing, total = records_of(capsys, "size")
    assert (one["label"], one["files"], one["bytes"]) == ("bench-one", 2, 15)
    assert (two["label"], two["files"], two["bytes"]) == ("bench-two", 1, 10)
    for record, label in ((unlisted, "bench-unlisted"), (missing, "bench-missing")):
        assert record["label"] == label
        assert record["counted"] is False
        assert "files" not in record
    # The file that both list counts once.
    assert total["files"] == own["files"] + 2
    assert total["bytes"] == own["bytes"] + 15
    assert total["not_counted"] == 2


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
