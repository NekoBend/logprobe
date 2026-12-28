"""Tests for the benchmark of import time, connecting and size."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

import logprobe
from bench import connect_bench
from bench.fake_adb import FakeAdbProcess


def records_of(capsys, *args: str) -> list[dict]:
    assert connect_bench.main([*args, "--json"]) == 0
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_the_fake_server_lists_as_many_devices_as_asked():
    with FakeAdbProcess("live", 0, serial="s", devices=20) as srv:
        infos = logprobe.devices(adb_server=srv.address)
        device = logprobe.Device("s", adb_server=srv.address)
    assert [info.serial for info in infos] == ["s", *(f"s-{n}" for n in range(2, 21))]
    assert {info.state for info in infos} == {"device"}
    assert [info.transport_id for info in infos] == [str(n) for n in range(1, 21)]
    assert device.serial == "s"


@pytest.mark.parametrize("count", [0, 501])
def test_the_fake_server_refuses_a_bad_number_of_devices(count):
    with (
        pytest.raises(RuntimeError, match="exited before"),
        FakeAdbProcess("live", 0, devices=count),
    ):
        pass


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
    if Path("/proc/self/statm").exists():
        assert all(r["rss_after_kib"] >= r["rss_before_kib"] > 0 for r in records)


def test_the_size_row_counts_the_imported_package(capsys):
    records = records_of(capsys, "size")
    package = Path(logprobe.__file__).parent
    sources = [*package.rglob("*.py"), *package.rglob("py.typed")]
    assert records[0] == {
        "row": "size",
        "label": "logprobe",
        "files": len(sources),
        "bytes": sum(path.stat().st_size for path in sources),
    }
    assert records[-1]["label"] == "total"
    assert records[-1]["files"] == sum(r.get("files", 0) for r in records[:-1])


def test_the_size_row_counts_dependencies_and_names_missing_ones(monkeypatch, capsys):
    monkeypatch.setattr(
        connect_bench,
        "_requirements",
        lambda _package: [
            "pytest>=9",
            "no-such-distribution",
            "left-out; extra == 'x'",
        ],
    )
    records = records_of(capsys, "size")
    assert [r["label"] for r in records] == [
        "logprobe",
        "pytest",
        "no-such-distribution",
        "total",
    ]
    assert records[1]["files"] > 0
    assert records[2] == {
        "row": "size",
        "label": "no-such-distribution",
        "installed": False,
    }


def test_the_text_output_has_one_line_per_variant(capsys):
    args = ["devices", "size", "--repeat", "2", "--calls", "2"]
    assert connect_bench.main(args) == 0
    lines = capsys.readouterr().out.splitlines()
    assert lines[0].startswith("logprobe connect benchmark; Python ")
    assert [line.split()[0] for line in lines[1:3]] == ["devices", "devices"]
    assert all("us/call median (min..max)" in line for line in lines[1:3])
    assert all(line.endswith("2 run(s)") for line in lines[1:3])
    assert " files, " in lines[3]


def test_ctrl_c_ends_the_run_with_status_130(monkeypatch):
    def interrupted(_args):
        raise KeyboardInterrupt

    monkeypatch.setitem(connect_bench.ROW_FUNCTIONS, "size", interrupted)
    assert connect_bench.main(["size"]) == 130
