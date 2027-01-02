"""The capture format: CaptureWriter and read_capture.

Every file read here goes through CaptureReader too (`read_both`).
"""

from __future__ import annotations

import errno
import json
import os
import re
import subprocess
import sys
import textwrap
from datetime import UTC, datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import (
    Capture,
    CaptureWriter,
    DeviceFailed,
    Gap,
    LogEntry,
    LogprobeError,
    parse_lines,
    stream,
)
from logprobe import _capture as capture_module
from tests.capture_support import read_both
from tests.export_support import _entry
from tests.fake_adb_server import FakeAdbServer, ShellScript
from tests.stream_support import attach, hold, lines

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

T0 = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=UTC)


def _varied() -> list[LogEntry]:
    """Entries with every kind of time and field that a parser can give."""
    naive = _entry("naive", logged_at=datetime(2026, 1, 2, 3, 4, 5))  # noqa: DTZ001
    offset = _entry(
        "offset",
        logged_at=datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone(timedelta(hours=9))),
    )
    full = _entry(
        "full",
        uid=10146,
        uid_raw="u0_a146",
        serial="emulator-5554",
        package="com.example",
        truncated=True,
    )
    unsafe = _entry(
        f"bidi {chr(0x202E)} and {chr(0x2028)} and \x00 nul", raw=f"raw {chr(0x202E)}"
    )
    surrogate = _entry("lone \udc80 surrogate", raw="raw \udcff")
    unparsed = _entry("not a log line", parsed=False)
    parsed = list(parse_lines(["11-04 04:21:00.000  1000   100   100 I tag     : x"]))
    return [naive, offset, full, unsafe, surrogate, unparsed, *parsed]


def test_entries_read_back_equal(tmp_path: Path) -> None:
    path = tmp_path / "a.capture.jsonl"
    entries = _varied()
    with CaptureWriter(path, source="file") as writer:
        for entry in entries:
            writer.write(entry)
        assert writer.count == len(entries)
    capture = read_both(path)
    assert list(capture.entries) == entries
    assert capture.end == "finished"
    assert capture.complete
    assert (capture.torn, capture.skipped) == (False, 0)
    assert capture.header["schema"] == "logprobe.capture/1"
    assert capture.header["source"] == "file"


def test_gaps_and_failures_keep_their_order_and_fields(tmp_path: Path) -> None:
    path = tmp_path / "b.capture.jsonl"
    gap = Gap("a", "ring_rotated", "released", T0, T0 - timedelta(seconds=1), 7)
    failed = DeviceFailed("b", LogprobeError("device_lost", "the link to b ended"), T0)
    with CaptureWriter(path, serials=["a", "b"]) as writer:
        writer.write(_entry("one", serial="a"))
        writer.write(gap)
        writer.write(failed)
        writer.write(_entry("two", serial="a"))
    capture = read_both(path)
    assert [e.message for e in capture.entries] == ["one", "two"]
    assert capture.gaps == (gap,)
    (record,) = capture.failures
    assert record["serial"] == "b"
    assert record["error"] == {"code": "device_lost"}  # no message without describe
    kinds = [
        json.loads(line)["schema"] for line in path.read_text("utf-8").splitlines()
    ]
    assert kinds == [
        "logprobe.capture/1",
        "logprobe.entry/1",
        "logprobe.gap/1",
        "logprobe.device_failed/1",
        "logprobe.entry/1",
        "logprobe.capture_end/1",
    ]
    assert capture.header["serials"] == ["a", "b"]


class _Result:
    def to_dict(self) -> list[dict[str, object]]:
        return [
            {
                "serial": "a",
                "complete": False,
                "error": {"code": "logcat_failed", "message": "stderr: secret"},
            }
        ]


def test_finish_writes_the_result_without_error_details(tmp_path: Path) -> None:
    path = tmp_path / "c.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry())
        writer.finish(_Result())
        with pytest.raises(ValueError, match="ended"):
            writer.write(_entry())
    capture = read_both(path)
    assert capture.summary == [
        {"serial": "a", "complete": False, "error": {"code": "logcat_failed"}}
    ]
    assert capture.end == "finished"


def test_describe_writes_the_condition_options_and_messages(tmp_path: Path) -> None:
    path = tmp_path / "d.capture.jsonl"
    failed = DeviceFailed("b", LogprobeError("device_lost", "gone"), T0)
    with CaptureWriter(
        path, condition="Tag('X')", options={"reconnect": 5}, describe=True
    ) as writer:
        writer.write(failed)
        writer.finish(_Result())
    capture = read_both(path)
    assert capture.header["condition"] == repr("Tag('X')")
    assert capture.header["options"] == {"reconnect": 5}
    assert capture.failures[0]["error"] == {"code": "device_lost", "message": "gone"}
    assert capture.summary[0]["error"]["message"] == "stderr: secret"


def test_without_describe_the_header_has_no_condition(tmp_path: Path) -> None:
    path = tmp_path / "e.capture.jsonl"
    with CaptureWriter(path, condition="Tag('X')", options={"reconnect": 5}):
        pass
    header = read_both(path).header
    assert "condition" not in header
    assert "options" not in header


def test_an_exception_ends_the_file_as_error_and_keeps_it(tmp_path: Path) -> None:
    path = tmp_path / "f.capture.jsonl"

    def fail() -> None:
        with CaptureWriter(path) as writer:
            writer.write(_entry("kept"))
            raise LogprobeError("device_lost", "a detail")

    with pytest.raises(LogprobeError):
        fail()
    capture = read_both(path)
    assert [e.message for e in capture.entries] == ["kept"]
    assert (capture.end, capture.error) == ("error", {"code": "device_lost"})
    assert not capture.complete


def test_ctrl_c_ends_the_file_as_interrupted(tmp_path: Path) -> None:
    path = tmp_path / "g.capture.jsonl"

    def interrupt() -> None:
        with CaptureWriter(path) as writer:
            writer.write(_entry())
            raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        interrupt()
    assert read_both(path).end == "interrupted"


def test_records_are_on_disk_before_close_and_after_a_kill(tmp_path: Path) -> None:
    path = tmp_path / "h.capture.jsonl"
    script = textwrap.dedent(
        f"""
        import os, sys
        from datetime import datetime, UTC
        from logprobe import CaptureWriter, LogEntry
        writer = CaptureWriter({str(path)!r})
        for n in range(3):
            now = datetime.now(UTC)
            writer.write(LogEntry(now, 1, 1, "I", "t", f"m{{n}}", f"m{{n}}"))
        print("written", flush=True)
        os._exit(9)  # no cleanup, as after a kill
        """
    )
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)}
    done = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
        env=env,
        timeout=60,
    )
    assert done.returncode == 9  # it ended without any cleanup
    assert "written" in done.stdout
    capture = read_both(path)
    assert [e.message for e in capture.entries] == ["m0", "m1", "m2"]
    assert capture.end is None  # no end line: the process was killed
    assert not capture.complete


def test_a_torn_last_line_is_dropped_and_reported(tmp_path: Path) -> None:
    path = tmp_path / "i.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("whole"))
    lines = path.read_text("utf-8").splitlines()
    path.write_text("\n".join([*lines[:2], lines[2][:10]]), "utf-8")  # no end line
    capture = read_both(path)
    assert [e.message for e in capture.entries] == ["whole"]
    assert capture.torn
    assert capture.end is None


def test_the_reader_is_strict_in_the_middle_and_skips_unknown_kinds(
    tmp_path: Path,
) -> None:
    path = tmp_path / "j.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("a"))
        writer.write(_entry("b"))
    lines = path.read_text("utf-8").splitlines(keepends=True)
    unknown = '{"schema":"logprobe.future/1","x":1}\n'
    path.write_text("".join([lines[0], unknown, *lines[1:]]), "utf-8")
    capture = read_both(path)
    assert capture.skipped == 1
    assert not capture.complete
    path.write_text("".join([lines[0], "not json\n", *lines[1:]]), "utf-8")
    with pytest.raises(ValueError, match="line 2 is not valid JSON"):
        read_both(path)
    path.write_text("".join(lines[1:]), "utf-8")
    with pytest.raises(ValueError, match=r"line 1 is not a logprobe\.capture/1 header"):
        read_both(path)


def test_an_existing_file_is_refused_unless_overwrite(tmp_path: Path) -> None:
    path = tmp_path / "k.capture.jsonl"
    path.write_text("keep me", "utf-8")
    with pytest.raises(FileExistsError):
        CaptureWriter(path)
    assert path.read_text("utf-8") == "keep me"
    with CaptureWriter(path, overwrite=True) as writer:
        writer.write(_entry())
    assert len(read_both(path).entries) == 1


@pytest.mark.parametrize(
    ("kwargs", "error"),
    [
        ({"fsync_every": 0}, ValueError),
        ({"fsync_every": float("nan")}, ValueError),
        ({"fsync_every": True}, TypeError),
        ({"source": 1}, TypeError),
        ({"serials": [1]}, TypeError),
        ({"options": {"x": object()}, "describe": True}, TypeError),
    ],
)
def test_arguments_are_checked_before_the_file_is_made(
    tmp_path: Path, kwargs: dict[str, object], error: type[Exception]
) -> None:
    path = tmp_path / "l.capture.jsonl"
    with pytest.raises(error):
        CaptureWriter(path, **kwargs)  # ty: ignore[invalid-argument-type]
    assert not path.exists()


def test_write_refuses_other_items(tmp_path: Path) -> None:
    with (
        CaptureWriter(tmp_path / "m.capture.jsonl") as writer,
        pytest.raises(TypeError),
    ):
        writer.write("a line")  # ty: ignore[invalid-argument-type]


def test_fsync_every_syncs_while_writing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = [100.0]
    monkeypatch.setattr(capture_module, "monotonic", lambda: clock[0])
    synced: list[int] = []
    real = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (synced.append(fd), real(fd)))
    with CaptureWriter(tmp_path / "n.capture.jsonl", fsync_every=5) as writer:
        writer.write(_entry())
        assert synced == []  # not due yet
        clock[0] += 5
        writer.write(_entry())
        assert len(synced) == 1  # due: synced while writing
        writer.write(_entry())
        assert len(synced) == 1
    assert len(synced) == 2  # and once more when closed


def test_capture_is_a_plain_record(tmp_path: Path) -> None:
    path = tmp_path / "o.capture.jsonl"
    with CaptureWriter(path):
        pass
    capture = read_both(path)
    assert isinstance(capture, Capture)
    assert capture.entries == ()
    assert capture.complete


def test_a_stream_captured_from_items_reads_back_in_order(
    server: FakeAdbServer, tmp_path: Path
) -> None:
    device_a, device_b = attach(server, "a", "b")
    server.add_sequence("logcat", hold("a", lines(0, 2)), serial="a")
    server.add_sequence(
        "logcat",
        ShellScript(steps=[("stdout", lines(10, 1))], exit_status=None),
        serial="b",
    )
    path = tmp_path / "s.capture.jsonl"
    s = stream([device_a, device_b], reconnect=0, on_device_error="continue")
    written: list[str] = []
    with CaptureWriter(path, source="stream", serials=s.serials) as writer, s:
        for item in s.items():
            writer.write(item)
            written.append(
                item.message if isinstance(item, LogEntry) else type(item).__name__
            )
            # The lines of a can come after the failure of b: stop after both.
            if {"m0", "m1", "DeviceFailed"} <= set(written):
                s.stop()
        s.join()
        writer.finish(s.summary)
    capture = read_both(path)
    assert sorted(e.message for e in capture.entries) == ["m0", "m1", "m10"]
    assert [f["serial"] for f in capture.failures] == ["b"]
    assert [device["serial"] for device in capture.summary] == ["a", "b"]
    assert capture.summary[1]["error"] == {"code": "device_lost"}  # code only
    assert capture.end == "finished"
    assert written.count("DeviceFailed") == 1


def test_a_line_cut_inside_a_character_is_torn_and_the_rest_is_read(
    tmp_path: Path,
) -> None:
    path = tmp_path / "p.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("first"))
        writer.write(_entry("Ã¤ multibyte \u3042\u3042\u3042"))
    data = path.read_bytes()
    lines = data.split(b"\n")
    cut = b"\n".join(lines[:2]) + b"\n" + lines[2][: lines[2].index(b"\xe3") + 1]
    path.write_bytes(cut)
    capture = read_both(path)
    assert [e.message for e in capture.entries] == ["first"]
    assert capture.torn
    assert capture.end is None


def test_a_complete_last_record_without_a_line_feed_is_kept(tmp_path: Path) -> None:
    path = tmp_path / "q.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry())
    path.write_bytes(path.read_bytes().rstrip(b"\n"))
    capture = read_both(path)
    assert (capture.end, capture.torn, capture.complete) == ("finished", False, True)


class _Breaking:
    """A file whose next write puts half the line down and then fails."""

    def __init__(self, real: Any) -> None:  # noqa: ANN401
        self.real = real
        self.broken = False

    def write(self, data: bytes) -> int:
        if not self.broken:
            self.broken = True
            self.real.write(data[: len(data) // 2])
            self.real.flush()
            msg = "No space left on device"
            raise OSError(28, msg)
        return self.real.write(data)

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401
        return getattr(self.real, name)


def test_a_failed_write_is_cut_back_before_the_end_line(tmp_path: Path) -> None:
    path = tmp_path / "r.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("kept"))
        writer._file = _Breaking(writer._file)  # ty: ignore[invalid-assignment]
        with pytest.raises(OSError, match="No space"):
            writer.write(_entry("lost"))
        with pytest.raises(ValueError, match="failed write"):
            writer.write(_entry("refused"))
    capture = read_both(path)
    assert [e.message for e in capture.entries] == ["kept"]
    assert (capture.end, capture.error) == ("error", {"code": "OSError"})
    assert capture.written == 1
    assert not capture.torn


def test_a_failed_periodic_sync_ends_the_capture_as_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "s2.capture.jsonl"
    calls = [0]
    real = os.fsync

    def failing(fd: int) -> None:
        calls[0] += 1
        if calls[0] == 1:  # the first record's sync
            raise OSError(5, "I/O error")
        real(fd)

    monkeypatch.setattr(os, "fsync", failing)
    clock = [100.0]  # the host clock can stand still between two calls
    monkeypatch.setattr(capture_module, "monotonic", lambda: clock[0])
    with CaptureWriter(path, fsync_every=1.0) as writer:
        clock[0] += 1.0
        with pytest.raises(OSError, match="I/O error"):
            writer.write(_entry("synced late"))
        assert writer.count == 1  # the line itself was complete
    capture = read_both(path)
    assert [e.message for e in capture.entries] == ["synced late"]
    assert (capture.end, capture.written) == ("error", 1)
    assert not capture.complete


@pytest.mark.parametrize(
    "bad",
    [
        '{"schema":"logprobe.entry/1","logged_at":"2026-01-02T03:04:05","pid":1,'
        '"tid":1,"level":"I","tag":"t","message":"m","raw":"m","parsed":"false",'
        '"truncated":false}',
        '{"schema":"logprobe.entry/1","logged_at":"x"}',
        '{"schema":"logprobe.device_failed/1","serial":"a"}',
        '{"no":"schema"}',
        '{"schema":"other/1"}',
        '{"schema":"logprobe.gap/1","n":NaN}',
    ],
)
def test_invalid_records_are_refused_with_their_line(tmp_path: Path, bad: str) -> None:
    path = tmp_path / "t.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry())
    lines = path.read_text("utf-8").splitlines(keepends=True)
    path.write_text("".join([lines[0], bad + "\n", *lines[1:]]), "utf-8")
    with pytest.raises(ValueError, match="line 2"):
        read_both(path)


def test_lines_after_the_end_line_are_refused(tmp_path: Path) -> None:
    path = tmp_path / "u.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry())
    lines = path.read_text("utf-8").splitlines(keepends=True)
    path.write_text("".join([*lines, lines[-1]]), "utf-8")  # a second end line
    with pytest.raises(ValueError, match="after the end line"):
        read_both(path)


def test_a_count_that_does_not_match_is_not_complete(tmp_path: Path) -> None:
    path = tmp_path / "v.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("a"))
        writer.write(_entry("b"))
    lines = path.read_text("utf-8").splitlines(keepends=True)
    path.write_text("".join([lines[0], lines[1], lines[3]]), "utf-8")  # b is gone
    capture = read_both(path)
    assert (capture.end, capture.written, len(capture.entries)) == ("finished", 2, 1)
    assert not capture.complete


class _Nested:
    def to_dict(self) -> dict[str, object]:
        return {
            "error": {"message": "no code"},
            "devices": (
                {"error": {"code": "x", "message": "private", "details": {"a": 1}}},
            ),
        }


def test_details_never_leak_from_any_summary_shape(tmp_path: Path) -> None:
    path = tmp_path / "w.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.finish(_Nested())
    summary = read_both(path).summary
    assert summary == {"devices": [{"error": {"code": "x"}}]}
    assert "private" not in path.read_text("utf-8")


def test_describe_also_writes_the_details_of_errors(tmp_path: Path) -> None:
    path = tmp_path / "x.capture.jsonl"
    error = LogprobeError("logcat_failed", "it failed", {"exit_status": 1})
    with CaptureWriter(path, describe=True) as writer:
        writer.write(DeviceFailed("a", error, T0))
    (record,) = read_both(path).failures
    assert record["error"] == {
        "code": "logcat_failed",
        "message": "it failed",
        "details": {"exit_status": 1},
    }


@pytest.mark.parametrize("name", ["describe", "overwrite"])
def test_switches_must_be_bools(tmp_path: Path, name: str) -> None:
    path = tmp_path / "y.capture.jsonl"
    path.write_text("keep", "utf-8")
    with pytest.raises(TypeError, match=name):
        CaptureWriter(path, **{name: "False"})  # ty: ignore[invalid-argument-type]
    assert path.read_text("utf-8") == "keep"


def test_finish_does_not_sync_by_itself_so_one_end_line_stays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "z.capture.jsonl"
    synced: list[int] = []
    real = os.fsync
    monkeypatch.setattr(os, "fsync", lambda fd: (synced.append(fd), real(fd)))
    clock = [100.0]
    monkeypatch.setattr(capture_module, "monotonic", lambda: clock[0])
    with CaptureWriter(path, fsync_every=1.0) as writer:
        clock[0] += 1.0
        writer.write(_entry())
        assert len(synced) == 1  # the record's periodic sync
        clock[0] += 1.0
        before = len(synced)
        writer.finish()
        assert len(synced) == before  # the end line is synced at close only
    lines = path.read_text("utf-8").splitlines()
    assert sum('"logprobe.capture_end/1"' in line for line in lines) == 1


def test_an_end_line_that_cannot_be_written_is_raised_on_a_normal_end(
    tmp_path: Path,
) -> None:
    path = tmp_path / "aa.capture.jsonl"

    def end_fails() -> None:
        with CaptureWriter(path) as writer:
            writer.write(_entry())
            writer._file = _Breaking(writer._file)  # ty: ignore[invalid-assignment]

    with pytest.raises(OSError, match="No space"):
        end_fails()
    capture = read_both(path)  # the half end line is torn, the record stays
    assert len(capture.entries) == 1
    assert capture.end is None


@pytest.mark.parametrize(
    "change",
    [
        lambda lines: [lines[0], lines[0], *lines[1:]],  # a second header
        lambda lines: [lines[0].replace("created_at", "made_at"), *lines[1:]],
        lambda lines: [
            re.sub(r'"created_at":"[^"]*"', '"created_at":"2026-01-02"', lines[0]),
            *lines[1:],
        ],
        lambda lines: [*lines[:-1], lines[-1].replace('"ended_at"', '"done_at"')],
        lambda lines: [*lines[:-1], "{}\n"],  # a complete but empty last line
    ],
)
def test_more_invalid_files_are_refused(
    tmp_path: Path, change: Callable[[list[str]], list[str]]
) -> None:
    path = tmp_path / "bb.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry())
    lines = path.read_text("utf-8").splitlines(keepends=True)
    path.write_text("".join(change(lines)).rstrip("\n"), "utf-8")
    with pytest.raises(ValueError, match="line"):
        read_both(path)


class _NoProgress:
    def __init__(self, real: Any) -> None:  # noqa: ANN401
        self.real = real

    def write(self, _data: bytes) -> int:
        return 0

    def __getattr__(self, name: str) -> Any:  # noqa: ANN401
        return getattr(self.real, name)


def test_a_write_that_makes_no_progress_fails_instead_of_looping(
    tmp_path: Path,
) -> None:
    path = tmp_path / "cc.capture.jsonl"
    with CaptureWriter(path) as writer:
        real = writer._file
        writer._file = _NoProgress(real)  # ty: ignore[invalid-assignment]
        with pytest.raises(OSError, match="none of the line"):
            writer.write(_entry())
        writer._file = real
    assert read_both(path).end == "error"


def test_details_json_cannot_hold_are_kept_as_text(tmp_path: Path) -> None:
    path = tmp_path / "dd.capture.jsonl"
    error = LogprobeError("adb_error", "x", {"serial": "a", "n": float("nan")})
    with CaptureWriter(path, describe=True) as writer:
        writer.write(DeviceFailed("a", error, T0))
    (record,) = read_both(path).failures
    assert "'serial': 'a'" in record["error"]["details"]


@pytest.mark.parametrize("end", ["/", "/.", os.sep, os.sep + "."])
@pytest.mark.parametrize("overwrite", [True, False])
@pytest.mark.parametrize("there", [True, False], ids=["file", "nothing"])
def test_a_path_that_names_a_directory_is_refused(
    tmp_path: Path, end: str, *, overwrite: bool, there: bool
) -> None:
    """``run.jsonl/`` cannot be opened as a file: the file of that name without
    the slash stays, and none is made."""
    file = tmp_path / "run.jsonl"
    if there:
        file.write_text("kept")
    with pytest.raises(IsADirectoryError):
        CaptureWriter(str(file) + end, overwrite=overwrite)
    assert [path.name for path in tmp_path.iterdir()] == ["run.jsonl"] * there
    assert not there or file.read_text() == "kept"


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX limits the given text")
def test_a_path_too_long_to_open_replaces_nothing(tmp_path: Path) -> None:
    """Without its ``./`` parts it would name the file, but it cannot be opened."""
    file = tmp_path / "run.jsonl"
    file.write_text("kept")
    with pytest.raises(OSError, match=r"run\.jsonl") as refused:
        CaptureWriter(f"{tmp_path}/{'./' * 4096}run.jsonl", overwrite=True)
    assert refused.value.errno == errno.ENAMETOOLONG
    assert file.read_text() == "kept"
