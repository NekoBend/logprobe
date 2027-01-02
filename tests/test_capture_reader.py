"""CaptureReader: a capture read record by record.

What it shares with read_capture is checked in test_capture.py, which reads
every file both ways.
"""

from __future__ import annotations

import sys
import tracemalloc
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from logprobe import (
    CaptureReader,
    CaptureWriter,
    DeviceFailed,
    Gap,
    LogEntry,
    LogprobeError,
    _capture,
    read_capture,
)
from tests.capture_support import read_both
from tests.export_support import _entry

T0 = datetime(2026, 1, 2, 3, 4, 5, 123456, tzinfo=UTC)
GAP = Gap("a", "ring_rotated", "released", T0, None, 7)
FAILED = DeviceFailed("b", LogprobeError("device_lost", "the link ended"), T0)


def _mixed(path: Path) -> Path:
    """A capture holding: one, a gap, two, a failure, three."""
    with CaptureWriter(path) as writer:
        writer.write(_entry("one"))
        writer.write(GAP)
        writer.write(_entry("two"))
        writer.write(FAILED)
        writer.write(_entry("three"))
    return path


def _name(item: LogEntry | Gap | DeviceFailed) -> str:
    return item.message if isinstance(item, LogEntry) else type(item).__name__


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Every file that is opened through `Path.open`."""
    files: list[Any] = []
    real = Path.open

    def spy(self: Path, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        file = real(self, *args, **kwargs)
        files.append(file)
        return file

    monkeypatch.setattr(Path, "open", spy)
    return files


def test_items_keeps_the_file_order_and_iteration_gives_the_entries(
    tmp_path: Path,
) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    with CaptureReader(path) as reader:
        names = [_name(item) for item in reader.items()]
    assert names == ["one", "Gap", "two", "DeviceFailed", "three"]
    with CaptureReader(str(path)) as reader:
        assert [entry.message for entry in reader] == ["one", "two", "three"]


def test_both_iterators_go_on_from_where_the_file_stands(tmp_path: Path) -> None:
    with CaptureReader(_mixed(tmp_path / "a.capture.jsonl")) as reader:
        entries = iter(reader)
        items = reader.items()
        assert _name(next(entries)) == "one"
        assert _name(next(items)) == "Gap"
        assert _name(next(entries)) == "two"
        assert _name(next(items)) == "DeviceFailed"
        assert [_name(entry) for entry in reader] == ["three"]
        for later in (entries, items, iter(reader), reader.items()):
            assert list(later) == []
        assert reader.complete  # the records passed over are counted


def test_after_a_break_reading_goes_on(tmp_path: Path) -> None:
    with CaptureReader(_mixed(tmp_path / "a.capture.jsonl")) as reader:
        for entry in reader:
            assert entry.message == "one"
            break
        assert [_name(item) for item in reader.items()] == [
            "Gap",
            "two",
            "DeviceFailed",
            "three",
        ]


def test_nothing_of_the_end_is_known_before_it(tmp_path: Path) -> None:
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("one"))
        writer.finish(_Result())
    with CaptureReader(path) as reader:
        assert reader.header["schema"] == "logprobe.capture/1"
        entries = iter(reader)
        next(entries)  # the last record, but the end line is not read yet
        for _ in range(2):  # the second time after close()
            assert (reader.exhausted, reader.complete, reader.torn) == (
                False,
                False,
                False,
            )
            assert (reader.end, reader.written, reader.summary) == (None, None, None)
            assert reader.error is None
            reader.close()


class _Result:
    def to_dict(self) -> dict[str, object]:
        return {"devices": 1}


def test_the_error_of_the_writer_is_known_at_the_end(tmp_path: Path) -> None:
    path = tmp_path / "a.capture.jsonl"

    def fail() -> None:
        with CaptureWriter(path):
            raise LogprobeError("device_lost", "gone")

    with pytest.raises(LogprobeError):
        fail()
    with CaptureReader(path) as reader:
        assert reader.error is None
        assert list(reader) == []
        assert (reader.end, reader.error) == ("error", {"code": "device_lost"})


@pytest.mark.parametrize("describe", [True, False])
def test_a_device_failure_comes_back_as_its_record(
    tmp_path: Path, *, describe: bool
) -> None:
    path = tmp_path / "a.capture.jsonl"
    error = LogprobeError("logcat_failed", "it failed", {"exit_status": 1})
    with CaptureWriter(path, describe=describe) as writer:
        writer.write(DeviceFailed("a", error, T0))
    with CaptureReader(path) as reader:
        (failed,) = reader.items()
    assert isinstance(failed, DeviceFailed)
    assert (failed.serial, failed.detected_at) == ("a", T0)
    assert failed.error.code == "logcat_failed"
    assert failed.error.message == ("it failed" if describe else "logcat_failed")
    assert str(failed.error) == failed.error.message
    assert failed.error.details == ({"exit_status": 1} if describe else {})


def test_details_kept_as_text_are_left_out(tmp_path: Path) -> None:
    path = tmp_path / "a.capture.jsonl"
    error = LogprobeError("adb_error", "x", {"n": float("nan")})
    with CaptureWriter(path, describe=True) as writer:
        writer.write(DeviceFailed("a", error, T0))
    with CaptureReader(path) as reader:
        (failed,) = reader.items()
    assert isinstance(failed, DeviceFailed)
    assert (failed.error.message, failed.error.details) == ("x", {})


@pytest.mark.parametrize("describe", [True, False])
def test_what_is_read_can_be_written_again(tmp_path: Path, *, describe: bool) -> None:
    first = _mixed(tmp_path / "a.capture.jsonl")
    second = tmp_path / "b.capture.jsonl"
    with (
        CaptureReader(first) as reader,
        CaptureWriter(second, describe=describe) as writer,
    ):
        for item in reader.items():
            writer.write(item)
    before, after = read_both(first), read_both(second)
    assert after.entries == before.entries
    assert after.gaps == before.gaps
    assert [f["error"]["code"] for f in after.failures] == ["device_lost"]
    assert after.complete


@pytest.mark.parametrize("step", ["entries", "items"])
def test_reading_after_close_is_not_the_end_of_the_file(
    tmp_path: Path, opened: list[Any], step: str
) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    opened.clear()
    reader = CaptureReader(path)
    records = iter(reader) if step == "entries" else reader.items()
    next(records)
    reader.close()
    reader.close()
    assert opened[0].closed
    for _ in range(2):  # it does not turn into the end the second time
        with pytest.raises(ValueError, match="the capture reader is closed"):
            next(records)
    with pytest.raises(ValueError, match="closed"):
        list(reader)
    assert not reader.exhausted
    assert not reader.complete


def test_close_after_the_end_leaves_nothing_to_read(tmp_path: Path) -> None:
    reader = CaptureReader(_mixed(tmp_path / "a.capture.jsonl"))
    assert len(list(reader)) == 3
    reader.close()
    reader.close()
    assert list(reader) == []
    assert list(reader.items()) == []
    assert reader.complete


def test_the_with_block_closes_the_file(tmp_path: Path, opened: list[Any]) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    opened.clear()
    with CaptureReader(path) as reader:
        next(iter(reader))
        assert not opened[0].closed
    assert opened[0].closed


def test_the_end_of_the_file_closes_it(tmp_path: Path, opened: list[Any]) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    opened.clear()
    reader = CaptureReader(path)
    list(reader)
    assert opened[0].closed


def test_a_late_fault_comes_after_the_records_before_it(
    tmp_path: Path, opened: list[Any]
) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    lines = path.read_bytes().splitlines(keepends=True)
    path.write_bytes(b"".join([*lines[:-1], b"not json\n", lines[-1]]))
    opened.clear()
    reader = CaptureReader(path)
    records = reader.items()
    names = [_name(next(records)) for _ in range(5)]
    assert names == ["one", "Gap", "two", "DeviceFailed", "three"]
    with pytest.raises(ValueError, match="line 7 is not valid JSON"):
        next(records)
    assert opened[0].closed
    reader.close()
    for _ in range(2):  # it says what happened, not only that it is closed
        with pytest.raises(ValueError, match="stopped at an error: line 7 is not"):
            next(records)
    with pytest.raises(ValueError, match="stopped at an error: line 7 is not"):
        list(reader)
    assert (reader.exhausted, reader.complete, reader.end) == (False, False, None)


def test_the_first_of_two_faults_is_told(tmp_path: Path) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    lines = path.read_bytes().splitlines(keepends=True)
    path.write_bytes(b"".join([*lines[:2], b"{}\n", b"not json\n", *lines[2:]]))
    with pytest.raises(ValueError, match=r"^line 3 has no schema$"):
        read_both(path)


def test_a_record_is_not_kept_while_the_iterator_lives(tmp_path: Path) -> None:
    with CaptureReader(_mixed(tmp_path / "a.capture.jsonl")) as reader:
        records = reader.items()
        fresh = object()
        alone = sys.getrefcount(fresh)  # differs between Python versions
        for _ in range(5):
            record = next(records)
            held = sys.getrefcount(record)
            assert held == alone


@pytest.mark.parametrize(
    ("error", "told"),
    [
        (OSError(5, "Input/output error"), "Input/output error"),
        (KeyboardInterrupt(), "KeyboardInterrupt"),
    ],
    ids=["os-error", "interrupt"],
)
def test_a_read_that_failed_is_told_when_reading_on(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
    told: str,
) -> None:
    reader = CaptureReader(_mixed(tmp_path / "a.capture.jsonl"))
    records = reader.items()
    assert _name(next(records)) == "one"

    def fail(_line: bytes, _number: int) -> object:
        raise error

    with monkeypatch.context() as patched:
        patched.setattr(_capture, "_parse", fail)
        with pytest.raises(type(error)):
            next(records)
    with pytest.raises(ValueError, match=f"stopped at an error: .*{told}"):
        next(records)
    assert not reader.exhausted


@pytest.mark.parametrize("line_feed", [True, False], ids=["whole", "no line feed"])
def test_an_interrupt_while_a_device_failure_is_made_is_told(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, line_feed: bool
) -> None:
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("one"))
        writer.write(FAILED)
        if line_feed:
            writer.write(_entry("two"))
            writer.finish(_Result())
    if not line_feed:  # the failure is then the last line
        lines = path.read_bytes().splitlines(keepends=True)
        path.write_bytes(b"".join(lines[:-1]).removesuffix(b"\n"))
    reader = CaptureReader(path)
    records = reader.items()
    assert _name(next(records)) == "one"

    def interrupt(_record: object) -> object:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(_capture, "_device_failed", interrupt)
        with pytest.raises(KeyboardInterrupt):
            next(records)
    with pytest.raises(ValueError, match="stopped at an error: KeyboardInterrupt"):
        next(records)
    assert (reader.exhausted, reader.complete) == (False, False)


def test_a_record_is_not_compared_after_it_was_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def compare(_self: object, _other: object) -> bool:
        msg = "an interrupt that arrives here would lose the record"
        raise AssertionError(msg)

    monkeypatch.setattr(LogEntry, "__eq__", compare)
    path = _mixed(tmp_path / "a.capture.jsonl")
    with CaptureReader(path) as reader:
        assert [entry.message for entry in reader] == ["one", "two", "three"]
    with CaptureReader(path) as reader:
        assert sum(1 for _ in reader.items()) == 5


@pytest.mark.parametrize("ending", ["whole", "no line feed", "torn"])
def test_a_file_that_fails_to_close_at_its_end_is_told(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ending: str
) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    lines = path.read_bytes().splitlines(keepends=True)
    if ending == "no line feed":  # the last record, without an end line
        path.write_bytes(b"".join(lines[:-1]).removesuffix(b"\n"))
    elif ending == "torn":
        path.write_bytes(b"".join(lines)[:-10])
    reader = CaptureReader(path)
    close = reader.close

    failures = [OSError(5, "Input/output error")]  # the file closes only once

    def fail() -> None:
        close()
        if failures:
            raise failures.pop()

    with monkeypatch.context() as patched:
        patched.setattr(reader, "close", fail)
        records = reader.items()
        names = [_name(next(records)) for _ in range(5)]
        assert names == ["one", "Gap", "two", "DeviceFailed", "three"]
        with pytest.raises(OSError, match="Input/output error"):
            next(records)
    with pytest.raises(ValueError, match=r"stopped at an error: .*Input/output error"):
        list(reader)
    assert (reader.exhausted, reader.complete, reader.end) == (False, False, None)
    assert not reader.torn


@pytest.mark.parametrize("name", ["close", "_stop_at"])
def test_an_interrupt_while_an_error_is_handled_does_not_hide_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("one"))
        writer.finish(_Result())
    path.write_bytes(path.read_bytes() + b"{}")  # a fault on the last line
    with CaptureReader(path) as reader:
        records = iter(reader)
        next(records)

        def interrupt(*_args: object) -> None:
            raise KeyboardInterrupt

        with monkeypatch.context() as patched:
            patched.setattr(reader, name, interrupt)
            with pytest.raises(KeyboardInterrupt):
                next(records)
        with pytest.raises(ValueError, match="stopped at an error"):
            list(reader)
        assert (reader.exhausted, reader.complete) == (False, False)


@pytest.mark.parametrize("last", [False, True], ids=["whole", "last line"])
def test_a_byte_order_mark_is_named(tmp_path: Path, *, last: bool) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    lines = path.read_bytes().splitlines(keepends=True)
    lines[2] = b"\xef\xbb\xbf" + lines[2]
    path.write_bytes(b"".join(lines[:3] if last else lines))
    with pytest.raises(
        ValueError, match=r"^line 3 is not valid JSON: Unexpected .*BOM"
    ):
        read_both(path)


def test_an_unfinished_line_with_a_byte_order_mark_is_torn(tmp_path: Path) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    lines = path.read_bytes().splitlines(keepends=True)
    path.write_bytes(b"".join(lines[:2]) + b"\xef\xbb\xbf" + lines[2].rstrip(b"\n"))
    capture = read_capture(path)
    with CaptureReader(path) as reader:
        assert tuple(reader) == capture.entries
        assert (reader.torn, capture.torn) == (True, True)


def test_what_is_written_behind_the_last_record_is_not_read(tmp_path: Path) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    end = path.read_bytes().splitlines(keepends=True)[-1]
    path.write_bytes(path.read_bytes().removesuffix(b"\n" + end))
    with CaptureReader(path) as reader:
        records = reader.items()
        names = [_name(next(records)) for _ in range(5)]
        assert names[-1] == "three"
        with path.open("ab") as other:
            other.write(b"\n" + end)
        assert list(reader.items()) == []
        assert (reader.exhausted, reader.end, reader.torn) == (True, None, False)


def test_a_fault_after_the_end_line_leaves_the_end_unknown(tmp_path: Path) -> None:
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.finish(_Result())
    path.write_bytes(path.read_bytes() + b"{}\n" + b'{"torn')
    with CaptureReader(path) as reader:
        with pytest.raises(ValueError, match="line 3 comes after the end line"):
            list(reader)
        assert (reader.end, reader.written, reader.summary) == (None, None, None)
        assert not reader.complete
    with pytest.raises(ValueError, match="line 3"):
        read_both(path)  # the same fault, although the last line is torn too


@pytest.mark.parametrize(
    "content", [b"", b'{"schema":', b"not json\n", b'{"schema":"other/1"}\n', b"{}"]
)
def test_a_refused_first_line_leaves_no_file_open(
    tmp_path: Path, opened: list[Any], content: bytes
) -> None:
    path = tmp_path / "a.capture.jsonl"
    path.write_bytes(content)
    with pytest.raises(ValueError, match="line 1"):
        CaptureReader(path)
    assert opened[-1].closed
    with pytest.raises(ValueError, match="line 1"):
        read_both(path)  # the same text as read_capture


def test_a_file_that_cannot_be_opened_raises_os_error(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        CaptureReader(tmp_path / "missing")


def test_a_header_without_its_line_feed_is_the_whole_file(tmp_path: Path) -> None:
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path):
        pass
    path.write_bytes(path.read_bytes().split(b"\n")[0])
    with CaptureReader(path) as reader:
        assert reader.exhausted
        assert list(reader) == []
    read_both(path)


@pytest.mark.parametrize("half", [True, False], ids=["half line", "whole lines"])
def test_a_file_still_being_written_is_read_to_its_present_end(
    tmp_path: Path, *, half: bool
) -> None:
    path = tmp_path / "a.capture.jsonl"
    with CaptureWriter(path) as writer:
        writer.write(_entry("one"))
        if half:
            with path.open("ab") as other:
                other.write(b'{"schema":"logprobe.en')
        with CaptureReader(path) as reader:
            assert [entry.message for entry in reader] == ["one"]
            assert (reader.exhausted, reader.end, reader.torn) == (True, None, half)
            assert not reader.complete
            writer.write(_entry("later"))
            assert list(reader) == []


def test_only_a_line_feed_ends_a_line(tmp_path: Path) -> None:
    path = _mixed(tmp_path / "a.capture.jsonl")
    path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
    assert read_both(path).complete
    path.write_bytes(path.read_bytes().replace(b"\r\n", b"\r"))
    with pytest.raises(ValueError, match="line 1"):
        read_both(path)


def _many(path: Path, count: int) -> Path:
    """A capture of ``count`` entries, made from the lines of a written one."""
    with CaptureWriter(path) as writer:
        writer.write(_entry("x" * 100))
    header, entry, end = path.read_bytes().splitlines(keepends=True)
    end = end.replace(b'"count":1,', b'"count":%d,' % count)
    path.write_bytes(header + entry * count + end)
    return path


def _peak_of_reading(path: Path, count: int) -> int:
    tracemalloc.start()
    try:
        with CaptureReader(path) as reader:
            assert sum(1 for _ in reader) == count
            assert reader.complete
        return tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()


def test_memory_does_not_grow_with_the_file(tmp_path: Path) -> None:
    if tracemalloc.is_tracing():
        pytest.skip("the memory is being traced already, by whoever runs the tests")
    small = _peak_of_reading(_many(tmp_path / "small", 5_000), 5_000)
    large = _peak_of_reading(_many(tmp_path / "large", 20_000), 20_000)
    assert large < 1024 * 1024
    assert large < small + 64 * 1024
