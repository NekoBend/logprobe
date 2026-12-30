"""Tests for `export_logs`: an export that fails or is interrupted leaves nothing
behind, and how the destination file is created, replaced and protected."""

from __future__ import annotations

import contextlib
import errno
import json
import os
import pathlib
import re
import stat
import subprocess
import sys
from typing import TYPE_CHECKING

import adbwire
import pytest

import logprobe
from logprobe import LogEntry, export_logs
from tests.export_support import FORMATS, ExportFormat, _entry

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator
    from pathlib import Path


def _then_raise(items: Iterable[LogEntry], error: BaseException) -> Iterator[LogEntry]:
    yield from items
    raise error


# -- atomic writes ------------------------------------------


@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize(
    "error",
    [ValueError("input"), KeyboardInterrupt()],
    ids=["exception", "interrupt"],
)
@pytest.mark.parametrize("before", [0, 2], ids=["at-once", "midway"])
def test_failed_input_leaves_nothing_behind(
    tmp_path: Path, fmt: ExportFormat, error: BaseException, before: int
) -> None:
    """The input raising, an interrupt included, removes the temporary file and
    propagates as it is; a destination that did not exist still does not."""
    dest = tmp_path / "out"

    with pytest.raises(type(error)) as info:
        export_logs(_then_raise([_entry()] * before, error), dest, format=fmt)

    assert info.value is error
    assert list(tmp_path.iterdir()) == []


def test_temporary_file_name(tmp_path: Path) -> None:
    """``.logprobe-<16 hex>.tmp``, whatever the destination is called."""
    seen: list[str] = []

    def items() -> Iterator[LogEntry]:
        seen.extend(path.name for path in tmp_path.iterdir())
        yield _entry()

    export_logs(items(), tmp_path / "out.txt", format="text")

    (name,) = seen
    assert re.fullmatch(r"\.logprobe-[0-9a-f]{16}\.tmp", name)


def test_temporary_file_is_never_another_exports(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Opened with "x": a name in use raises, and that file is neither written to
    nor removed, since another export may be writing it."""
    monkeypatch.setattr(os, "urandom", lambda nbytes: b"\0" * nbytes)
    other = tmp_path / ".logprobe-0000000000000000.tmp"
    other.write_bytes(b"another export's")
    dest = tmp_path / "out.txt"
    read: list[LogEntry] = []

    def items() -> Iterator[LogEntry]:
        read.append(_entry())
        yield _entry()

    with pytest.raises(FileExistsError):
        export_logs(items(), dest, format="text")

    assert read == []
    assert other.read_bytes() == b"another export's"
    assert not dest.exists()


def test_interrupt_right_after_the_creation_leaves_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The file exists and nothing holds it yet: an interrupt here removes it too."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")
    real = os.open

    def interrupted(path: str, flags: int, mode: int = 0o777) -> int:
        os.close(real(path, flags, mode))
        raise KeyboardInterrupt

    monkeypatch.setattr(os, "open", interrupted)

    with pytest.raises(KeyboardInterrupt):
        export_logs([_entry()], dest, format="text")

    monkeypatch.undo()
    assert dest.read_bytes() == b"previous"
    assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]


def test_interrupt_right_after_the_replace_keeps_the_new_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The one moment an error and a finished export come together: nothing can
    undo the replace, so the new file stays and nothing else does."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")
    real = os.replace

    def interrupted(source: str, destination: str) -> None:
        real(source, destination)
        raise KeyboardInterrupt

    monkeypatch.setattr(os, "replace", interrupted)

    with pytest.raises(KeyboardInterrupt):
        export_logs([_entry()], dest, format="text")

    assert dest.read_bytes() == b"m\n"
    assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]


# Real signals at random moments of one-entry exports. In a process of its own: its
# handler raises wherever the timer lands, which pytest and the garbage of other
# tests should not have to take.
_INTERRUPTS = """
import json, os, random, signal, sys, time
from datetime import UTC, datetime
from pathlib import Path

from logprobe import LogEntry, export_logs


class Interrupted(BaseException):
    pass


armed = False


def handler(signum, frame):
    # A signal that is delivered late (the handler runs at a later bytecode
    # boundary than the timer fired) must not escape the guarded region.
    if armed:
        raise Interrupted


directory = Path(sys.argv[1])
dest = directory / "out.txt"
entry = LogEntry(
    logged_at=datetime(2026, 1, 2, tzinfo=UTC),
    pid=1, tid=2, level="I", tag="T", message="new", raw="new",
)
signal.signal(signal.SIGALRM, handler)
rng = random.Random(0)
descriptors = len(os.listdir("/proc/self/fd")) if sys.platform == "linux" else 0
interrupts = 0
torn = 0
end = time.monotonic() + 0.5
while time.monotonic() < end:
    dest.write_bytes(b"old")
    try:
        try:
            armed = True
            signal.setitimer(signal.ITIMER_REAL, rng.uniform(1e-5, 2.5e-4))
            export_logs([entry], dest, format="text")
        finally:
            armed = False
            signal.setitimer(signal.ITIMER_REAL, 0)
    except Interrupted:
        interrupts += 1
    if dest.read_bytes() not in (b"old", b"new\\n"):
        torn += 1
print(json.dumps({
    "interrupts": interrupts,
    "torn": torn,
    "descriptors": (
        len(os.listdir("/proc/self/fd")) - descriptors
        if sys.platform == "linux" else 0
    ),
    "left": sorted(path.name for path in directory.iterdir() if path != dest),
}))
"""


@pytest.mark.skipif(sys.platform == "win32", reason="setitimer is POSIX")
def test_interrupts_at_any_moment_leave_nothing(tmp_path: Path) -> None:
    """Real signals find what a patched call cannot, such as the moment right after
    the ``open`` that creates the file. Wherever they land, no temporary file or
    descriptor stays behind and the destination is whole."""
    # logprobe and its dependency, wherever this interpreter found them.
    path = os.pathsep.join(
        str(pathlib.Path(module.__file__).parent.parent)
        for module in (logprobe, adbwire)
    )
    done = subprocess.run(
        [sys.executable, "-c", _INTERRUPTS, str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
        env={**os.environ, "PYTHONPATH": path},
    )

    assert done.returncode == 0, f"child failed ({done.returncode}):\n{done.stderr}"
    report = json.loads(done.stdout)
    assert report["interrupts"] > 0
    assert report["left"] == []
    assert report["descriptors"] == 0
    assert report["torn"] == 0


def test_replace_comes_from_a_closed_file_in_the_destination_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The temporary file sits beside the destination, so ``os.replace`` stays
    on one file system, and it is complete and closed when replaced (Windows
    refuses to replace with an open file)."""
    target = tmp_path / "dir"
    target.mkdir()
    dest = target / "out.txt"
    seen: list[tuple[str, bytes]] = []
    real = os.replace

    def replace(source: str, destination: str) -> None:
        path = target / os.path.basename(source)  # noqa: PTH119
        seen.append((str(path.parent), path.read_bytes()))
        assert os.fspath(destination) == os.fspath(dest.resolve())
        if sys.platform == "linux":
            held = [
                os.readlink(f"/proc/self/fd/{fd}")  # noqa: PTH115
                for fd in os.listdir("/proc/self/fd")  # noqa: PTH208
                if os.path.exists(f"/proc/self/fd/{fd}")  # noqa: PTH110
            ]
            assert str(path) not in held
        real(source, destination)

    monkeypatch.setattr(os, "replace", replace)

    export_logs([_entry("a"), _entry("b")], dest, format="text")

    assert seen == [(str(target), b"a\nb\n")]
    assert [path.name for path in target.iterdir()] == ["out.txt"]


def test_failed_replace_keeps_the_destination(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``os.replace`` refused (on Windows, a destination another process holds
    open): the OSError comes through, the temporary file is removed and the
    destination is untouched."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")

    def replace(source: str, destination: str) -> None:
        del source, destination
        raise PermissionError(13, "the destination is held open")

    monkeypatch.setattr(os, "replace", replace)

    with pytest.raises(PermissionError, match="held open"):
        export_logs([_entry()], dest, format="text")

    assert dest.read_bytes() == b"previous"
    assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]


def test_destination_held_open(tmp_path: Path) -> None:
    """A destination someone holds open: Windows refuses the replace with an
    OSError and nothing changes; POSIX replaces it, and the holder
    keeps reading the old file."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")

    with dest.open("rb") as held:
        if sys.platform == "win32":
            with pytest.raises(OSError, match=r"\S"):
                export_logs([_entry()], dest, format="text")
        else:
            export_logs([_entry()], dest, format="text")
        assert held.read() == b"previous"

    expected = b"previous" if sys.platform == "win32" else b"m\n"
    assert dest.read_bytes() == expected
    assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]


def test_failed_cleanup_does_not_hide_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A scanner holding the temporary file on Windows must not replace the
    export's own error with its PermissionError."""
    dest = tmp_path / "out.txt"
    error = ValueError("input")
    real = os.unlink

    def unlink(path: str, *, dir_fd: int | None = None) -> None:
        del dir_fd
        real(path)
        raise PermissionError(13, "held by a scanner", path)

    monkeypatch.setattr(os, "unlink", unlink)

    with pytest.raises(ValueError, match="input") as info:
        export_logs(_then_raise([_entry()], error), dest, format="text")

    assert info.value is error


def test_refused_cleanup_leaves_the_temporary_file_and_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Removal is best effort: when ``unlink`` is refused the temporary file
    stays, the destination is untouched, and the export's error is raised."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")
    error = ValueError("input")

    def unlink(path: str, *, dir_fd: int | None = None) -> None:
        del dir_fd
        raise PermissionError(13, "refused", path)

    monkeypatch.setattr(os, "unlink", unlink)

    with pytest.raises(ValueError, match="input") as info:
        export_logs(_then_raise([_entry()], error), dest, format="text")

    assert info.value is error
    assert dest.read_bytes() == b"previous"
    left = [p.name for p in tmp_path.iterdir() if p.name != "out.txt"]
    assert len(left) == 1
    assert left[0].startswith(".logprobe-")
    assert left[0].endswith(".tmp")


def test_directory_destination_raises_before_the_input_is_read(
    tmp_path: Path,
) -> None:
    """A directory cannot be replaced by a file: OSError, the input unread."""
    dest = tmp_path / "out"
    dest.mkdir()
    read: list[LogEntry] = []

    def items() -> Iterator[LogEntry]:
        read.append(_entry())
        yield _entry()

    with pytest.raises(OSError, match="out"):
        export_logs(items(), dest, format="text")

    assert read == []
    assert dest.is_dir()
    assert list(dest.iterdir()) == []


def test_missing_directory_raises_os_error(tmp_path: Path) -> None:
    """The destination's directory is not created; the input stays unread."""
    read: list[LogEntry] = []

    def items() -> Iterator[LogEntry]:
        read.append(_entry())
        yield _entry()

    with pytest.raises(OSError, match="missing"):
        export_logs(items(), tmp_path / "missing" / "out.txt", format="text")

    assert read == []
    assert list(tmp_path.iterdir()) == []


def test_symlink_destination_is_written_through(tmp_path: Path) -> None:
    """A link keeps pointing where it did, and the file it names is replaced
    atomically in that file's own directory."""
    real_dir = tmp_path / "real"
    real_dir.mkdir()
    real = real_dir / "file.txt"
    real.write_bytes(b"previous")
    link = tmp_path / "link.txt"
    try:
        link.symlink_to(real)
    except OSError as exc:  # Windows without the symlink privilege
        pytest.skip(f"no symlinks here: {exc}")

    export_logs([_entry()], link, format="text")

    assert link.is_symlink()
    assert real.read_bytes() == b"m\n"
    assert sorted(path.name for path in tmp_path.iterdir()) == ["link.txt", "real"]
    assert [path.name for path in real_dir.iterdir()] == ["file.txt"]


def test_symlink_loop_destination_raises_os_error(tmp_path: Path) -> None:
    """A link that names itself is an OSError on every Python (``Path.resolve()``
    is a RuntimeError on 3.12), before the input is read or anything is created."""
    loop = tmp_path / "loop"
    try:
        loop.symlink_to(loop)
    except OSError as exc:  # Windows without the symlink privilege
        pytest.skip(f"no symlinks here: {exc}")
    read: list[LogEntry] = []

    def items() -> Iterator[LogEntry]:
        read.append(_entry())
        yield _entry()

    with pytest.raises(OSError, match="loop"):
        export_logs(items(), loop, format="text")

    assert read == []
    assert [path.name for path in tmp_path.iterdir()] == ["loop"]


def test_read_only_destination_is_refused(tmp_path: Path) -> None:
    """A read-only file stays one: PermissionError before the input is read, on
    every platform, though POSIX lets a replace pass the file's own mode (Windows would
    refuse the replace)."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")
    dest.chmod(stat.S_IREAD)
    if os.access(dest, os.W_OK):
        pytest.skip("this user (root) writes to read-only files")
    read: list[LogEntry] = []

    def items() -> Iterator[LogEntry]:
        read.append(_entry())
        yield _entry()

    try:
        with pytest.raises(PermissionError, match=r"out\.txt"):
            export_logs(items(), dest, format="text")
        assert read == []
        assert dest.read_bytes() == b"previous"
        assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]
    finally:
        dest.chmod(stat.S_IREAD | stat.S_IWRITE)  # Windows cannot remove it otherwise


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes")
def test_replacing_keeps_the_destination_mode(tmp_path: Path) -> None:
    """A replaced file keeps the mode it had."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")
    dest.chmod(0o640)

    export_logs([_entry()], dest, format="text")

    assert stat.S_IMODE(dest.stat().st_mode) == 0o640


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes")
@pytest.mark.parametrize(
    ("mode", "during"),
    [(0o600, 0o600), (0o640, 0o640), (0o664, 0o644)],
    ids=["private", "group", "wider-than-umask"],
)
def test_temporary_file_is_no_wider_than_the_file_it_replaces(
    tmp_path: Path, mode: int, during: int
) -> None:
    """During the whole write, so a private file's new content stays private. The
    umask narrows what is created; the final mode is still the destination's."""
    dest = tmp_path / "out.log"
    dest.write_bytes(b"previous")
    dest.chmod(mode)
    seen: list[int] = []

    def items() -> Iterator[LogEntry]:
        (temporary,) = (path for path in tmp_path.iterdir() if path != dest)
        seen.append(stat.S_IMODE(temporary.stat().st_mode))
        yield _entry()

    previous = os.umask(0o022)
    try:
        export_logs(items(), dest, format="text")
    finally:
        os.umask(previous)

    assert seen == [during]
    assert dest.read_bytes() == b"m\n"
    assert stat.S_IMODE(dest.stat().st_mode) == mode


def test_file_system_without_chmod_does_not_cost_the_export(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keeping the mode is best effort: a file system that refuses it (a network
    share, FAT) still gets the new content, and nothing is left behind."""
    dest = tmp_path / "out.txt"
    dest.write_bytes(b"previous")

    def refuse(self: pathlib.Path, mode: int, **options: object) -> None:
        del self, mode, options
        raise PermissionError(1, "no chmod here")

    monkeypatch.setattr(pathlib.Path, "chmod", refuse)

    export_logs([_entry()], dest, format="text")

    assert dest.read_bytes() == b"m\n"
    assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX file modes")
def test_new_file_gets_the_umask_mode(tmp_path: Path) -> None:
    """A new file has the mode any ``open()`` would give it, not a private
    temporary file's 0600: a CI artifact stays readable."""
    dest = tmp_path / "out.txt"
    previous = os.umask(0o027)
    try:
        export_logs([_entry()], dest, format="text")
    finally:
        os.umask(previous)

    assert stat.S_IMODE(dest.stat().st_mode) == 0o640


def test_special_file_destination_is_refused(tmp_path: Path) -> None:
    """A FIFO, like a device node, cannot be replaced by a regular file without
    losing what it is: OSError, and it stays."""
    if sys.platform == "win32":
        pytest.skip("POSIX special files")
    dest = tmp_path / "fifo"
    os.mkfifo(dest)

    with pytest.raises(OSError, match="regular file"):
        export_logs([_entry()], dest, format="text")

    assert stat.S_ISFIFO(dest.lstat().st_mode)
    assert [path.name for path in tmp_path.iterdir()] == ["fifo"]


@pytest.mark.skipif(sys.platform == "win32", reason="MAX_PATH, not the name limit")
def test_longest_file_name_still_works(tmp_path: Path) -> None:
    """The temporary file's name does not grow with the destination's, so a
    name at the file system's limit works (a long parametrized test id)."""
    dest = tmp_path / ("x" * 255)

    export_logs([_entry()], dest, format="text")

    assert dest.read_bytes() == b"m\n"
    assert [path.name for path in tmp_path.iterdir()] == [dest.name]


# --- a destination that names no file -------------------------------------------

BEFORE = "18 bytes of a file"


@pytest.mark.parametrize("end", ["/", "/.", "//", "/./", os.sep, os.sep + "."])
@pytest.mark.parametrize("there", [True, False], ids=["file", "nothing"])
def test_a_destination_that_names_a_directory_is_refused(
    tmp_path: Path, end: str, *, there: bool
) -> None:
    """``result.jsonl/`` cannot be opened as a file, so the file of that name
    without the slash stays, and none is made."""
    file = tmp_path / "result.jsonl"
    if there:
        file.write_text(BEFORE)
    with pytest.raises(OSError, match=r"result\.jsonl"):
        export_logs(untouched(), str(file) + end)
    assert [path.name for path in tmp_path.iterdir()] == ["result.jsonl"] * there
    assert not there or file.read_text() == BEFORE


@pytest.mark.parametrize("name", [".", "..", "sub/.."])
def test_a_destination_of_dots_is_refused(tmp_path: Path, name: str) -> None:
    (tmp_path / "sub").mkdir()
    with pytest.raises(OSError, match=r"\S"):
        export_logs(untouched(), f"{tmp_path}{os.sep}{name}")
    assert [path.name for path in tmp_path.iterdir()] == ["sub"]


@pytest.mark.skipif(sys.platform == "win32", reason="Windows drops missing\\.. itself")
@pytest.mark.parametrize("there", [True, False], ids=["file", "nothing"])
def test_a_missing_directory_before_two_dots_is_an_error(
    tmp_path: Path, *, there: bool
) -> None:
    """Opening ``missing/../result.jsonl`` fails, so the export does as well."""
    file = tmp_path / "result.jsonl"
    if there:
        file.write_text(BEFORE)
    with pytest.raises(FileNotFoundError):
        export_logs(untouched(), f"{tmp_path}/missing/../result.jsonl")
    assert [path.name for path in tmp_path.iterdir()] == ["result.jsonl"] * there
    assert not there or file.read_text() == BEFORE


@pytest.mark.skipif(sys.platform == "win32", reason="links need a privilege there")
@pytest.mark.parametrize("there", [True, False], ids=["file", "nothing"])
@pytest.mark.parametrize(
    "named", ["missing/../result.jsonl", "result.jsonl/", "result.jsonl/."]
)
@pytest.mark.parametrize("links", [1, 2])
def test_a_link_that_cannot_be_opened_writes_nothing(
    tmp_path: Path, named: str, links: int, *, there: bool
) -> None:
    """A link is held to the same rule, wherever it is on the way."""
    file = tmp_path / "result.jsonl"
    if there:
        file.write_text(BEFORE)
    (tmp_path / "link1").symlink_to(named)
    (tmp_path / "link2").symlink_to("link1")
    with pytest.raises(OSError, match=r"\S"):
        export_logs(untouched(), tmp_path / f"link{links}")
    left = {"link1", "link2"} | ({"result.jsonl"} if there else set())
    assert {path.name for path in tmp_path.iterdir()} == left
    assert not there or file.read_text() == BEFORE


@pytest.mark.skipif(sys.platform == "win32", reason="links need a privilege there")
def test_a_link_in_another_directory_is_followed_from_there(tmp_path: Path) -> None:
    (tmp_path / "sub").mkdir()
    (tmp_path / "sub" / "link").symlink_to("../result.jsonl")
    (tmp_path / "outer").symlink_to("sub/link")
    assert export_logs([], tmp_path / "outer") == 0
    assert (tmp_path / "result.jsonl").read_text() == ""
    assert (tmp_path / "outer").is_symlink()
    assert (tmp_path / "sub" / "link").is_symlink()


@pytest.mark.parametrize("form", ["sub/../result.jsonl", "./result.jsonl"])
def test_dots_inside_a_valid_destination_still_work(tmp_path: Path, form: str) -> None:
    (tmp_path / "sub").mkdir()
    file = tmp_path / "result.jsonl"
    file.write_text(BEFORE)
    assert export_logs([], f"{tmp_path}/{form}") == 0
    assert file.read_text() == ""


@pytest.mark.skipif(sys.platform != "win32", reason="a drive and streams: Windows")
def test_a_name_with_a_drive_in_it_never_names_the_file_without_it(
    tmp_path: Path,
) -> None:
    file = tmp_path / "result.jsonl"
    file.write_text(BEFORE)
    with contextlib.suppress(OSError):
        export_logs([], f"{tmp_path}\\{tmp_path.drive}result.jsonl")
    assert file.read_text() == BEFORE


@pytest.mark.skipif(sys.platform == "win32", reason="links need a privilege there")
def test_a_link_to_a_file_that_is_not_there_yet_still_works(tmp_path: Path) -> None:
    link = tmp_path / "link"
    link.symlink_to("new.jsonl")
    assert export_logs([], link) == 0
    assert link.is_symlink()
    assert (tmp_path / "new.jsonl").read_text() == ""


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX limits the given text")
@pytest.mark.parametrize("there", [True, False], ids=["file", "nothing"])
def test_a_destination_too_long_to_open_is_refused(
    tmp_path: Path, *, there: bool
) -> None:
    """Without its ``./`` parts it would name the file, but it cannot be opened."""
    file = tmp_path / "result.jsonl"
    if there:
        file.write_text(BEFORE)
    parts = "./" * (
        (_path_limit(tmp_path) - len(os.fsencode(tmp_path)) - 4) // 2
    )  # its directory still fits
    with pytest.raises(OSError, match=r"result\.jsonl") as refused:
        export_logs(untouched(), f"{tmp_path}/{parts}result.jsonl")
    assert refused.value.errno == errno.ENAMETOOLONG
    assert [path.name for path in tmp_path.iterdir()] == ["result.jsonl"] * there
    assert not there or file.read_text() == BEFORE


@pytest.mark.skipif(sys.platform == "win32", reason="links need a privilege there")
@pytest.mark.parametrize("links", [39, 40, 41, 60])
@pytest.mark.parametrize("there", [True, False], ids=["file", "nothing"])
def test_a_long_row_of_links_goes_as_far_as_the_system_follows_it(
    tmp_path: Path, links: int, *, there: bool
) -> None:
    file = tmp_path / "result.jsonl"
    if there:
        file.write_text(BEFORE)
    named = "result.jsonl"
    for number in range(links):
        (tmp_path / f"link{number}").symlink_to(named)
        named = f"link{number}"
    try:
        (tmp_path / named).stat()
    except FileNotFoundError:
        accepted = True
    except OSError:
        accepted = False
    else:
        accepted = True
    if accepted:
        assert export_logs([], tmp_path / named) == 0
        assert file.read_text() == ""
    else:
        with pytest.raises(OSError, match=named) as refused:
            export_logs(untouched(), tmp_path / named)
        assert refused.value.errno == errno.ELOOP
        assert file.exists() == there


@pytest.mark.skipif(sys.platform == "win32", reason="links need a privilege there")
def test_a_long_destination_over_a_relative_link_still_works(tmp_path: Path) -> None:
    """The link's text does not add to the length of the path."""
    (tmp_path / "link").symlink_to("./" * 50 + "new.jsonl")
    parts = "./" * ((_path_limit(tmp_path) - len(os.fsencode(tmp_path)) - 8) // 2)
    assert export_logs([], f"{tmp_path}/{parts}link") == 0
    assert (tmp_path / "new.jsonl").read_text() == ""


def _path_limit(directory: Path) -> int:
    """The most bytes a path may have; Windows limits what the path names instead."""
    if sys.platform == "win32":
        pytest.skip("POSIX limits the given text")
    return os.pathconf(directory, "PC_PATH_MAX")


def untouched() -> Iterator[LogEntry]:
    """An input that must not be read: the destination is checked first."""
    pytest.fail("the input was read")
    yield  # a generator
