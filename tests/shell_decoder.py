"""adbwire's shell decoder with logprobe's errors, in the forms the tests read."""

from __future__ import annotations

from typing import TYPE_CHECKING

from logprobe import _adb

if TYPE_CHECKING:
    from adbwire.shellv2 import ShellPiece

    from logprobe import LogprobeError


class Decoder:
    """`ShellV2Decoder` whose errors went through `broken_protocol`."""

    def __init__(self) -> None:
        self.wire = _adb.ShellV2Decoder()

    def feed_pieces(
        self, data: bytes
    ) -> tuple[list[ShellPiece], int | None, LogprobeError | None]:
        """The pieces, the exit status and the error that ``data`` gives."""
        pieces, status, error = self.wire.feed(data)
        broken = None if error is None else _adb.broken_protocol(error)
        return pieces, status, broken

    def feed(self, data: bytes) -> tuple[bytes, bytes, int | None]:
        """The stdout, the stderr and the exit status; an error is raised."""
        pieces, status, error = self.feed_pieces(data)
        if error is not None:
            raise error
        out = b"".join(piece for kind, piece, _ in pieces if kind == "stdout")
        err = b"".join(piece for kind, piece, _ in pieces if kind == "stderr")
        return out, err, status
