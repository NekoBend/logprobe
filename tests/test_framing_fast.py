"""Bulk framing has the same boundaries and result type as single lines."""

import pytest

from logprobe._framing import FramedLine, Framer


@pytest.mark.parametrize("prefix", [b"abcd", b"abcd\r", b"x" * 16, b"x" * 17])
def test_whole_lines_between_two_partial_lines(prefix: bytes) -> None:
    """A small read can still finish a cut line or tip one over the cap."""
    framer = Framer(16)
    lines = framer.feed(prefix)
    lines += framer.feed(b"z\na\n\nb\xff\nlast")
    assert all(type(line) is FramedLine for line in lines)
    assert lines == [
        FramedLine((prefix + b"z")[:16], truncated=len(prefix) >= 16),
        FramedLine(b"a"),
        FramedLine(b""),
        FramedLine(b"b\xff"),
    ]
    assert framer.open_bytes == 4
    assert framer.finish() == [FramedLine(b"last")]
