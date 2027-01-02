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


@pytest.mark.parametrize("longest", [b"x" * 15, b"x" * 16, b"x" * 16 + b"\r\r"])
def test_a_read_over_the_cap_with_lines_that_fit(longest: bytes) -> None:
    """The cap is for a line: a longer read of short lines loses nothing."""
    framer = Framer(16)
    lines = framer.feed(b"a\r\n" * 10 + longest + b"\n\nb\n")
    assert all(type(line) is FramedLine for line in lines)
    assert lines == [
        *[FramedLine(b"a")] * 10,
        FramedLine(longest.rstrip(b"\r")),
        FramedLine(b""),
        FramedLine(b"b"),
    ]


def test_one_line_over_the_cap_is_cut_and_the_others_stay_whole() -> None:
    """A line that is too long does not change the lines around it."""
    framer = Framer(16)
    assert framer.feed(b"a\n" + b"x" * 17 + b"\r\nb\n") == [
        FramedLine(b"a"),
        FramedLine(b"x" * 16, truncated=True),
        FramedLine(b"b"),
    ]
