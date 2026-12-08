"""The resume check with ``since``: lines from before it are inert.

For every small history, carried flags, ``since`` and replay order, what the
check lets through with ``since`` (the delivered lines, where gaps come, and
replayed lines it fails to drop) equals what it lets through without
``since`` on the same replay with the unread lines from before ``since``
removed. Whether a gap comes at once or only at the idle limit may differ.
"""

from __future__ import annotations

import itertools
from datetime import UTC, datetime, timedelta

import pytest

from logprobe._framing import FramedLine
from logprobe._resume import ResumeCheck, ResumeFlags

BASE = datetime(2026, 11, 16, 3, 0, 0, tzinfo=UTC)
CURSOR, START = 5.0, 4.0
#: Lines not read before the disconnect: from before since, before the replay
#: start, between the start and since, and after the cursor.
UNREAD = {"C": 0.9, "X": 1.5, "Y": 3.0, "W": 4.25, "Z": 4.5, "D": 6.0}
#: Lines read before the disconnect.
HISTORIES = [
    {"A": 5.0},
    {"A": 5.0, "B": 2.0},
    {"A": 5.0, "E": 4.5, "B": 2.0, "G": 1.0},
    {"A": 5.0, "F": 5.0, "B": 2.0},
]
FLAGS = [None, ResumeFlags(short=True), ResumeFlags(older_unread=True)]


def _at(seconds: float) -> datetime:
    return BASE + timedelta(seconds=seconds)


def _outcome(
    history: dict[str, float],
    since: float | None,
    flags: ResumeFlags | None,
    replay: list[str],
) -> list[str]:
    check = ResumeCheck(
        serial="a",
        cursor=_at(CURSOR),
        start=_at(START),
        expected={n.encode(): 1 for n, t in history.items() if t >= START},
        older={n.encode(): 1 for n, t in history.items() if t < START},
        cause="released",
        detected_at=_at(10),
        flags=flags,
        since=None if since is None else _at(since),
    )
    times = {**UNREAD, **history}
    out: list[str] = []
    for name in replay:
        moment = times[name]
        admitted = check.admit(FramedLine(name.encode()), _at(moment))
        if check.finished and not any(e.startswith("gap") for e in out):
            gap = check.gap()
            if gap is not None:
                out.append(f"gap {gap.reason}")
        if admitted and (since is None or moment >= since):
            out.append(name)
        elif admitted and name in history:
            out.append(f"again {name}")  # read before and not dropped
    if not check.finished:
        check.end()  # the idle limit
        gap = check.gap()
        if gap is not None:
            out.append(f"gap {gap.reason}")
    return out


@pytest.mark.parametrize("since", [1.234567, 2.5, 4.5])
def test_lines_from_before_since_do_not_change_what_the_check_lets_through(
    since: float,
) -> None:
    early = {name for name, moment in UNREAD.items() if moment < since}
    checked = 0
    for history, flags in itertools.product(HISTORIES, FLAGS):
        pool = [*history, *UNREAD]
        for length in range(5):
            for replay in itertools.permutations(pool, length):
                got = _outcome(history, since, flags, list(replay))
                want = _outcome(
                    history, None, flags, [n for n in replay if n not in early]
                )
                # A line read before but from before since was never delivered.
                want = [
                    f"again {e}" if e in history and history[e] < since else e
                    for e in want
                ]
                assert got == want, (history, flags, replay)
                checked += 1
    assert checked > 10_000
