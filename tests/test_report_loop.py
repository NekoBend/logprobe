"""The feeder's two loops agree on everything but the crash reports.

`Feeder._process` (no ``Crash(report=True)`` term) and
`Feeder._process_reports` repeat the same per-line steps, kept apart so that
the loop without a report term pays nothing for the reports. Here both run
over the same recorded lines, cut into reads in several ways, with
conditions without a report term: the report loop is given `CrashReports`
that never see a head, so it must hand on exactly what the plain loop hands
on, in the same order and around the same gaps and markers, and count the
same. Their queue charges follow different rules (see `logprobe._reports`)
and are not compared.
"""

from __future__ import annotations

import random
from dataclasses import replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import Crash, Gap, Level, Message, Tag
from logprobe._feed import Feeder, MarkerArrived, new_marker
from logprobe._reports import CrashReports
from tests.device_facts import body, level_dir, load

if TYPE_CHECKING:
    from logprobe import Condition, LogEntry

SERIAL = "emu"
LIMIT = 4096


def recorded() -> dict[str, bytes]:
    found: dict[str, bytes] = {}
    for level in (24, 36):
        for key in ("C07", "C02", "C06", "C03"):
            rec = load(level_dir(level), key)
            lines = [
                line
                for step in rec["steps"]
                if "logcat" in step["argv"] and "uid" in step["argv"]
                for line in body(step["stdout"])
            ]
            found[f"api{level}-{key}"] = "".join(f"{x}\n" for x in lines).encode()
    return found


INPUTS = recorded()


def extras(token: str) -> bytes:
    """Lines for the rarer steps: a marker, a long line, a divider, junk."""
    at = "2026-11-18 05:30:00.000000 +0000  1000   500   500"
    return "".join(
        [
            f"{at} I logprobe: {token}\n",
            f"{at} E AndroidRuntime: {'x' * (LIMIT + 30)}\n",
            "--------- beginning of crash\n",
            "not a log line\n",
            f"{at} F DEBUG   : a frame\n",
            f"{at} I chatty  : uid=1000(system) expire 2 lines\n",
        ]
    ).encode()


def cuts(data: bytes, seed: int) -> dict[str, list[bytes]]:
    lfs = [i for i, byte in enumerate(data) if byte == 0x0A]
    layouts = {"whole": [data]}
    for lf in lfs[:: max(1, len(lfs) // 12)]:
        layouts[f"after-{lf}"] = [data[: lf + 1], data[lf + 1 :]]
        layouts[f"before-{lf}"] = [data[:lf], data[lf:]]
        layouts[f"inside-{lf}"] = [data[: max(1, lf - 9)], data[max(1, lf - 9) :]]
    rng = random.Random(seed)  # noqa: S311  (fixed layouts, not secrets)
    for n in range(6):
        points = sorted(rng.sample(range(1, len(data)), 5))
        layouts[f"random-{n}"] = [
            data[a:b] for a, b in zip([0, *points], [*points, len(data)], strict=True)
        ]
    return {name: [p for p in pieces if p] for name, pieces in layouts.items()}


CONDITIONS = [
    None,
    Tag("DEBUG", "AndroidRuntime", "chatty"),
    Level >= "W",
    Message.contains("settings"),
    Crash(),
    Crash(package="com.android.settings") | Tag("tombstoned"),
]


def report_loop(feeder: Feeder) -> Feeder:
    """Make ``feeder`` run the report loop, with reports that never open."""
    feeder._reporting = True
    feeder._reports = CrashReports(SERIAL, lambda _entry: False)
    return feeder


class _Replay:
    """A resume check that drops the first ``count`` lines, then reports a gap."""

    def __init__(self, count: int) -> None:
        self.count = count
        self.finished = False

    def admit(self, _line: object, _logged_at: object) -> bool:
        self.count -= 1
        self.finished = self.count < 0
        return self.finished

    def gap(self) -> Gap:
        return Gap(SERIAL, "continuity_unknown", "released", datetime.now(UTC), None)

    def end(self) -> None:
        self.finished = True

    def gap_unfinished(self) -> Gap:
        return self.gap()


# Stands for the host clock, which differs between the two feeders.
HOST_TIME = datetime(2000, 1, 1, tzinfo=UTC)


def iso(moment: datetime | None) -> str | None:
    """A time with its offset: equal datetimes in other zones compare equal."""
    return None if moment is None else moment.isoformat()


def shown(item: Any) -> Any:  # noqa: ANN401
    """The whole record, with the host clock's readings replaced, and the
    device times as text too, so that their offsets are compared."""
    if isinstance(item, MarkerArrived):
        return item
    if isinstance(item, Gap):
        return (replace(item, detected_at=HOST_TIME), iso(item.start_at))
    entry: LogEntry = item
    if entry.time_source == "host":
        return (replace(entry, logged_at=HOST_TIME), None)
    return (entry, iso(entry.logged_at))


def run(feeder: Feeder, reads: list[bytes], *, token: str, replay: int) -> list[Any]:
    """Each read's output in order, then the counters; a reconnect halfway."""
    feeder.expect(token)
    out: list[Any] = []
    for number, read in enumerate(reads):
        if number == len(reads) // 2 and replay:
            feeder.begin_connection(_Replay(replay))
        items = [
            shown(item)
            for chunk in feeder.feed(read)
            for segment in chunk.segments
            for item in (segment if type(segment) is list else [segment])
        ]
        out.append(items)
    out.append(
        [
            feeder.lines,
            feeder.entries,
            feeder.unparsed,
            feeder.truncated,
            feeder.duplicates,
            feeder.markers,
            feeder.gaps,
            feeder.lost,
            feeder.reconnects,
            iso(feeder.cursor),
            feeder.history_bytes,
            feeder.history_lines,
            # The framed lines kept for a resume, by read, in order.
            [
                (
                    group.lines,
                    [iso(time) for time in group.times],
                    iso(group.cursor),
                    group.nbytes,
                    group.nlines,
                )
                for group in feeder._history
            ],
            iso(feeder.short_until),
            feeder.arrived,
        ]
    )
    return out


@pytest.mark.parametrize("name", sorted(INPUTS))
@pytest.mark.parametrize("where", CONDITIONS, ids=repr)
def test_both_loops_hand_on_and_count_the_same(
    name: str, where: Condition | None
) -> None:
    token = new_marker("start")
    data = INPUTS[name] + extras(token)
    for layout, reads in cuts(data, seed=len(data)).items():
        for since, replay in (
            (None, 0),
            (datetime(2026, 11, 18, 5, 14, tzinfo=UTC), 3),
        ):
            plain = Feeder(SERIAL, condition=where, max_line_bytes=LIMIT, since=since)
            twin = report_loop(
                Feeder(SERIAL, condition=where, max_line_bytes=LIMIT, since=since)
            )
            assert not plain.reporting
            expected = run(plain, reads, token=token, replay=replay)
            got = run(twin, reads, token=token, replay=replay)
            assert got == expected, (layout, since, replay)


def test_the_twin_really_runs_the_report_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []
    original = Feeder._process_reports

    def counting(self: Feeder, *args: Any, **kwargs: Any) -> Any:  # noqa: ANN401
        calls.append(1)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(Feeder, "_process_reports", counting)
    twin = report_loop(Feeder(SERIAL, condition=Tag("x")))
    twin.feed(INPUTS["api36-C07"])
    assert calls == [1]
