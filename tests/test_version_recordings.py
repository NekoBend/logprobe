"""The recordings of further Android versions (``C14_version_formats.json``).

``tests/fixtures/device/api<level>/C14_version_formats.json`` holds, for each
of API 26 to 35 and 37 (``google_apis`` x86_64 emulators): ``logcat -d -t 40``
in each ``-v`` format, ``logcat -d -t N -v threadtime -s lpTail:V`` for N = 1,
2 and 4 after three messages of three lines each, the package lists, and a
selection of one ``logcat -d -b all`` dump taken after the preinstalled clock
app ``com.google.android.deskclock`` had an ANR, a native crash and a Java
crash.

The expected values are found here with patterns written from logcat's
format strings (and ``tests/device_facts.py``), not with the library: each
format's fields, the records of the ``-t`` output by their header, the app's
lines by their uid column, the ANR and Java reports by their header and the
native report by the crash handler's pid and tid. They are checked against
`parse_lines`, `select` and ``Device.dump`` through the fake adb server.
"""

from __future__ import annotations

import io
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import pytest

from logprobe import Anr, App, Crash, LogEntry, parse_lines, select
from logprobe._attribution.commands import (
    Listed,
    parse_dumpsys_packages,
    read_pm_list,
)
from tests.device_facts import (
    ALL_LEVELS,
    LEVELS,
    LIVE_LINE,
    body,
    level_dir,
    levels_with,
    load,
    step,
)
from tests.test_dump import device as device
from tests.test_dump import script
from tests.test_dump import streams as streams

if TYPE_CHECKING:
    from logprobe import Device
    from tests.fake_adb_server import FakeAdbServer

pytestmark = pytest.mark.filterwarnings("error::ResourceWarning")

C14_LEVELS = levels_with("C14")
PKG = "com.google.android.deskclock"
PM = "pm list packages -U"
SDK = "getprop ro.build.version.sdk"
RECORDED_YEAR = 2026
# logcat's log ids, in the bit order of a reader's logMask.
LOG_IDS = ("main", "radio", "events", "system", "crash", "stats", "security", "kernel")
READER = re.compile(
    r"logdr: UID=0 GID=0 PID=\d+ n tail=(\d+) logMask=([0-9a-f]+) pid=(\d+) "
)

# The format each fmt_* step was printed in, as `parse_lines` names it. "time"
# and "long" are no format of logprobe's: read as threadtime, their lines are
# unparsed entries.
FORMAT = {
    "threadtime": "threadtime",
    "brief": "brief",
    "process": "process",
    "tag": "tag",
    "raw": "raw",
    "time": "threadtime",
    "long": "threadtime",
    "full": "threadtime",
    "epoch": "threadtime",
}
UNREAD = {"time", "long"}
_FIELDS = r"(?P<level>[VDIWEF]) (?P<tag>.*?) *: (?P<msg>.*)$"
PATTERN = {
    "threadtime": re.compile(
        r"^(?P<date>\d\d-\d\d) (?P<time>\d\d:\d\d:\d\d\.\d{3}) +(?P<pid>\d+) "
        rf"+(?P<tid>\d+) {_FIELDS}"
    ),
    "full": LIVE_LINE,
    "epoch": re.compile(
        r"^ *(?P<seconds>\d+)\.(?P<usec>\d{6}) +(?P<uid>\S+) +(?P<pid>\d+) "
        rf"+(?P<tid>\d+) {_FIELDS}"
    ),
    "brief": re.compile(
        r"^(?P<level>[VDIWEF])/(?P<tag>.*?) *\( *(?P<pid>\d+)\): (?P<msg>.*)$"
    ),
    # The tag is the text in the last "  (" ... ")".
    "process": re.compile(
        r"^(?P<level>[VDIWEF])\( *(?P<pid>\d+)\) (?P<msg>.*)  \((?P<tag>.*)\)$"
    ),
    "tag": re.compile(r"^(?P<level>[VDIWEF])/(?P<tag>.*?) *: (?P<msg>.*)$"),
}


def recording(level: int) -> dict[str, Any]:
    return load(level_dir(level), "C14")


def text_entries(lines: list[str], fmt: str = "threadtime") -> list[LogEntry]:
    """The entries of ``lines`` as `parse_lines` reads them."""
    text = io.StringIO("".join(f"{line}\n" for line in lines))
    return list(parse_lines(text, format=fmt, year=RECORDED_YEAR))


def wire(lines: list[str]) -> bytes:
    return "".join(f"{line}\n" for line in lines).encode()


def raws(found: list[LogEntry]) -> list[str]:
    return [e.raw for e in found]


def header(found: re.Match[str]) -> tuple[str, ...]:
    """Time to the microsecond, pid, tid, level and tag."""
    return tuple(found[k] for k in ("date", "time", "pid", "tid", "level", "tag"))


def expected_fields(name: str, m: re.Match[str]) -> dict[str, object]:
    """The entry fields the line ``m`` of format ``name`` should give."""
    groups = m.groupdict()
    fields: dict[str, object] = {
        "level": m["level"],
        "tag": m["tag"],
        "message": m["msg"],
    }
    fields |= {key: int(groups.get(key) or 0) for key in ("pid", "tid")}
    if name == "threadtime":
        # Naive: the line has no zone.
        stamp = f"{RECORDED_YEAR}-{m['date']}T{m['time']}"
        fields["logged_at"] = datetime.fromisoformat(stamp)
    elif name == "full":
        stamp = f"{m['date']} {m['time']} {m['zone']}"
        fields["logged_at"] = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S.%f %z")
    elif name == "epoch":
        at = datetime.fromtimestamp(int(m["seconds"]), UTC)
        fields["logged_at"] = at + timedelta(microseconds=int(m["usec"]))
    if name in {"full", "epoch"}:
        fields["uid_raw"] = m["uid"]
    return fields


# --- the levels -----------------------------------------------------------------------


def test_every_level_directory_is_picked_up() -> None:
    assert C14_LEVELS == (26, 28, 29, 30, 31, 32, 33, 34, 35, 37)
    assert tuple(sorted({*LEVELS, *C14_LEVELS})) == ALL_LEVELS
    for level in C14_LEVELS:
        rec = recording(level)
        assert rec["device"]["ro.build.version.sdk"] == str(level)
        assert step(rec, "props")["stdout"][0] == str(level)


# --- the formats ----------------------------------------------------------------------


def test_time_and_long_are_no_format_of_logprobe() -> None:
    for fmt in UNREAD:
        with pytest.raises(ValueError, match=fmt):
            parse_lines([], format=fmt)


@pytest.mark.parametrize("level", C14_LEVELS)
def test_each_format_reads_as_documented(level: int) -> None:
    """Every kept line of each format gives the fields its pattern finds.

    Dividers give no entry. ``time`` and ``long`` lines (blank ones included)
    are unparsed entries when read as threadtime.
    """
    rec = recording(level)
    for name, fmt in FORMAT.items():
        lines = step(rec, f"fmt_{name}")["stdout"]
        entries = text_entries(lines, fmt)
        assert raws(entries) == body(lines), name
        if name in UNREAD:
            assert not any(e.parsed for e in entries), name
            continue
        assert all(e.parsed for e in entries), name
        for entry in entries:
            if name == "raw":
                expected: dict[str, object] = {
                    "level": "I", "tag": "", "message": entry.raw, "pid": 0, "tid": 0,
                }  # fmt: skip
            else:
                m = PATTERN[name].match(entry.raw)
                assert m is not None, (name, entry.raw)
                expected = expected_fields(name, m)
            got = {key: getattr(entry, key) for key in expected}
            assert got == expected, (name, entry.raw)
            assert entry.time_source == (
                "device" if "logged_at" in expected else "host"
            )


# --- logcat -t N ----------------------------------------------------------------------


def records_of(entries: list[LogEntry]) -> list[list[str]]:
    """The messages of ``entries`` grouped by header, in order."""
    grouped: dict[tuple[object, ...], list[str]] = {}
    for e in entries:
        grouped.setdefault((e.logged_at, e.pid, e.tid, e.tag), []).append(e.message)
    return list(grouped.values())


def raw_records(lines: list[str], fmt: str = "threadtime") -> list[list[str]]:
    """The messages of ``lines`` in runs of one header, found without the library."""
    runs: list[tuple[tuple[str, ...], list[str]]] = []
    for line in body(lines):
        m = PATTERN[fmt].match(line)
        assert m is not None, line
        if runs and runs[-1][0] == header(m):
            runs[-1][1].append(m["msg"])
        else:
            runs.append((header(m), [m["msg"]]))
    return [messages for _, messages in runs]


@pytest.mark.parametrize("level", C14_LEVELS)
def test_tail_prints_whole_records_of_the_last_n(level: int) -> None:
    """``-t N`` gives at most N records, each with all its lines.

    Each ``log -t lpTail`` of a three-line message wrote one record: the
    dump holds three records of three lines that share a header. ``-t N``
    printed the last k of them with k <= N; fewer than N where other writers'
    records were among the last N, as the tag filter came after the count.
    """
    rec = recording(level)
    facts = rec["facts"]["tail"]
    dumped = [
        e for e in text_entries(step(rec, "logcat_all")["stdout"]) if e.tag == "lpTail"
    ]
    written = [[f"rec{n} line{k}" for k in (1, 2, 3)] for n in (1, 2, 3)]
    assert records_of(dumped) == written
    raw_dump = [
        line
        for line in step(rec, "logcat_all")["stdout"]
        if (m := PATTERN["full"].match(line)) and m["tag"] == "lpTail"
    ]
    assert raw_records(raw_dump, "full") == written
    assert (facts["records_written"], facts["lines_per_record"]) == (3, 3)
    for n in (1, 2, 4):
        tail_step = step(rec, f"tail_{n}")
        assert tail_step["argv"] == [
            *("logcat", "-d", "-t", str(n), "-v", "threadtime", "-s", "lpTail:V")
        ]
        lines = tail_step["stdout"]
        printed = raw_records(lines)
        assert printed == records_of(text_entries(lines))
        assert len(printed) <= min(n, 3)
        assert printed == written[len(written) - len(printed) :]
        names = [messages[0].split()[0] for messages in printed]
        assert facts["printed"][str(n)]["records"] == sorted(names)
        assert facts["printed"][str(n)]["lines"] == 3 * len(printed)

    # The readers' requests, logged by logd in the kernel buffer: the count
    # and the buffers, never the tag filter. The buffers are those logcat -g
    # lists for the default set.
    readers = [
        found.groups()
        for line in step(rec, "logcat_all")["stdout"]
        if (found := READER.search(line))
    ]
    if level == 26:
        assert readers == []
        assert facts["reader_log_mask"] is None
        return
    assert sorted(tail for tail, _, _ in readers) == ["1", "2", "4"]
    assert {reader_pid for _, _, reader_pid in readers} == {"0"}
    (mask,) = {mask for _, mask, _ in readers}
    assert facts["reader_log_mask"] == mask
    bits = int(mask, 16)
    read = [name for i, name in enumerate(LOG_IDS) if bits >> i & 1]
    assert read == [line.split(":", 1)[0] for line in step(rec, "buffers")["stdout"]]


# --- the package lists ----------------------------------------------------------------


@pytest.mark.parametrize("level", C14_LEVELS)
def test_pm_list_u_is_supported_and_read(level: int) -> None:
    rec = recording(level)
    facts = rec["facts"]
    pm = step(rec, "pm_list_packages_U")["stdout"]
    outcome = read_pm_list(0, wire(pm), b"")
    assert isinstance(outcome, Listed)
    assert outcome.uids[PKG] == facts["app_uid"]
    assert facts["pm_list_U"] == "supported"
    # dumpsys prints userId= up to API 33 and appId= from API 34.
    record = step(rec, "dumpsys_package_packages")["stdout"]
    key = "userId" if level <= 33 else "appId"
    assert record[1] == f"    {key}={facts['app_uid']}"
    assert facts["dumpsys_uid_key"] == key
    assert parse_dumpsys_packages("\n".join(record)) == {PKG: facts["app_uid"]}


# --- the clock app's reports ----------------------------------------------------------


@dataclass(frozen=True)
class Kinds:
    """The kept ``logcat_all`` lines of one level by kind, each in recorded order."""

    lines: list[str]  # every log line, without the dividers
    own: list[str]  # the lines of the app's uid
    anr: list[str]  # the ANR reports: the header of an "ANR in" line
    anr_later: list[str]  # ActivityManager E lines of that pid and tid, later
    native: list[str]  # DEBUG F lines of the crash handlers' pid and tid
    java: list[str]  # the Java report: the header of the Process: line

    def reports(self, *names: str) -> list[str]:
        keep = {line for name in names for line in getattr(self, name)}
        return [line for line in self.lines if line in keep]

    @property
    def app(self) -> list[str]:
        """What ``App(PKG)`` should deliver."""
        keep = {*self.own, *self.anr, *self.native, *self.java}
        return [line for line in self.lines if line in keep]


def kinds_of(level: int) -> Kinds:
    rec = recording(level)
    lines = body(step(rec, "logcat_all")["stdout"])
    parsed = [LIVE_LINE.match(line) for line in lines]
    assert all(parsed), [line for line, m in zip(lines, parsed, strict=True) if not m]
    found = [m for m in parsed if m is not None]
    anr_in = re.compile(rf"ANR in {re.escape(PKG)}(?:[ (]|$)")
    anr_heads = [
        m
        for m in found
        if (m["tag"], m["level"]) == ("ActivityManager", "E") and anr_in.match(m["msg"])
    ]
    writers = {
        (m["pid"], m["tid"])
        for m in found
        if (m["tag"], m["level"]) == ("DEBUG", "F") and f">>> {PKG} <<<" in m["msg"]
    }
    java_heads = {
        header(m)
        for m in found
        if (m["tag"], m["level"]) == ("AndroidRuntime", "E")
        and m["msg"].startswith(f"Process: {PKG}, ")
    }
    anr = {header(m) for m in anr_heads}
    threads = {header(m)[2:]: (m["date"], m["time"]) for m in anr_heads}

    def is_later(m: re.Match[str]) -> bool:
        at = threads.get(header(m)[2:])
        return at is not None and (m["date"], m["time"]) > at and header(m) not in anr

    uid = str(rec["facts"]["app_uid"])
    return Kinds(
        lines=lines,
        own=[m.string for m in found if m["uid"] == uid],
        anr=[m.string for m in found if header(m) in anr],
        anr_later=[m.string for m in found if is_later(m)],
        native=[
            m.string
            for m in found
            if (m["tag"], m["level"]) == ("DEBUG", "F")
            and (m["pid"], m["tid"]) in writers
        ],
        java=[m.string for m in found if header(m) in java_heads],
    )


@pytest.mark.parametrize("level", C14_LEVELS)
def test_the_recording_holds_the_reports_the_facts_name(level: int) -> None:
    facts = recording(level)["facts"]
    kinds = kinds_of(level)
    kept = facts["kept_lines"]
    assert len(kinds.anr) == kept["anr_report"]
    assert len(kinds.anr_later) == kept.get("anr_report_other_record", 0)
    assert len(kinds.native) == kept["native_report"]
    assert len(kinds.java) == kept["java_report"]
    heads = [LIVE_LINE.match(line) for line in kinds.anr]
    times = [
        m["time"] for m in heads if m is not None and m["msg"].startswith("ANR in ")
    ]
    assert times == [h["time"] for h in facts["anr_headers"]]
    # The crash handler writes the native report under the app's uid.
    assert {w["uid"] for w in facts["native_report_writers"]} == {facts["app_uid"]}
    assert {m["uid"] for m in map(LIVE_LINE.match, kinds.native) if m} == {
        str(facts["app_uid"])
    }
    assert len(facts["java_headers"]) == 1
    assert len(kinds.own) > 10


@pytest.mark.parametrize("level", C14_LEVELS)
def test_app_delivers_its_lines_and_the_whole_reports(
    fake: FakeAdbServer, device: Device, level: int
) -> None:
    rec = recording(level)
    kinds = kinds_of(level)
    logcat = step(rec, "logcat_all")["stdout"]
    fake.answer(SDK, f"{level}\n".encode())
    fake.answer(PM, wire(step(rec, "pm_list_packages_U")["stdout"]))
    script(fake, ("stdout", wire(logcat)))

    got = device.dump(App(PKG))

    assert raws(got) == kinds.app
    assert not set(kinds.anr_later) & set(raws(got))
    # pm list packages -U answered: the list came from it, not from dumpsys.
    commands = [r.command for r in fake.records]
    assert sum(PM in c for c in commands) == 1
    assert not any("dumpsys" in c for c in commands)
    # The ANR term finds the same reports in the parsed text.
    entries = text_entries(logcat)
    assert raws(list(select(entries, Anr(PKG, report=True)))) == kinds.anr


@pytest.mark.parametrize("term", [Crash(report=True), Crash(PKG, report=True)])
@pytest.mark.parametrize("level", C14_LEVELS)
def test_the_crash_term_finds_the_native_and_java_reports(
    level: int, term: Crash
) -> None:
    kinds = kinds_of(level)
    entries = text_entries(step(recording(level), "logcat_all")["stdout"])
    assert kinds.native
    assert kinds.java
    found = raws(list(select(entries, term)))
    assert [line for line in found if line in set(kinds.native)] == kinds.native
    assert [line for line in found if line in set(kinds.java)] == kinds.java
    assert found == kinds.reports("native", "java")
