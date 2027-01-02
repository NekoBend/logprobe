# Filtering with conditions

A condition is a small, immutable test over a `LogEntry`. You build it from
components such as `Level` and `Tag`, combine components with `&`, `|` and
`~`, and pass the result to a dump or a stream. Only the entries that match
are returned or delivered.

```python
import logprobe
from logprobe import Level, Tag, Message

important = (Level >= "W") & Tag("ActivityManager", "WindowManager")

device = logprobe.Device()
for entry in device.dump(important):
    print(entry.level, entry.tag, entry.message)
```

A condition is also a plain callable: `condition(entry)` returns `True` or
`False`. Use that to filter entries you read from a file:

```python
crashes = logprobe.Crash()
for entry in filter(crashes, logprobe.read_file("logcat.txt")):
    print(entry.logged_at, entry.message)
```

## Where conditions are accepted

These take a condition as their `where` argument, and the keyword
shortcuts described [below](#keyword-shortcuts). `where` is the first
argument of the `Device` methods, and the second, after the devices, of
`logprobe.stream()` and `logprobe.astream()`:

- `Device.dump()` and `Device.adump()`
- `logprobe.stream()` and `Device.stream()`
- `logprobe.astream()` and `Device.astream()`

`read_file()` and `parse_lines()` do not filter. Filter their output with
the condition itself, as in the example above, or with
[`select()`](#filtering-entries-already-read-select), which keeps what a dump
with the same condition keeps when all its lines are completed in one read,
crash and ANR reports included.

A condition sees every entry, including entries for lines that did not
parse (`parsed=False`). Such an entry has level `I`, an empty tag and pid 0,
so `Level >= "W"` or a `Tag(...)` test without an empty name removes it. See
[entries.md](entries.md#unparsed-lines).

## Combining conditions

| Expression | Class | Matches when |
|---|---|---|
| `a & b` | `And(a, b)` | every operand matches |
| `a \| b` | `Or(a, b)` | at least one operand matches |
| `~a` | `Not(a)` | the operand does not match |

```python
from logprobe import And, Or, Not, Level, Tag, Pid

noisy = Tag("chatty", "SurfaceFlinger")
cond = (Level >= "I") & ~noisy & (Pid(1234) | Tag("MyApp"))

# The same condition with the classes:
cond = And(Level >= "I", Not(noisy), Or(Pid(1234), Tag("MyApp")))
```

Rules you can rely on:

- Operands are evaluated in written order, and evaluation stops at the first
  decisive one: `And` stops at the first operand that does not match, `Or`
  at the first that matches. Put cheap, selective tests first.
- `And` and `Or` flatten operands of their own kind:
  `And(And(a, b), c)` holds `a, b, c`. The flattened operands are available
  as the `conditions` property; `Not` exposes its operand as `condition`.
- `And()` and `Or()` need at least one operand (`ValueError`). Every operand
  must be a condition; a function or lambda is refused with `TypeError`.
- A condition has no truth value. `a and b`, `a or b`, `not a` and
  `if a:` raise `TypeError`. Use `&`, `|` and `~`.
- `And`, `Or` and `Not` may nest at most 32 levels deep. When you build a
  condition in Python, an `And` directly inside an `And`, or an `Or` inside
  an `Or`, is flattened and does not count; a `Not` inside a `Not` does. A
  deeper condition raises `ValueError`. Long flat chains are fine. For the
  JSON form, see [JSON form](#json-form).
- `a & b` copies the operands of `a`, so building a long chain one operator
  at a time takes quadratic time. For many terms, write `And(*terms)` or
  `Or(*terms)`, and use `Tag(*names)` instead of many `Tag` terms.

## Components

### Level

`Level` is compared with a level letter: `V`, `D`, `I`, `W`, `E` or `F`.
The order is `V < D < I < W < E < F`.

| Condition | Matches |
|---|---|
| `Level >= "W"` | W, E and F |
| `Level > "W"` | E and F |
| `Level <= "D"` | V and D |
| `Level < "D"` | V |
| `Level == "E"` | E only |
| `Level != "V"` | everything but V |

The level must be one upper-case letter from that list; anything else
raises `ValueError` (or `TypeError` when it is not a string). A comparison
that no level can satisfy, such as `Level < "V"`, is valid and never
matches.

`Level == "E"` returns a condition, not a bool, so do not use it in an `if`.

### Tag

`Tag(*names)` matches when the entry's tag is exactly one of the names.
The comparison is case-sensitive and whole-string. At least one name is
required, and every name must be a `str`.

```python
Tag("ActivityManager")
Tag("ActivityManager", "WindowManager", "PackageManager")
```

The tag is compared without logcat's padding. Formats without a tag
(`raw`) and unparsed lines have an empty tag, which matches `Tag("")`.

### Message

`Message.contains(text)` matches when `text` occurs anywhere in the message.
The test is case-sensitive.

`Message.matches(pattern)` matches when the regular expression `pattern`
is found anywhere in the message (`re.search`, not anchored). The pattern is
compiled once, when the condition is made; an invalid pattern raises
`ValueError`. Use inline flags for options:

```python
from logprobe import Message

Message.contains("Displayed ")
Message.matches(r"(?i)timeout after \d+ ms")
Message.matches(r"^Start proc")  # anchor explicitly when you need to
```

The search runs where the entries are filtered: on the reader thread of a
stream, on the event loop with `astream()` and `Device.adump()`, and in the
calling thread for the other functions. Python's `re` has no time limit, so a
pattern that backtracks a lot on a long message (such as `(a+)+$`) holds that
thread until it finishes: a stream's reader does not notice a stop or a kill
meanwhile, and on asyncio the other tasks, timeouts and cancellation wait too.
Keep patterns simple when messages can be long.

### Pid, Tid, Uid

`Pid(*pids)`, `Tid(*tids)` and `Uid(*uids)` match when the entry's `pid`,
`tid` or `uid` is one of the given integers. At least one value is
required; each must be an `int` (a `bool` is refused) with a magnitude below
2**63.

Formats without a process or thread id give `0` for that field, so `Pid(0)`
and `Tid(0)` match those entries. `uid` is `None` unless the line has a
`-v uid` column with a value logprobe can read; an entry without a uid never
matches `Uid(...)`. In lines from a file or text, a uid printed as an
isolated-process name on Android 8 or 9 is read 9000 too low; dumps and
streams read it right. See [entries.md](entries.md#uid-and-uid_raw).

### Crash

`Crash()` and `Crash(package=...)` match the lines Android logs when an app
crashes. They read only the tag, level and message, so they work the same on
live streams, dumps and files.

Both match the line that names the crashed process:

- a Java crash: tag `AndroidRuntime`, level `E`, message starting with
  `Process: <name>, PID: <pid>`;
- a native crash: tag `DEBUG`, level `F`, message starting with
  `pid: <pid>, tid: <tid>, name: <thread>  >>> <name> <<<`, or from
  Android 17 (API 37) on, with the parent pid,
  `pid: <pid>, ppid: <ppid>, tid: <tid>, name: <thread>  >>> <name> <<<`.

`Crash()` matches these lines of any process: every app, and also native
system processes (a tombstone of `/system/bin/surfaceflinger`, say). With
`package`,
`<name>` matches when it equals `package` or starts with `package + ":"`
(a secondary process of the app). So `com.example.app` matches
`com.example.app` and `com.example.app:remote`, but not
`com.example.application`. `package` may itself be a process name such as
`com.example.app:remote`; it then also matches processes whose names
continue it after a `:`.

```python
from logprobe import Crash

Crash()  # any app, Java and native crashes
Crash(package="com.example.app")  # Java and native crashes of one app
Crash(package="com.example.app:remote")  # one process of that app
```

Until this release, `Crash()` matched the `FATAL EXCEPTION: <thread>` line
of a Java crash, the line before `Process:`, and no native crash.

#### The whole report: `report=True`

`Crash(report=True)` (also with `package`) makes a dump or a stream deliver
the other lines of the crash's report too, around each line the term
matched. It works with `Device.dump()`, `Device.adump()`, `stream()`,
`astream()` and the snapshots, all in the same way:

```python
from logprobe import Crash

device.dump(Crash(package="com.example.app", report=True))
```

- Java crash: the lines with the same header as the `Process:` line (the same
  time to the microsecond, pid, tid, level and tag), before it and after it.
  So the `FATAL EXCEPTION` line before it, the exception and its `at` lines
  after it are delivered. The report ends at a line with another header.
- Native crash: the lines with the same pid and tid as the tombstone line,
  tag `DEBUG`, level `F` (the crash handler logs them, so the pid is not the
  app's). Before the tombstone line the report reaches back at most 20 such
  lines, to the `*** *** ***` line. After it, the report ends at a line of
  another pid or tid, or at a line of that pid and tid logged 2 seconds or
  more after the one before it. A line of the same pid and tid with another
  tag or level (the crash handler's own `libc` line, say) does not end the
  report and is not part of it: it is delivered only if the condition
  matches it. With `report=True` a native report includes lines such as
  `Build fingerprint` and `Cmdline`, so more of the device's data is
  received.

Both kinds of report also end at a `Gap`. Logcat's `--------- beginning of`
dividers do not end a report. A new process line always starts a new report.

Other rules:

- Each line is delivered once and in log order. The lines that may start a
  report (`AndroidRuntime` at level `E`, `DEBUG` at level `F`) are held back
  until its process line comes, also when the condition matched them on
  their own, and are then delivered right before it. A Java report reaches
  back over all its lines before the process line, within the 2,000 lines
  below.
- A stream never holds a line the condition matched past the end of the
  read (one receive from the device) it arrived in. So the lines before the
  process line that arrived in an earlier read are still delivered, unless
  the condition matched a line of the report on its own in that read: the
  report lines before that line are then not delivered. A dump reads in
  parts in the same way. In `adump()` and `asnapshot()` a part can be smaller:
  they take what one receive brought in batches of about 8 KiB, and keep the
  piece of a packet that arrived together. So a report can be split there that
  `dump()` and `snapshot()` read in one part.
- A report holds at most 2,000 lines, the process line and the lines before
  it included. The rest of it is not delivered (a line the condition matches
  on its own still is), and a WARNING on the logger `logprobe._reports` says
  so the first time this cuts what a stream delivers from one device, or
  what one dump returns: once per device of a stream, once per dump. A cut
  in lines that are not delivered anyway (before the start marker of
  `since="now"`, after the marker of `stop(flush=...)`) does not count. The
  stream summary's `reports_cut` counts the reports cut, per device, and so
  does a snapshot's `DumpResult.reports_cut`; neither changes `complete`,
  since the device's lines were read and the condition left the rest out.
  `Device.dump()` and `Device.adump()` return no counters: there only the
  WARNING tells.
- Report lines count like matched lines: in the summary's `entries` and
  `delivered`, and toward `max_entries` of a dump.
- Lines logged before `since` are not delivered, as without `report`, and
  they do not belong to a report; but such a line still ends a report it
  would end.
- Report lines follow the same rules as other lines after a reconnect: a
  replayed line that the stream cannot recognise as a replay is delivered
  again, after a `Gap` that says lines may be repeated. A line whose time has
  no zone is never recognised as a replay, so it can come again without a
  `Gap` (see [streams.md](streams.md)).

Limits:

- In the case above, where the condition matched a report line on its own in
  an earlier read, up to 2,000 report lines may follow the ones delivered in
  that read: the count starts again at the read's end.
- An `AndroidRuntime` line at level `E` of the crash handler's pid and tid
  among its `DEBUG` lines ends the look-back of a native report there. The
  two kinds of report come from different writers, so this is not expected.
- With `Anr(report=True) | Crash(report=True)`, the same holds for an
  `ActivityManager` line at level `E` of that pid and tid. The other way
  round, while a native report is open, the `ActivityManager` lines at
  level `E` of its pid and tid are not held, so the lines of an ANR report
  before its `ANR in` line are lost. The system server writes ANR reports
  and the crash handler (`crash_dump`) writes native ones, so they do not
  share a pid and tid in practice.
- In a dump with `max_entries`, the WARNING about a cut report can be logged
  when `max_entries` leaves out the cut lines anyway.
- A Java report is gathered by its exact header, time included. A report
  longer than about 4 KB may be written as several log records with
  different times; if it is, only the record that holds the `Process:` line
  is delivered as the report, and the rest of the stack is not. The Java
  crash reports recorded on emulators for the tests (two on API 36, one on
  each of API 26, 28 to 35 and 37) were one record each; ANR reports
  recorded on API 31, 32, 33, 35 and 36 were split this way (see
  [the ANR report](#the-anr-report-reporttrue)).

A report opens at a line that the whole condition matched and that a `Crash`
term with `report=True` matches on its own, wherever that term stands in
the condition. The report lines themselves are not checked against the rest
of the condition:

```python
from logprobe import Crash, Pid, Tag

Crash(report=True) | Tag("tombstoned")  # the reports and the tombstoned lines
Crash(report=True) & Pid(5)  # the reports whose process line has pid 5
```

Calling the condition on an entry, or the function from `compile()`, still
tests that one line: `Crash(report=True)(entry)` is true for the process
line only, as without `report`. Entries from `read_file()` and
`parse_lines()` are not filtered by a condition, so there is no report
either. `report` must be a `bool` (`TypeError` otherwise). The `repr`,
equality and hash of `Crash` include `report` when it is true, and so does
the JSON form (`{"crash": {"report": true}}`). `Crash(report=True)` is an
instance of a private subclass of `Crash`, so `isinstance(term, Crash)`
holds, and `type(term) is Crash` does not.

`package` must be a package name (dot-separated segments of ASCII letters,
digits and `_`, each starting with a letter), optionally followed by
`:`-separated process parts made of ASCII letters, digits, `_`, `.` and `$`.
Anything else raises `ValueError`; a value that is not a `str` or `None`
raises `TypeError`.

### Anr

`Anr()` matches the line Android logs when an app does not respond: tag
`ActivityManager`, level `E`, and a message that starts with `ANR in`.

`Anr(package=name)` additionally reads the process name after the prefix
(`ANR in <name> (<component>)`). The name ends at a space, a `(` or the end
of the message, and it matches by the same rule as for `Crash`: equal to
`package`, or starting with `package + ":"`. `package` accepts the same
values as for `Crash`.

```python
from logprobe import Anr

Anr()
Anr(package="com.example.app")
```

The system server logs this line, not the app. Use `Anr(package=app)` to
find an app's ANRs; an app-based test such as `Package(app) & Anr()` would
not find them.

#### The ANR report: `report=True`

`Anr(report=True)` (also with `package`) makes a dump or a stream deliver
the other lines of the ANR report too, around each line the term matched,
in the same readers as [`Crash(report=True)`](#the-whole-report-reporttrue):

```python
from logprobe import Anr

device.dump(Anr(package="com.example.app", report=True))
```

The report is the lines with the same header as the `ANR in` line (the same
time to the microsecond, pid, tid, level and tag), before it and after it,
as for a Java crash: the lines of the log record that holds the `ANR in`
line, such as `Reason:` and `Parent:`. The report ends at a line with
another header. The system server can split a long report into several
records with different times; only the record with the `ANR in` line is
then delivered. Of the 16 ANR reports recorded on emulators for the tests,
11 were one record each. Five were split, on API 31, 32, 33, 35 and 36: the
end of the report, 3 to 35 lines, came in a second record 16 µs to 1.2 ms
later and is not part of the delivered report (on API 36, the last three
lines of its CPU usage table). For an ANR recorded on an API 36 emulator, the
report is these three messages (the second one shortened here):

```text
ANR in com.android.settings (com.android.settings/.Settings)
Reason: Input dispatching timed out (3c67ef6 com.android.settings/com.android.settings.Settings is not responding. Waited 5000ms for KeyEvent(...
Parent: com.android.settings/.Settings
```

Everything else works as for `Crash(report=True)`: the lines that may start
a report (`ActivityManager` at level `E`) are held back until the `ANR in`
line comes. A line the condition matched on its own is never held past the
end of the read it arrived in; the other held lines can wait for an `ANR in`
line in a later read. A `Gap` ends a report; a report holds at most 2,000
lines (the WARNING then speaks of an ANR report, and `reports_cut` counts
it); report lines count like matched lines. The limits on a report line the
condition matched in an earlier read, and on a report written as several
records with different times, apply in the same way, and so does the limit
on lines of a native report's pid and tid when `Crash(report=True)` is in
the condition too (see the limits under `Crash`). A report opens at a line
that the whole condition matched and that a `Crash` or `Anr` term with
`report=True` matches on its own, wherever that term stands in the
condition, and the report lines are not checked against the rest of the
condition:

```python
from logprobe import Anr, Crash

Anr(report=True) | Crash(report=True)  # the ANR reports and the crash reports
```

Only that basic report is taken. These lines about an ANR are not part of
it (a condition can still match them on its own):

- the `WindowManager` line `ANR in Window{...}. Reason:...` (level `I`),
  logged before the report;
- the `ActivityManager` line `Completed ANR of ...` (level `D`) after it;
- the `tombstoned` lines and the app's `Wrote stack traces` line, and the
  traces themselves, which go to a file;
- any line with another header.

Limit: an ANR that happens while a crash dialog is shown may be logged only
in the `WindowManager` form (seen on a device with SDK 37). There is no
`ANR in` line from `ActivityManager` then, so neither `Anr()` nor its report
finds that ANR.

Calling the condition still tests one line: `Anr(report=True)(entry)` is
true for the `ANR in` line only. `report` must be a `bool` (`TypeError`
otherwise). The `repr`, equality and hash of `Anr` include `report` when it
is true, and so does the JSON form (`{"anr": {"report": true}}`, with
`"package"` beside it when given). `Anr(report=True)` is an instance of a
private subclass of `Anr`, so `isinstance(term, Anr)` holds, and
`type(term) is Anr` does not.

### Package

`Package(*names)` matches an entry whose `package` is one of the given app
packages. An entry without a package (`None`) never matches. Each name must
be a plain package name (dot-separated segments of ASCII letters, digits and
`_`, each starting with a letter); a process name such as
`com.example.app:remote` raises `ValueError`. In a dump or a stream with a
`Package` condition, the package of a line comes from the app id of its uid
and the device's package list, and the app's processes that run under its
uid (its secondary processes such as `:remote`, not its isolated processes)
share it, so `Package` cannot tell them apart. `Crash(package=...)` and
`Anr(package=...)` accept a process name because they read it from the
message. To keep the lines of one attributed process of an app, combine
`Package` with `Pid(...)`, which matches the pid in the line's header; this
does not reach the app's isolated processes, whose lines `Package` never
keeps.

```python
from logprobe import Package

device.dump(Package("com.example.app"), level="W")
device.dump(package=["com.example.app", "com.example.helper"])
```

The system logs an app's ANRs, and a separate crash handler process reports a
native crash, so `Package(app)` alone can miss those lines. To follow one app,
add them by name, or use [`App`](#app), which adds the whole reports. The
`package=` shortcut is combined with AND, so use `where` for this:

```python
from logprobe import Anr, App, Crash, Package

app = "com.example.app"
device.dump(Package(app) | Crash(package=app) | Anr(package=app))
device.dump(App(app))  # the same, with the whole crash and ANR reports
```

`Device.dump()`, `Device.adump()`, `stream()` and `astream()` (and the
`Device.stream()` / `Device.astream()` methods) accept a `Package` term
anywhere in the condition, and the `package=` shortcut. They find the app of
each line from its uid and set `entry.package` on the entries they deliver.
Only the names of `Package` terms (and of `App`) are watched. Entries from
`read_file()` and
`parse_lines()` have no package, so `Package(...)` never matches them. Calling
a condition with a `Package` term on such an entry (or on a `LogEntry` built
by hand without `serial` and `package`) logs one WARNING per condition on the
logger `logprobe.conditions`; `Crash` and `Anr` with a package do not count,
as they read the message. To decide on that warning, calling a condition reads
the entry's `serial` and `package` as well, only on entries whose type is
`LogEntry` or a subclass: a condition without a `Package` term stops after its
first call, one with a `Package` term reads them until it has warned. A
compiled predicate (`compile()`) reads only what the match needs. When the lines were saved with
`-v uid`, filter by uid with `Uid(...)` instead.

How the app of a line is found:

- At the start, the dump or stream reads one list of every installed package
  with its uid per device: `pm list packages -U`, or
  `dumpsys package packages` when `pm` prints that it does not know `-U` (as
  on Android 7) or prints no usable list. A stream remembers a device that
  does not know `-U` and runs `dumpsys` directly for its later lists.
- A dump judges every line by that one list, read before `logcat -d`: a line
  whose uid the list does not name belongs to no watched package.
- A stream with `since=None` or `since` a time reads the device clock once
  (`date +%s`) just before the first list. A line logged before that clock whose uid the list
  does not name belongs to an app that was removed before the list.
- A stream takes the list again every 30 seconds in the background, to notice
  a reinstall, and goes on reading meanwhile: the lines read while it runs
  are judged with the previous list, and the new one applies from the next
  network read on, or from a read that waits for it.
- A line needs a list when its verdict depends on its app (below), its app
  id is from 10000 to 19999, the latest list does not name that app id, the
  line was logged at or after that clock (or there is no clock), and the app
  id is not the old uid of a watched app (see the counted lines below). A read
  with such a line makes the stream take a new list before it delivers the
  read (when the 30-second list runs, the read waits for it first); while the
  device has no usable list, a read starts no list. Reading that device
  pauses for at most 2 seconds, counted from when the read's bytes arrived;
  the device summary counts these pauses in `list_waits` and their seconds
  in `list_waited` (see [streams.md](streams.md)).
  Two lists start at least 0.5 seconds apart, and a read starts a list only
  when at least 1 second of its 2 seconds is left. An app id that a list taken
  after its read did not name either needs no list until a list names it.
- Packages that share a uid match each other's lines; `entry.package` is
  then the first watched package by name.
- A watched package that runs under a system uid (below 10000) matches every
  process of that uid, and a WARNING says so.
- The app id is the uid modulo 100000, so the lines of other users of the
  device (secondary users) are matched by app id.
- A line without a uid belongs to no watched package.

A line's verdict depends on its app when the condition, evaluated with the
line's app unknown (three-valued: true, false or undecided), is undecided:
under `Package(a) | Tag("x")`, a line tagged `x` is delivered whatever its
app, and it never needs a list. The evaluation looks only at the terms, so
under `Package(a) | ~Package(a)` every line's verdict depends on its app,
although each line is delivered either way.

A stream counts in its device summary's `unattributed` the lines whose app
it could not check, which makes the summary incomplete (`complete` is
`False`). A dump has no summary and counts nothing. The stream counts:

- a line that needs a list, when the device has no usable list (the last
  list failed; the next one comes 30 seconds later), or when the list for its
  read did not come within the 2 seconds. Such a line is judged as if no
  package owned it. After a failed list the last list that succeeded still
  decides the app ids it names; when the first list fails, every line whose
  verdict depends on its app and whose app id is from 10000 to 19999 counts,
  also one logged before the clock read before that list.
- a line whose verdict depends on its app, when the list taken for its read
  does not name its app id either and it was logged at or after the clock read
  before the first list (any such line with `since="now"` or when that clock
  could not be read): a watched app may have been installed and removed while
  the stream was behind the device, and no list could check it. This
  over-counts. The lines of an app that is not watched, installed and removed
  meanwhile, count too, and so do the lines of an app id that no list ever
  names (perhaps an app installed only for another user) for as long as the
  stream runs.
- the lines judged with a list that a newer list shows was outdated: when a
  watched app got a new uid (a reinstall) or was removed, the lines of its old
  uid since the previous list; when a watched app turns up under a uid whose
  lines were judged as not its own (a uid freed and given again, an app that
  appeared after its lines, or one that joined a shared uid), those lines.
  Here every line of that uid counts, whether or not the condition had to ask
  about its package, and a WARNING with the count comes with the newer list.
- after a list shows that a watched app got a new uid or was removed, every
  line of the old uid (a system uid too, whatever else the condition asks),
  until a successful list that started 30 seconds or more after that one, or
  one that shows a watched app under that uid: they may be late lines of the
  app.

In the first two cases only lines whose verdict depends on their app are
counted: a line that a term without packages excludes (`Tag("other")` under
`Package(A) & Tag("keep")`) would not be delivered whether or not it is A's.
No line is counted twice. The summary, the messages and the extra device
commands are described in
[streams.md](streams.md#filter-by-app-extra-commands-and-messages).

#### Owners and ownership

Every entry a dump or stream with a `Package` term delivers also gets
`owners` and `ownership`. Both are `None` only when there is no condition on
the app: entries of a dump or stream without a `Package` term (`Crash` and
`Anr` with a package do not count), entries from files or text, and entries
built by hand without them. `owners` is every package the list the line was
judged with names under the line's app id, watched or not, sorted by name.
It is the empty tuple `()` exactly when `ownership` is `"unknown"`: the line
has no uid, no list could decide its app, or no list names a package for
its uid. `ownership` says how far `owners` can be trusted; the first of
these that applies is the line's value:

- `"unknown"`, with `owners` empty: the line has no uid; or the stream
  judged it without its app (the lines counted in `unattributed` when they
  are judged: no usable list, the list for its read did not come, a list
  taken after its read did not name its app id either, or the app id is the
  old uid of a watched app); or no list judged it (a stream whose first list
  failed); or the list does not name its app id (a system process without a
  package such as uid 0, an isolated process, a removed app, an app installed
  after the latest list whose line a term without packages decided).
- `"ambiguous"`: the list names several packages under the app id (watched
  or not, so `package` may not be the line's app), or a watched package runs
  under it as a system uid (below 10000), so every process of that uid,
  system processes included, is taken as the package's.
- `"listed"`: one package, and the line was judged only by lists taken
  after it was logged, as far as logprobe can tell: every line of a dump (it
  reads one list before `logcat -d`), and in a stream the lines logged
  before the first successful package list of the device ended (when its
  last command returned and its output was parsed, not when the reader took
  the list over). A stream decides by these rules, the first that applies:
  1. With `since="now"`, when the list at the start succeeded (it comes
     before the start marker), a line of the first connection is never
     `"listed"`, whatever its time, also a time without a UTC offset.
  2. Without a usable bound, every line is `"listed"`: with `since=None` or
     `since` a time when the device clock could not be read, with a device
     clock that no date can hold, and with `since="now"` after a reconnect
     when the clock for the start marker is not known.
  3. Otherwise a line whose time has no UTC offset, or cannot be compared
     with the bound, cannot be placed and is `"listed"`; any other line is
     `"listed"` when it was logged before the bound.

  The bound: `date +%s` prints whole seconds, so it is the clock read plus
  one second plus the host time from just before that `date` command
  started to the end of the list. The clock is the one read before the
  first list with `since=None` or `since` a time, or the one read for the
  start marker of `since="now"` when the list at the start failed. With
  `since="now"` after a reconnect (which may read lines from before the
  start marker again) when the list at the start succeeded, it is the
  clock read for the marker plus one second (that list ended before the
  clock was read). A line logged up to about one second after the list may
  be `"listed"` too. The app id may have belonged to another app when the
  line was logged (an app removed and its uid given again before the list).
  This bound is used only for `ownership`: which lines count as the
  backlog for the verdict and for `unattributed` (the clock read before the
  first list, above) is unchanged.
- `"certain"`: one package, by the latest list of the stream at the time the
  line is judged, for a line that is not `"listed"` by the rules above: a
  line logged at or after the bound, or with `since="now"` a line of the
  first connection when the list at the start succeeded. It does not mean
  that the list was taken before the line: a line whose app id the latest
  list does not name waits for a list taken for its read, later than the
  line, and that list still gives `"certain"`. Those lists are taken while
  the stream runs, every 30 seconds and for reads, and the stream counts in
  `unattributed` the lines a newer list shows were judged with an outdated
  one.

Limits of the bound: it compares host time with the device's clock, so it
holds only while the device clock runs at the host's pace and does not
step between the `date` reading and the end of the list. The host time it
adds counts from before the `date` command started, so the adb round trip
and the moment the device took until it read its clock only widen it. A
device clock that steps forward in that interval (a network time update,
for example) can give a line logged before the list ended a time at or
after the bound, so that it is `"certain"`; a step back makes more lines
`"listed"`. A line's own time stamp is taken as it is: a line whose time is
wrong is placed by that time. The end of the list is taken when its output has
been read and parsed, a few milliseconds after its last command returned,
so a line logged in that short time is `"listed"` too.

A stream does not correct an entry it delivered: a line that a later list
counts in `unattributed` keeps the `owners` and `ownership` it was delivered
with. The lines of a crash or ANR report (`Crash(report=True)`,
`Anr(report=True)`) get them by their own uid, like any other line. `ownership` does not change the verdict of
`Package` (unless `strict=True`, below), the summary's `unattributed`, or
`complete`.

`Package(*names, strict=True)` (`strict` must be a `bool`; the default
`False` changes nothing) does not match a line whose `ownership` is
`"ambiguous"`, even when one of `names` owns its uid: lines of a shared uid,
and every line of a system uid a watched package runs under.

- It acts on that term only. `Package(a, strict=True) | Tag("x")` still
  delivers an ambiguous line tagged `x` (with its `owners` and `ownership`),
  and `~Package(a, strict=True)` delivers the ambiguous lines of `a`.
- It does not drop `"listed"` lines, so a dump and a stream's backlog are
  matched as without `strict`, except for ambiguous lines. `"unknown"` lines
  are not matched by any `Package` term anyway.
- The `package=` shortcut has no `strict`; use `where=Package(...,
  strict=True)`.
- It works the same in `Device.dump`, `Device.adump`, the snapshots and
  the blocking and asyncio streams, and together with `Crash(report=True)`:
  a report line is delivered by the report term whatever its ownership.
- Calling the condition on an entry (`condition(entry)`, `compile()`) also
  reads `ownership`: the term is false for an entry whose `ownership` is
  `"ambiguous"`. `fields()` includes `"ownership"`.
- `repr()`, equality, the hash and the JSON form include `strict` only when
  it is true (`Package('a', strict=True)`, `{"package": {"names": ["a"],
  "strict": true}}`); a pickle keeps it.

Not promised:

- Telling apart packages that share a uid.
- Attributing the lines of an app's isolated processes (app ids 90000 to
  99999, for example a WebView renderer) to the app. A stream counts them in
  `DeviceSummary.isolated` (see [streams.md](streams.md)); a dump and a
  snapshot do not count them. On Android 8 and 9 a stream reads such a uid
  printed as a name with the device's start of isolated uids (99000); only
  where the device's API level could not be read is it 9000 too low, and it
  stays in that range, so the count is right there too.
- Attributing an app installed only for a secondary user: how such an app is
  listed is not verified.
- Lines of a removed app in the backlog belong to no watched package. A step
  back of the device clock can make lines of a newly installed app look older
  than the clock read before the first list; they are then judged as belonging
  to no watched package, and counted only if the next list shows a watched
  package under their uid.
- A watched app that no list ever names (installed after one list and removed
  before the list taken for a read of its lines) is not attributed: its lines
  are judged as if no package owned them, and counted as above unless they
  look older than that clock. When that list names their app id (another app
  got it after the watched app was removed), they are judged as that app's
  lines, and the reuse alone does not count them; they are still counted when
  the app id is one a watched package recently left (see above).
- A dump judges by the list read just before it.
- A stream does not read a device while it takes the list at the start (at
  most 5 seconds) or for a read. An older logd may skip lines then, and
  `detect_skips` does not see it.
- The asyncio stream judges a network read in parts of about 8 KiB; the
  blocking stream judges the whole network read (in parts above 2,048 lines).
  When a later part of a network read waits for a list, the asyncio stream
  has judged the earlier parts with the previous list, where the blocking
  stream judges the whole read with the new one. The two may then deliver
  different lines and count different lines as unattributed; each counts
  every line it judged with a list that the newer one shows was outdated.

`Crash(package=...)` and `Anr(package=...)` read the message text, not the
uid, and do not need a package list.

### App

`App(*names)` matches everything about some apps: their own lines and the
whole crash and ANR reports about them, also those that other processes
write. It is the same as this condition, and works wherever that condition
works (the dumps, the snapshots, the blocking and asyncio streams,
[`select()`](#filtering-entries-already-read-select), `&`, `|` and `~`):

```python
from logprobe import Anr, App, Crash, Package

App("a.b", "c.d")
# is the same as
(
    Package("a.b", "c.d")
    | Crash(package="a.b", report=True)
    | Anr(package="a.b", report=True)
    | Crash(package="c.d", report=True)
    | Anr(package="c.d", report=True)
)
```

- The app's own lines come from the `Package` part, by uid, with all the
  rules of [Package](#package). Only the names of `App` are watched.
- The [crash reports](#the-whole-report-reporttrue) come whole: a Java
  crash report, and a native crash report that the crash handler writes. The
  [ANR report](#the-anr-report-reporttrue) comes whole too: the
  `ActivityManager` lines that system_server writes, such as `Reason:` and
  `Parent:`. The limits of those reports apply: an ANR logged only in the
  `WindowManager` form is not found, and the other lines about an ANR are
  not taken.
- A report line keeps the `package` of the process that wrote it: a line of
  system_server's ANR report gets the package that owns system_server's uid,
  if one of the watched names does, and none otherwise; it never gets the
  app's name because it is about the app.
- `App(*names, strict=True)` passes `strict` to the `Package` part, which
  then drops `"ambiguous"` lines (see [Owners and ownership](#owners-and-ownership)).
  The report parts read the message text, so `strict` never drops a report
  line.
- The names follow the rules of `Package`: at least one, each a plain
  package name (`ValueError` otherwise, also for a process name such as
  `com.example.app:remote`), each a `str` (`TypeError`); `strict` must be a
  `bool`.

On entries whose `package` is None (from `read_file()` or `parse_lines()`,
built by hand, or from a capture written without a condition on the app),
the `Package` part is never true: only the report parts match. The rule for
the one-time WARNING of a `Package` term goes by the fields, not by where
the entry came from (see [Package](#package)): calling the condition warns
once, at the first entry whose `serial` and `package` are both None. An
entry with a serial and no package (as a capture of a device usually holds)
gives none; one with neither (a capture can also keep `serial=None`) does.
Entries of a capture written with a condition on the app carry their
package, and the `Package` part matches them by it.

`repr(App("a.b", "c.d"))` is `App('a.b', 'c.d')`, with `, strict=True`
when set. Two `App` conditions are equal when they have the same names, in
any order, and the same `strict`; an `App` is not equal to the `Or` it
stands for. `App` is a subclass of `Or`, and its `conditions` are that
`Or`'s terms. It counts toward the nesting limit as that `Or` does, so a
condition with `App` may nest exactly as deep as the same condition written
with the `Or`. The JSON form follows `Package`'s: `{"app": ["a.b", "c.d"]}`,
or `{"app": {"names": ["a.b"], "strict": true}}` with `strict`.

## Filtering entries already read: `select()`

`logprobe.select(entries, where)` applies a condition to entries you
already have: from `read_file()`, `parse_lines()`, `read_capture()`
(`Capture.entries`), a `CaptureReader` or built by hand. It returns what a
dump with the same condition returns for the same lines when all of them are
completed in one read, report lines included, so
`Crash(report=True)`, `Anr(report=True)` and `App` deliver whole reports
here too:

```python
import logprobe
from logprobe import Anr, App, Crash

where = Crash(report=True) | Anr(report=True)
for entry in logprobe.select(logprobe.read_file("logcat.txt"), where):
    print(entry.tag, entry.message)

capture = logprobe.read_capture("run.capture.jsonl")
lines = list(logprobe.select(capture.entries, App("com.example.app")))
```

- It is the same as a dump whose entries are the same, parsed and framed
  alike, and all completed in one read. A dump parses its lines as
  threadtime, so entries parsed from another format (a `brief` line read
  by `read_file()`) may match in `select` and not in a dump. A dump whose
  output arrives in several reads can differ, and so can one whose output
  ends with an untruncated line without a line feed: that line is completed
  only at the end, in a read of its own (a line longer than the line cap is
  cut and delivered as it is read). A dump never holds a
  matched line past the end of a read, so a report whose head comes in a
  later read than a matched line of it lacks the report lines before that
  matched line. In `select` the lines held back for a report wait until the
  report starts or the run of lines ends. A `chatty` notice of dropped
  lines ends a report, as the `Gap` it gives in a dump does, and the
  library's own marker lines (tag `logprobe`, message `start-...` or
  `flush-...`) are left out, as a dump leaves them out.
- It sets no package. A `Package` term, and the `Package` part of `App`,
  reads each entry's own `package`, as it is. The entries of a capture keep
  the package the capture wrote, which may be None: with a condition on the
  app, a line whose uid no watched package owns (such as a report line of
  system_server) has none, and a `Package` term does not match it. Entries
  from a file or text carry none, so the term is never true for them. The one-time WARNING
  goes by the fields: it comes once, at the first entry whose `serial` and
  `package` are both None, whatever its source. An entry with a serial and
  no package gives none.
- Entries of several devices (different `serial` values, as in a capture of
  several devices) are judged apart: each device has its own reports. The
  entries come out in input order, each input entry at most once, as the
  same objects that went in.
- A report holds at most 2,000 lines, as in a dump. The first time a
  device's report is cut, a WARNING on the `logprobe._reports` logger says
  so (once per device and per call); the number of reports cut is not
  returned.
- It is lazy: it returns an iterator and reads `entries` as you iterate. A
  matched line comes out as soon as every line before it is decided. A
  line the condition did not match but that may still start a report (a
  line of a run held back for a head, as in a dump: a run of one header
  keeps at most 2,000 lines, a native run at most 20 of the crash handler's
  lines) is undecided until its head comes or its run ends, and the later
  lines wait for it, to keep the input order: on its own device the lines
  of its run and the crash handler's other lines of its pid and tid, and
  any line of the other devices. A long run of such lines can make `select`
  hold many lines back, also on one device. Apart from the lines waiting so,
  it keeps only the lines of a run held back for a head, as a dump does (at
  most 2,000 of one header, or 20 of a native run), also those of them it
  already yielded. It keeps no other line it yielded or dropped, also not
  the crash handler's other lines of a native run's pid and tid.
- `where` must be a `Condition` and `entries` an iterable (`TypeError` from
  the call itself; a `str` is refused). An item that is not a `LogEntry`
  raises `TypeError` when it is reached.

## Keyword shortcuts

The device readers listed [above](#where-conditions-are-accepted)
(`Device.dump()`, `Device.adump()`, the streams) also accept these keywords.
Each one adds a term, and all terms and `where` are combined with AND.
`select()` takes no filter shortcuts (`select(entries, tag="T")` raises
`TypeError`); its own parameters `entries` and `where` may be passed by
keyword. Build the condition with the classes instead.

| Keyword | Same as | Accepts |
|---|---|---|
| `level="W"` | `Level >= "W"` | one level letter |
| `tag="A"` | `Tag("A")` | a `str` |
| `tag=["A", "B"]` | `Tag("A", "B")` | a list or tuple of `str` |
| `pid=123` | `Pid(123)` | an `int` |
| `pid=[1, 2]` | `Pid(1, 2)` | a list or tuple of `int` |
| `message="text"` | `Message.contains("text")` | one `str` |
| `package="a.b"` | `Package("a.b")` | a `str` |
| `package=["a.b", "c.d"]` | `Package("a.b", "c.d")` | a list or tuple of `str` |

```python
# These two calls select the same entries.
device.dump(Message.contains("Displayed"), level="I", tag="ActivityManager")
device.dump((Level >= "I") & Tag("ActivityManager") & Message.contains("Displayed"))
```

The shortcut terms come first and `where` last. Conditions have no side
effects, so the order affects only speed.

Invalid values raise when the function is called (for `Device.adump()`,
when it is awaited), before any I/O:
`TypeError` for a wrong type (for example a function as `where`, or a
`bool` as a pid) and `ValueError` for a bad value (an unknown level, an
empty list).

## Other things a condition can do

- **Equality and hashing.** Conditions compare by value and are hashable.
  The order of values inside `Tag`, `Pid`, `Tid`, `Uid`, `Package` and `App`
  does not matter: `Tag("a", "b") == Tag("b", "a")`. Duplicates are dropped.
- **Readable repr.** `repr((Level >= "W") & Tag("A"))` is
  `((Level >= 'W') & Tag('A'))`.
- **Copying and pickling.** Copies return the same object; conditions can be
  pickled.
- **`compile()`** returns a plain function `entry -> bool`. It is built once
  and cached; calling the condition uses it too.
- **`fields()`** returns the names of the `LogEntry` fields the condition
  reads, for example `frozenset({"level", "tag"})`.
- **`packages()`** returns the package names the condition depends on: those
  of `Package` and `App`, and of `Crash` and `Anr` with a `package` (the part
  before the first `:`).

### JSON form

`condition.to_json()` returns a JSON-compatible dict, and
`Condition.from_json(obj)` builds a condition from one. Use it to store
filters in configuration files.

```python
from logprobe import Condition

cond = Condition.from_json(
    {
        "all": [
            {"level": "W"},
            {"tag": ["ActivityManager", "WindowManager"]},
            {"not": {"message_matches": "(?i)debug"}},
        ]
    }
)
```

Every object has exactly one key:

| Key | Value | Condition |
|---|---|---|
| `all` | non-empty list of objects | `And` |
| `any` | non-empty list of objects | `Or` |
| `not` | one object | `Not` |
| `level` | level letter | `Level >= ...` |
| `level_gt`, `level_le`, `level_lt`, `level_eq`, `level_ne` | level letter | `Level >`, `<=`, `<`, `==`, `!=` |
| `tag`, `package` | non-empty list of strings | `Tag(...)`, `Package(...)` |
| `package` | object `{"names": [...], "strict": true}` (`names` a non-empty list of strings, `strict` optional, `true` or `false`) | `Package(..., strict=...)` |
| `pid`, `tid`, `uid` | non-empty list of integers | `Pid(...)`, `Tid(...)`, `Uid(...)` |
| `message` | string | `Message.contains(...)` |
| `message_matches` | string | `Message.matches(...)` |
| `crash`, `anr` | object, with an optional `package` key and an optional `report` key (`true` or `false`) | `Crash(...)`, `Anr(...)` |
| `app` | non-empty list of strings, or the object form of `package` | `App(...)`, `App(..., strict=...)` |

Note that `tag` and the other member keys always take a list, even for one
value. `Package(..., strict=True)` is written in the object form; a
`Package` without `strict` is written as a list, as before; `App` is
written the same way. A malformed object raises `ValueError`; the message names the path of
the bad element, such as `$.all[0].tag`. `all`, `any` and `not` may nest at
most 32 levels deep, and here every level counts, also an `all` directly
inside an `all`.
