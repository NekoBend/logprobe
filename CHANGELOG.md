# Changelog

All notable changes to logprobe are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[PEP 440](https://peps.python.org/pep-0440/). While logprobe is in alpha, any
release may change the API.

## [Unreleased]

### Added

- `CaptureReader` reads a capture file record by record, so the memory it needs
  does not grow with the number of records; `read_capture` loads it whole, which takes
  hundreds of MiB for 200,000 entries. It gives the entries, or with `items()` the
  gaps and device failures too, and says at the end of the file whether the capture
  is complete (see docs/capture.md).
- The tests run on Python 3.15 too, on Linux and on Windows, and on the free-threaded
  builds of Python 3.14 and 3.15, where a test that fails
  or hangs is only a warning.

### Changed

- After a reconnect a stream makes sure that the serial still means the same device,
  before it takes a line. Another device ends it with `device_lost`, and so does one
  that may have been away and cannot be told from the first; `details["reason"]` says
  which.
  Until now the stream went on with the log of the other device. For this, the command
  that starts logcat first prints who the device is. The marker of a flush is written
  only on the device that the stream reads, and only once the device has said that (when
  a device does not give its boot id, the marker can still be written on another one
  that took its serial).
- A reader of a blocking stream that waits for log lines is woken at once when the
  stream is stopped or killed, also by the end of the `with` block; until now it
  noticed after up to 0.25 seconds. A reader that waits for something else (room in a
  full queue, the pause before a reconnect, a package list) can take that long as
  before. A running `on_entry` is still waited for, and so is a pending flush when the
  `with` block of a stream with `on_entry` ends normally.
- A reconnect holds up the event loop, or the reader thread, for less time after a
  burst: with 15,000 lines in the last second, planning it took 43 ms on one PC and
  takes 3 ms now. Planning no longer parses the remembered lines again.
- `dump()` and `snapshot()` handle all complete packets that one network read brought
  in one piece, and no longer each packet of the device by itself. That takes about
  40 % less CPU time per line when the device sends each line in a packet of its own
  and many packets arrive together; it changes little when a packet holds many lines
  or comes alone. A crash or ANR report
  (`Crash(report=True)`, `Anr(report=True)`, `App`) that the device sent in several
  packets can come out whole where its first lines were missing. Its limit of 2,000
  lines counts all lines that are handled together, as the asyncio calls count them.
  A dump that stops early reads on to the end of what has arrived: `dump(max_entries=1)`
  took about 1.3 ms on one PC and takes about 3 ms now.
- Lines from a device are parsed in about half the time: about 1.4 us per line on one PC,
  where it took 2.8. The entries are the same. Threadtime files without the
  year, the microseconds or the UTC offset take about 15 to 25 % less time.
  Free-threaded builds of Python gain less.
- `dump()` and `snapshot()` take about 15 % less time: reading 200,000 lines took 0.61 s
  on one PC and takes 0.52 s now. They no longer note what only a reconnect needs, and
  a read full of short lines is split in one step. `adump()` and the streams share parts
  of this and gain less.
- Reading a capture takes less processor time: about 17 % less with `read_capture` for
  200,000 entries on one PC. The JSON decoder is no longer made anew for each line.
- The device list is parsed, and a device chosen, by adbwire, with the same rules,
  error codes and `details` as before. When no serial is given and the only ready
  device has one that cannot be used, the message says so instead of "no device is
  attached" or "no attached device is ready".
- logprobe installs adbwire 0.1.0a3, named by its tag, and takes the rules of adb's
  protocol from it. A uiprobe fits into the same environment when it names adbwire in
  the same way. What looks different:
  - The `ValueError` for a request that is too long, such as a very long command for
    `Device.shell()`, now reads `request is too long for the adb protocol: 65582 bytes,
    at most 65535`. Until now it was `request is too long (65582 bytes, at most 65535)`.
  - An unusual refusal of the adb server can have another `code`; `message` and
    `details` of that error stay. The code now depends on how the text begins, in
    upper or lower case, and a request that is not about a device never gives a
    device error. For example, `no devices found` for a request to a device is now
    `device_not_found` and was `adb_error`, and `error: device 'X' not found` is now
    `adb_error` and was `device_not_found`. The usual texts, such as
    `device 'X' not found` and `device offline`, keep their codes for a request to a
    device. When an unusual refusal is the last one before a stream gives up
    reconnecting, the error of the stream follows the new code: for
    `no devices found` it is now `device_lost`, "X did not come back: no devices
    found", with the refusal as its `__cause__`, and for
    `error: device 'X' not found` it is the `adb_error` itself.
  - In a line of the device list with a tab or another unusual white space beside a
    property, that property (`model`, `transport_id` and so on) can read differently
    or be None. Serials and states do not change, and no adb is known to print such
    a line.

### Fixed

- On Windows a connection of the asyncio API could stay open, with "Exception in
  callback" in the log of asyncio, when the adb server had cut it off before it was
  closed. It is closed now.

## [0.1.0a3] - 2026-12-31

The third alpha. The library only gets repairs, and nothing new. Look at these
when you come from 0.1.0a2, because they can change what your code sees:

- Some calls raise an error where they silently did something wrong: an export or
  a capture to a path that cannot name a file, a second `anext()` while one still
  waits, and `Device()` choosing by itself while a second ready device has a
  serial that cannot be used.
- `summary.complete` can be `False` where it was `True`: when a stream ends before
  it could settle whether lines were repeated or missing after a reconnect
  ([when it reports this](https://github.com/NekoBend/logprobe/blob/v0.1.0a3/docs/streams.md#gaps-where-lines-may-be-missing-or-repeated)).
  `items()` then yields one more `Gap` for that device, except after `kill()`.

The README is shorter. What logprobe is tested with, its known gaps, and how to
check whether a version of uiprobe fits beside it are now in
[docs/compatibility.md](https://github.com/NekoBend/logprobe/blob/v0.1.0a3/docs/compatibility.md).

### Changed

- logprobe installs adbwire 0.1.0a2, named by its tag. A uiprobe fits into the same
  environment when it names adbwire in the same way.

### Fixed

- `export_logs` and `CaptureWriter` refuse a path that names a directory by its
  end, such as `result.jsonl/` or `result.jsonl/.`, with `IsADirectoryError`.
  Until now they wrote to `result.jsonl` and could replace it. `export_logs` also
  refuses a path through a directory that does not exist, such as
  `missing/../result.jsonl` (not on Windows, where the system takes that one for
  `result.jsonl`). This is about the path that they get: `Path("result.jsonl/")`
  is `result.jsonl` already.
- A stream that ends while it still compares the lines of a new connection with
  the old ones reports a `continuity_unknown` gap if a line with a time got
  through before that was settled, and `complete` is then `False`. Until now it
  could deliver lines twice and still say that nothing was wrong.
- Two `anext()` calls at once on one iteration of an `AsyncLogStream` could lose
  entries. The second one now raises `RuntimeError` while the first still waits.
- `since="now"` with several devices no longer fails with `device_command_failed`
  because another device takes long to connect. The 10 seconds for a device's start
  marker began when that device was connected, but the reading began only when all
  of them were; now they begin with the reading.
- `Device()` and `Device.aopen()`, without a serial and with `ANDROID_SERIAL`
  unset or empty, no longer choose a device when another one is ready whose serial
  cannot be used, such as one that is not UTF-8. They raise `multiple_devices`, as
  for any two ready devices; `details["serials"]` holds only the serials that can
  be used.

## [0.1.0a2] - 2026-12-30

The second alpha. New are, among others, whole crash and ANR reports, `App` for
everything about one app, `Device.aopen` for asyncio, snapshots and captures.

Look at these when you come from 0.1.0a1:

- logprobe now installs one package, adbwire. Only some versions of uiprobe fit
  into the same environment: see [Installation](README.md#installation).
- Finding adb: on Windows it must be an `.exe` file. Entries of `PATH`,
  `ANDROID_HOME` and `ANDROID_SDK_ROOT` count only when they are full paths, on
  every system. A new variable, `ADBWIRE_ADB`, comes before `PATH`; when it
  names no adb, no other one is tried.
- logprobe follows the environment variable `ANDROID_ADB_SERVER_ADDRESS`.
- `stream()` and `Device.stream()` raise `TypeError` for an `async` function as
  `on_entry`. Use `astream()` with `async for` instead.
- `Crash()` without `package` gives the `Process:` line of a Java crash instead
  of the `FATAL EXCEPTION` line, and native crashes too.
- The CSV export has three more columns at its end: `time_source`, `owners` and
  `ownership`. The dictionaries and JSON of entries and summaries have more
  keys; the names of the schemas stay.
- Entries and summaries pickled by 0.1.0a1 do not work here. Export them with
  0.1.0a1 first.
- Two types are wider: `items()` of a stream is typed to yield `DeviceFailed`
  too (it yields one only with `on_device_error="continue"`), and `Gap.cause`
  can be `"idle"` (only with `idle_timeout`).
- On Android 8 and 9 the uid of an isolated process printed as a name is 9000
  higher than before in dumps and streams, and right now. A `Uid(...)` with the
  old number no longer matches. Files are read as before.

### Added

- `Device.aopen(serial=None, *, adb_server=None, adb=None,
  start_server=True)`: creates a `Device` on asyncio without blocking the
  event loop (`device = await Device.aopen(...)`). It takes the arguments of
  `Device(...)`, chooses the device by the same rules, raises the same errors
  and returns an ordinary `Device`. It talks to the adb server with the
  asyncio adb client; when the server may have to be started, the start code
  of `Device(...)` runs on a worker thread. A cancelled call returns at once;
  a start already running goes on on its thread until it has finished
  (`adb start-server` has a limit of 20 seconds, then it is killed and
  waited for), and `asyncio.run()` waits for that thread at shutdown. When the server
  is not started by choice, the text of the failed connection in
  `details["error"]` comes from asyncio and may be worded differently. The
  README and docs now use it inside a running loop instead of creating the
  devices before the loop runs. See docs/connecting.md.
- `App(*names, strict=False)`: everything about some apps, the same as
  `Package(*names, strict=strict)` with `Crash(package=n, report=True)` and
  `Anr(package=n, report=True)` for each name, joined with `|`: the apps'
  own lines and the whole crash and ANR reports about them, also those
  other processes write. It works wherever that `Or` works (dumps, snapshots, streams,
  `select`, `&`, `|`, `~`); only its names are watched. A report line keeps
  the package of its writer, and `strict` never drops a report line. The
  names follow the rules of `Package`. `repr` is `App('a', 'b')` (with
  `strict=True` when set), equality and the hash go by the names (in any
  order) and `strict`, and the JSON form follows `Package`'s:
  `{"app": ["a", "b"]}`, or `{"app": {"names": [...], "strict": true}}`.
  `App` is a subclass of `Or`, but never equal to one. See
  docs/conditions.md.
- `select(entries, where)`: applies a condition to entries already read
  (`read_file`, `parse_lines`, `read_capture(...).entries`, or built by
  hand) and yields
  what a dump with the same condition keeps for the same lines completed
  in one read, crash and ANR report lines included, with the same
  2,000-line cap and WARNING (the count of cut reports is not returned).
  It sets no
  package: `Package` terms read the entries' own `package`. Entries of
  different `serial` values are judged apart and come out in input order.
  It is lazy: it returns an iterator, and a matched line comes out as soon
  as no line before it is undecided (an unmatched line that may still start
  a report). A dump whose lines are not all completed in one read (its
  output arrives in several reads, or ends with a line without a line
  feed) can differ from it. A `chatty` notice of dropped lines ends a
  report and the library's marker lines are left out, as in a dump. See
  docs/conditions.md.
- `DeviceSummary.reports_cut` and `DumpResult.reports_cut` (the result of
  `Device.snapshot` and `Device.asnapshot`): with `Crash(report=True)` or
  `Anr(report=True)`, the number of crash and ANR reports longer than 2,000
  lines that lost lines to that limit, each counted once; 0 without such a
  term. Both are the last field, with the default 0, and `to_dict()` always
  writes them. They do not change `complete`. A snapshot with `keep="oldest"`
  stops reading when its list is full; `snapshot()` judges the rest of its last
  read, `asnapshot()` can stop earlier and count fewer cuts. `Device.dump` and
  `Device.adump` return no counters, so there the WARNING remains the only
  sign of a cut. A `DeviceSummary` or `DumpResult` pickled by an earlier
  version has no `reports_cut` (its `to_dict()` fails): pickles are not
  meant to move between versions; use `to_dict()`.
- `Crash(report=True)` (with or without `package`): a dump or a stream
  (`Device.dump`, `Device.adump`, `logprobe.stream`, `logprobe.astream`,
  `Device.stream`, `Device.astream` and the snapshots) also delivers the
  other lines of each crash report around a line the term matched. A Java
  report is the lines with the same header (time, pid, tid, level, tag) as
  the `Process:` line, before and after it. A native report is the `DEBUG`
  lines at level F of the crash handler's pid and tid, back to the
  `*** *** ***` line (at most 20 lines back) and on until a line of another
  pid or tid or a pause of 2 seconds; the handler's lines at other tags or
  levels pass without ending it. A `Gap` ends a report. A native report
  includes lines such as `Build fingerprint` and `Cmdline`, so more of the
  device's data is received. Each line is delivered once and in log order;
  a matched line is never held past the read it arrived in, so a report
  whose process line arrives in a later read than a line the condition
  matched on its own lacks the lines before that one. A report holds at
  most 2,000 lines; the rest is delivered only where the condition matches a
  line on its own. A WARNING says once per device of a stream, or once per
  dump, that lines were left out. Report lines count in the
  summary's `entries` and `delivered` and toward `max_entries`. With `&`, a
  report opens only where the whole condition matched; the report lines are
  not checked against the other terms. The default `report=False` changes
  nothing; `report` must be a `bool`, and the `repr`, equality, hash and
  JSON form include it when it is true. See docs/conditions.md.
- `Anr(report=True)` (with or without `package`): a dump or a stream also
  delivers the other lines of each ANR report around a line the term
  matched: the lines with the same header (time, pid, tid, level, tag) as
  the `ANR in` line, before and after it, such as `Reason:` and `Parent:`.
  It follows the rules of a Java report of `Crash(report=True)`: held lines,
  the end at another header or a `Gap`, the 2,000-line cap (the WARNING
  names an ANR report, and `reports_cut` counts it), and the same rules for
  `&`, `|` and `~`. Only this basic report is taken: not the `WindowManager`
  line `ANR in Window{...}`, `Completed ANR of`, the `tombstoned` lines or
  any other line with another header. An ANR shown while a crash dialog is
  up may be logged only in the `WindowManager` form, and is then missed.
  The default `report=False` changes nothing; `report` must be a `bool`, and
  the `repr`, equality, hash and JSON form (`{"anr": {"report": true}}`)
  include it when it is true. See docs/conditions.md.
- `since` may be a timezone-aware `datetime` on `logprobe.stream`,
  `logprobe.astream`, `Device.stream`, `Device.astream`, `Device.dump` and
  `Device.adump`: logcat starts at that time (`-T`, with microseconds; a dump
  runs `logcat -d -T`). It is a time on the device's clock, so a difference
  between the host clock and the device clock shifts it. Lines logged earlier
  that logcat still prints are not delivered; a stream's summary counts them
  in `lines` but not in `entries`. Lines whose time has no zone (lines that do
  not parse) cannot be compared and are delivered. A naive `datetime` raises
  `ValueError`, and so does `since` together with `tail` on a dump, before
  any I/O. When the device's log buffer no longer reaches back to `since`,
  logcat starts with the oldest line it holds and no `Gap` is reported.
  `None` works as before, and so does `"now"`, which only streams take.
- `LogEntry.time_source`: `"device"` when `logged_at` is the time the line
  carried, `"host"` when the line had none and the host clock at parsing
  was used (the `brief`, `process`, `tag` and `raw` formats, and unparsed
  lines). It is a new field at the end (before `owners` and `ownership`, see
  below), with the default `"device"`, so entries built by position are
  unchanged. docs/entries.md shows how to sort
  entries whose times mix naive and aware values.
- `buffers=` on `Device.dump`, `Device.adump`, `Device.snapshot`,
  `Device.asnapshot`, `logprobe.stream`, `logprobe.astream`, `Device.stream`
  and `Device.astream`: the log buffers
  to read, such as `("main", "crash")` (`logcat -b`). Without it nothing
  changes. `"all"` is not accepted, and `since="now"` and `stop(flush=...)`,
  which use markers in `main`, raise `ValueError` without `"main"`.
  docs/streams.md says which buffers can hold more personal data.
- `LogEntry.owners` and `LogEntry.ownership`: a dump or a stream with a
  `Package` term sets them on every entry it delivers. `owners` is every
  package (watched or not, sorted by name) that the package list the line
  was judged with names under the line's app id; `ownership` is
  `"certain"` (one package, by the latest list of the stream when the line
  is judged, for a line logged after the first successful list ended, or
  on the first connection of `since="now"`; that list may be one taken for
  the line's read, later than the line), `"ambiguous"` (a shared uid, or a
  system uid a watched package runs under), `"listed"` (one package: every
  line of a dump, and in a stream a line logged before the first
  successful package list ended, by a bound from the device clock that may
  reach about a second past it, or one whose time has no UTC offset and so
  cannot be placed, except on the first connection of `since="now"`, whose
  lines are never `"listed"`; with `since="now"` a reconnect may read lines
  from before the start marker, which are placed by the marker's clock; the
  exact rules and the bound's limits are in docs/conditions.md)
  or `"unknown"` (the line has no uid, no list could tell its app, or
  no list names a package for its uid; `owners` is `()` then, and only
  then). Both are `None` only without a condition on the app: without a
  `Package` term, and on entries from files or text. They are the last
  fields and default to `None`, so positional construction is unchanged. Captures read them
  back. The verdicts, `unattributed` and `complete` do not change. See
  docs/conditions.md.
- `Package(*names, strict=True)`: the term does not match a line whose
  `ownership` is `"ambiguous"` (a shared uid, or a system uid a watched
  package runs under), in dumps, snapshots and streams, blocking and
  asyncio. It acts on that term only (`Package(a, strict=True) | Tag("x")`
  still delivers such a line tagged `x`), does not drop `"listed"` lines,
  and leaves `Crash(report=True)` report lines alone. Called on an entry,
  the term is false for an `"ambiguous"` one. The `package=` shortcut has no
  `strict`. `strict` must be a `bool`; the default `False` changes nothing.
  `repr`, equality, hash and the JSON form include it only when it is true:
  `{"package": {"names": [...], "strict": true}}`, which `from_json` also
  accepts (with `strict` optional); a `Package` without `strict` is still
  written as `{"package": [...]}`. See docs/conditions.md.
- `DeviceSummary.list_waits` and `list_waited`: with a condition on the
  app, the network reads that waited for a package list (the reader
  received nothing from that device meanwhile), each counted once also when
  several of its parts waited, gave up at once or were cancelled during the
  wait, and the seconds all those waits took. `complete` does not change.
- `DeviceSummary.isolated`: with a condition on the app, the number of lines
  of isolated processes (app ids 90000 to 99999, such as a WebView
  renderer), which no package owns and a `Package` term never accepts.
  Their verdicts and `complete` do not change. A dump and a snapshot do
  not count them.
- Captures, a save format that survives interruption (`logprobe.capture/1`,
  JSON Lines): `CaptureWriter` writes entries, gaps and device failures one
  line at a time, each reaching the operating system before `write()`
  returns, and an end line, with the summary if you pass one to
  `finish()`; `read_capture` reads them back
  as a `Capture`, with every `LogEntry` field as it was. The header holds no
  condition and no error details unless `describe=True`; an existing file is
  refused unless `overwrite=True`; the file is synced when it is closed. With
  `fsync_every` (seconds) it is also synced by the first write after each such
  time; nothing syncs it while nothing is written. See docs/capture.md.
- `Device.snapshot()` and `Device.asnapshot()`: read as `dump()` does, with
  the same arguments except `since`, but return a new `logprobe.DumpResult` (`entries`,
  `ended`, `limited`, `error`, `complete`, and `to_dict()` with the schema
  `logprobe.snapshot/1`) instead of raising for what happens on the device
  or the adb server.
- `LogStream.stop(flush=..., deadline=...)` and the same on
  `AsyncLogStream`: `deadline` (seconds, at least `flush`) limits the whole
  flush from the call, queue waits included. When it passes, each device
  whose flush has not ended ends it as `timed_out`, and the stream ends as
  after `stop()`, so a consumer that stopped taking entries no longer holds
  the readers. Without `deadline` nothing changes. docs/streams.md describes
  the steps for stopping within a known time (flush with a deadline,
  `join(timeout=)`, `kill(wait_callback=False)` or on asyncio `kill()`, then
  `join()`), and what can still take longer.
- `on_device_error="continue"` on `logprobe.stream` and `logprobe.astream`:
  a device that fails while the stream runs ends alone and the others go on.
  `items()` yields a new `logprobe.DeviceFailed` record for it (with
  `to_dict()`, schema `logprobe.device_failed/1`), a WARNING is logged, and
  the error is raised only if every device fails. The return type of `items()`
  names `DeviceFailed` with every setting. The default, `"stop_all"`,
  keeps the old behaviour. An `internal_error` always stops every device.
- `timeout`, `max_entries` and `keep` on `Device.dump` and `Device.adump`:
  a limit for the whole call, and at most N matching entries, either the
  oldest (the reading stops once they are in) or the newest (after reading
  everything). A list cut by `max_entries` looks complete: when its length is
  N, more entries may have matched. Without them nothing changes, except
  that a dump whose device sends nothing for 30 seconds now raises
  `DumpTimeoutError` instead of a plain `TimeoutError`: a subclass of it,
  with the same message, so `except TimeoutError` still catches it.
- An error that ends a dump after it began to read keeps the entries it had
  collected in `entries` (`LogprobeError.entries`, empty for every other
  error). A dump that runs out of time, its `timeout` or 30 seconds without
  output, raises the new `logprobe.DumpTimeoutError`, a `TimeoutError` with
  the same `entries`.
- `DeviceSummary.delivered`, `end` and `waited` (also in `to_dict()`, under
  the same `logprobe.summary/1` schema): the entries handed to your code; how
  the device ended (`stopped`, `killed`, `failed`, or
  `stopped_by_other_device` when another device's failure ended the stream);
  and the seconds its reader waited for room in the queue. `complete` is
  unchanged. docs/streams.md has a new section on using a stream in CI.
- `idle_timeout` on `logprobe.stream`, `logprobe.astream`, `Device.stream`
  and `Device.astream`: seconds a connection may bring no data before the
  reader closes it and connects again at once, without using the `reconnect`
  budget. The default, None, keeps the old behaviour of waiting as long as it
  takes. A device that is merely quiet is also reconnected every
  `idle_timeout` seconds, with one `logcat` command each time, logged as INFO
  and counted in `reconnects`. Once a line was read, these reconnects come at
  least a second apart, because the replay check of each one ends first. A
  gap found after such a reconnect has the new cause `idle`.
- `read_file(..., strict=True)` and `parse_lines(..., strict=True)` raise
  `ValueError` at the first line the format does not describe (an empty line
  too, except in `raw`), naming the line number and showing the line cut to
  80 characters, instead of yielding it as an entry with `parsed=False`. The
  default (`strict=False`) is unchanged.
- `LogStream.kill(wait_callback=False)`: `join()` and the end of the `with`
  block return without waiting for an `on_entry` callback that is still
  running, as after Ctrl-C, and `LogStream.callback_running` tells whether it
  is. An exception the callback raises after `join()` returned is logged, not
  raised. `kill()` itself is unchanged.
- `logprobe.ShellResult`, the type that `Device.shell()` returns, can be
  imported for type hints. It is the same class as before.

### Fixed

- `Crash()` and `Crash(package=...)` find native crashes on Android 17 (API 37)
  too, whose tombstone line carries the parent pid (`pid: N, ppid: N, tid: N, ...`);
  `Crash(report=True)` then delivers their reports.
- The asyncio stream no longer reports a `ring_rotated` gap that did not
  happen, and no longer delivers replayed lines a second time, when its
  event loop was blocked for a second or more right after a reconnect: a
  wait for output that ran late counts as silence only for the time it asked
  for, so the replay that arrived meanwhile is read before the silence can
  end the check.
- A device serial that holds unusual white space, such as a no-break space, a
  tab or U+0085, is no longer cut in the device list, where the rest could be
  the serial of another device. It is listed exactly as the adb server sent
  it, or not at all when it holds a carriage return. Such white space next to
  the state no longer makes a device look ready either.
- `typing.get_type_hints` works on the public functions and classes: the names
  in their annotations can be resolved at run time. (`Device.astream` needs its
  return type passed in, see its docstring.)

### Changed

- A dump (`Device.dump`, `Device.adump`, `Device.snapshot`,
  `Device.asnapshot`) and a stream (`logprobe.stream`, `logprobe.astream`,
  `Device.stream`, `Device.astream`) now read each device's API level once
  per dump or stream start, with one more read-only command
  (`getprop ro.build.version.sdk`; a stream with `detect_skips=True` already
  ran it and still runs it once). On Android 8.0 to 9 (API levels 26 to 28),
  an isolated-process uid printed as a name (`u0_i0` to `u9_i9`) is now read
  with 99000, the start of isolated uids there, instead of 90000, so
  `LogEntry.uid` is 9000 higher than before and correct; `Uid(...)`,
  `Package` and `DeviceSummary.isolated` see the corrected uid. `uid_raw`
  is unchanged. Read with 99000, an isolated name whose app id would pass
  99999 (such as `u0_i1000`, which logcat does not print) gives `uid` `None`;
  the reading with 90000 is unchanged. A dump runs the command right after the `shell_v2` check. A
  stream without `detect_skips` runs it for every device after all devices'
  other start commands (package list, device clock, start marker) and before
  any logcat connection opens, so the start marker of `since="now"` is not
  delayed; with `detect_skips=True` it runs where it did before. When the
  command exits with a non-zero status or none, prints no level or takes
  more than 5 seconds, the dump or stream goes on with 90000 as before, and
  a DEBUG message says so (with `detect_skips=True`, its WARNING); an adb or
  device error while it runs fails the dump or the stream start, and a
  dump's `timeout` covers it. `read_file` and `parse_lines` do not know the
  device and keep reading such names with 90000.
- The asyncio stream with a condition on the app, when it leaves a
  connection (a stop, a stall, a flush that ended) while the output of a
  network read it has not queued yet is still decoded, now counts that
  read's wait for a package list (at most 2 seconds) from when that read
  arrived, as it does for every other read. Until now it counted from the
  read before, so the wait could end too early and such lines were judged
  without a list (and counted in `unattributed`) where a list could have
  come in time. The read also counts as a wait of its own in
  `list_waits`.
- `Crash()` without `package` now matches the same lines as
  `Crash(package=...)`, for any app: the `Process: <name>, PID: <pid>` line
  of a Java crash and the `pid: ..., name: ...  >>> <name> <<<` tombstone
  line of a native crash. Until now it matched the `FATAL EXCEPTION:
  <thread>` line of a Java crash (the line before `Process:`) and no native
  crash, so code that uses `Crash()` gets the `Process:` line instead of the
  `FATAL EXCEPTION` line, and native crashes in addition.
- `LogEntry.to_dict()` and `to_json()`, and the JSON and JSON Lines exports,
  now always write `"time_source"`; the CSV export has a `time_source`
  column after `truncated`, followed by `owners` and `ownership` (below). The schema stays `logprobe.entry/1`, because
  only a key is added. An entry pickled by an earlier version has no
  `time_source`: pickles are not meant to move between versions; use
  `to_dict()` or a capture.
- `DeviceSummary.to_dict()` now always writes `"isolated"` (0 without a
  condition on the app). The schema stays `logprobe.summary/1`, because
  only a key is added.
- `LogEntry.to_dict()` and `to_json()`, the JSON and JSON Lines exports and
  captures write `"owners"` (a list) and `"ownership"` when they are set,
  so output without a condition on the app is unchanged there.
- The CSV export has two more columns, `owners` (the names separated by
  spaces) and `ownership`, after `time_source`, in every CSV file, also
  for entries without a condition on the app, whose cells are then empty.
  Code that reads CSV columns by position must expect them.
- `DeviceSummary.to_dict()` now always writes `"list_waits"` and
  `"list_waited"` (0 and 0.0 without a condition on the app), and so does
  every summary a capture stores (`CaptureWriter.finish` writes
  `to_dict()`), so `Capture.summary` carries them too. The schemas stay
  `logprobe.entry/1` and `logprobe.summary/1`, because only keys are
  added.
- logprobe now follows `ANDROID_ADB_SERVER_ADDRESS` as the `adb` command does:
  when neither `adb_server` nor `ADB_SERVER_SOCKET` is given, it connects to
  that host, on the port from `ANDROID_ADB_SERVER_PORT` or 5037. Until now
  it ignored the variable and connected to 127.0.0.1. The host must be an IP
  address or `localhost`: a host name raises `LogprobeError` with code
  `usage_error`, because logprobe never resolves names, and so does an IPv6
  address without square brackets (write `[::1]`, not `::1`). As before, it
  does not start a server at such an address.
- `stream()` and `Device.stream()` refuse an `async` function or async
  generator function as `on_entry` with `TypeError`. It was called, but its
  coroutine was never awaited (its generator never iterated), so it did
  nothing.
- Calling a condition with a `Package` term on an entry without `serial` and
  `package` (from `read_file` or `parse_lines`, or built by hand) logs one
  WARNING per condition on the logger `logprobe.conditions`: such entries
  have no package, so the term is never true for them.
- `parse_lines` logs one WARNING on the logger `logprobe.read` with the number
  of unparsed lines, if any of the lines it read were unparsed, as `read_file`
  does.
- The end of a `with` block no longer raises the stream's error a second time
  when the loop over the stream raised it already, so code that catches it
  inside the block goes on. Code that does not catch it sees it once, as
  before; `join()` and an `on_entry` exception behave as before.
- The live streams log through the loggers `logprobe._stream.state` and
  `logprobe._astream.state` (until now `logprobe._stream` and
  `logprobe._astream`). Both are still children of the `logprobe` logger.
  The `__module__` of `LogStream`, `AsyncLogStream`, `stream`, `astream` and
  `DeviceInfo` now names the submodule that defines them. (#35, #42, #45)
- `logprobe.devices()`, `Device(...)` and `Device.aopen(...)` open one
  connection to the adb server instead of two: the connection that shows the
  server is there now carries the request for the device list. (When the
  server has to be started, more connections follow the start.) (#106)
- A system that refuses the socket option `TCP_NODELAY` no longer makes a
  connection to the adb server fail: the option only saves time.
- logprobe now depends on one package,
  [adbwire](https://github.com/NekoBend/adbwire) (itself standard library
  only), which works out the adb server's address, finds the `adb` executable
  and starts the server. The API, the error codes and the keys of `details`
  stay. What is different:
  - On Windows adb must be an `.exe` file. An `adb.bat` or `adb.cmd` is no
    longer used.
  - The environment variable `ADBWIRE_ADB` can name the adb executable. It is
    read after `LOGPROBE_ADB` and before `PATH`.
  - `PATH` entries, `ANDROID_HOME` and `ANDROID_SDK_ROOT` that are not full
    paths are skipped on every system, not only on Windows.
  - When `adb start-server` ends with success but no server answers, logprobe
    looks for it until 20 seconds after the start instead of once.
  - `details["start_server_output"]` holds stderr and stdout instead of one of
    them, escaped to printable ASCII as in a Python string literal.
  - A path to adb that ends in a slash (on Windows also a backslash), or in
    such a slash and a dot, is refused, because it names a directory.
  - Before `adb start-server` runs there is one more attempt to connect. On
    Windows a refused attempt can take about 2 seconds.
  - The texts of the errors about a malformed address are worded differently.

## [0.1.0a1] - 2026-11-20

The first tagged release. It contains everything since the repository was made
public on 2026-11-18; the items below are the changes after that first public
commit that a user can see.

### Added

- `detect_skips=True` on `logprobe.stream`, `logprobe.astream`,
  `Device.stream` and `Device.astream`. On devices whose logd skips the lines
  of a slow reader without notice (API 25 and below, and API 30), the reader
  closes and reopens its connection when its queue stays full, so the loss can
  be reported as a `Gap` with the cause `stalled`. Off by default; without it
  no extra device command runs. (#1)
- Filtering by app now works on devices: `Package(...)` conditions and the
  `package=` shortcut in `Device.dump`, `Device.adump`, `logprobe.stream` and
  `logprobe.astream`, which set `LogEntry.package`. Until now they raised
  `NotImplementedError`. The app of a line comes from its uid and the device's
  list of installed packages (`pm list packages -U`, or
  `dumpsys package packages` when `pm` rejects `-U` or gives no usable list,
  as on Android 7). (#3)
- `logprobe.__version__`. It is read from the installed package's metadata
  when first used, and is `0+unknown` when no installed metadata is found.
  (#10)
- Gaps are also logged on the `logprobe` logger: the first gap of each reason
  on a device is a WARNING, later ones are counted, and if any reason
  repeated, one WARNING at the end of the device's read gives the counts.
  (#15)

### Fixed

- The asyncio stream no longer drops the rest of a network read when it ends
  between two batches of that read (a plain `stop()`, a flush that ended, a
  late start marker). Except on a kill, both streams now process every
  complete line of the reads they took and deliver the matching entries, up
  to a pending flush marker. (#2)
- A flush ends as `timed_out`, not `done`, when its budget cut a package-list
  command short (seen on Windows with Python 3.12). (#9)
- A flush ends as `timed_out` when a reconnect handshake passes a deadline set
  by the flush budget, instead of failing the stream with an adb error (seen
  on Windows with Python 3.12). (#16)
- On Windows, the search for the `adb` executable no longer resolves relative
  `PATH` entries (such as `./` or `bin`) or a relative `ANDROID_HOME` or
  `ANDROID_SDK_ROOT` against the current directory, skips `PATHEXT` entries
  that hold a path separator, and runs `adb start-server` with
  `NoDefaultCurrentDirectoryInExePath=1` unless that is set already. (#20)
- A chatty notice whose count has more than 18 digits is read as an ordinary
  line instead of raising, and a device list line whose serial holds a NUL,
  bytes that are not UTF-8, or more than a request can carry is skipped. (#21)
- Limits on what an adb server that breaks the protocol can make logprobe
  hold or wait for: a shell packet that declares more than 16 MiB is an
  `adb_error`, the commands logprobe runs itself stop with an `adb_error` past
  64 MiB of output (`Device.shell` keeps no limit), and the `timeout` of a
  host query (device list, features, server version) covers the whole
  exchange instead of each receive. A dump still has no overall limit (see
  #24). (#22)
- A reconnect no longer fails when a delivered line has a time without a
  zone; such lines are not matched on resume, so they can be delivered on
  replay, including lines that `since="now"` had skipped.
  The asyncio stream counts bytes that complete no line as data when it
  decides whether the connection went quiet. (#23)

### Changed

- The README states the tested Python versions and platforms, and the package
  metadata has matching classifiers. (#14)
- The repository has a security policy, `SECURITY.md`, which says how to
  report a vulnerability. (#12)
- The `detect_skips` documentation says that the option's own reconnect can
  lose lines, and that some of those losses go unreported. (#18)
- The dump documentation says that a dump keeps the matching entries until
  logcat exits and has no overall deadline, so an adb server or device that
  ignores `-t` can make it grow without limit.
  The README says that CI does not test the free-threaded build (3.14t) and
  gives the result of a one-off check on it. (#24)

[Unreleased]: https://github.com/NekoBend/logprobe/compare/v0.1.0a3...HEAD
[0.1.0a3]: https://github.com/NekoBend/logprobe/releases/tag/v0.1.0a3
[0.1.0a2]: https://github.com/NekoBend/logprobe/releases/tag/v0.1.0a2
[0.1.0a1]: https://github.com/NekoBend/logprobe/releases/tag/v0.1.0a1
