# Snapshots and live streams

A snapshot (`Device.dump`, `Device.adump`) returns what a device's log holds
now. A live stream reads logcat from one or more devices as lines arrive. It
reconnects by itself when a connection drops, skips the replayed lines it
recognises, and reports what it could not deliver as `Gap` records and in a
summary. This page explains how to take a snapshot, and how to start, read,
stop and check a stream, with the blocking API (`logprobe.stream`,
`Device.stream`) and the asyncio API (`logprobe.astream`, `Device.astream`).

It assumes you can already create a `Device` (see [connecting.md](connecting.md)).
Conditions are covered in [conditions.md](conditions.md), entry fields in
[entries.md](entries.md) and error codes in [errors.md](errors.md).

## Take a snapshot with dump and adump

```python
# Methods of Device:
def dump(
    where=None, *, tail=None, level=None, tag=None, message=None, package=None,
    pid=None, timeout=None, max_entries=None, keep="oldest", since=None,
    buffers=None,
) -> list[LogEntry]: ...
async def adump(...) -> list[LogEntry]: ...  # the same arguments
```

`device.dump()` runs `logcat -d` once on the device, in the same format as a
stream, and returns when logcat has printed everything. `await device.adump()`
does the same on asyncio. Both return a `list` of entries in log order, all held
in memory. A full log buffer can hold hundreds of thousands of lines, so pass
`tail` or a condition when that matters.

- `tail=N` makes logcat on the device pick its last N log records; the
  condition and the shortcuts filter those afterwards. logcat counts the
  records of every process, tag and level in the buffers it reads, the
  kernel buffer included when it reads that one (see
  [Choose the log buffers](#choose-the-log-buffers-with-buffers)).
  `dump(tail=1000, level="W")` returns the entries at level W or above among
  the last 1,000 records, not the last 1,000 warnings, and on a busy device
  the records you look for can be pushed out of the last N by records that
  other processes logged just before the dump. A record whose message has
  several lines counts once and gives one entry per line, so the list can
  hold more than N entries: on the API 26 emulator, `log` with a three-line
  message wrote one record, and `logcat -t 1` printed all three lines of it.
  `-t 1` prints all the lines of a multi-line record when that record is the
  last one.
- `since=datetime` starts at that time: logcat gets `-d -T <time>` (epoch
  seconds with six digits of microseconds). The time must be
  timezone-aware, and it is a time on the device's clock: when the host clock
  and the device clock differ, the start shifts by the difference. A line
  logged earlier (logcat may print a few) is left out; a line whose time has
  no zone (one that does not parse) cannot be compared and is returned.
  `since` cannot be combined with `tail`. **When the device's log buffer no
  longer reaches back to `since`, logcat starts with the oldest line it still
  holds, and nothing tells that lines are missing.** See
  [Start from a time](#start-from-a-time-with-sincedatetime).
- `max_entries=N` returns at most N matching entries (entries, not records:
  `tail` limits the records logcat sends, before the filtering). With
  `keep="oldest"` (the default) they are the first N, and the dump stops
  reading as soon as it has them. With `keep="newest"` they are the last N,
  after reading everything, so the dump reads as much and takes as long as
  without the limit (it only holds less). **A list cut this way looks like a
  complete one:** when `len(entries)` equals N, more entries may have matched;
  only a shorter list is known to be all of them.
- `buffers=("main", "crash")` reads only those log buffers. See
  [Choose the log buffers](#choose-the-log-buffers-with-buffers).
- `timeout=seconds` limits the whole call: the feature check, the API level,
  the package list, opening logcat and every read. Past it, `DumpTimeoutError` is raised;
  a wait notices it within a quarter second. A dump that already has
  everything it needs (logcat ended, or `max_entries` reached) returns even
  if processing took it a moment past the limit. Without `timeout` there is
  no overall limit: once logcat is running, only a read that waits 30
  seconds for any byte raises `DumpTimeoutError`. Limits of the timeout: with
  it, the blocking dump counts the 30 seconds of silence from the start of a
  read rather than from its last byte, so a shell packet whose parts take
  longer than that in all fails as a silent device; and when a step ends just
  as the time runs out, the error can name the step's own limit (a package
  list command that took too long, or 30 seconds without output) instead of
  the timeout. On asyncio, when the connection closes just as the time runs
  out, the error can be `DumpTimeoutError` instead of `device_lost`; both keep
  the entries. The asyncio dump can also end up to one tick of the host's
  monotonic clock before the timeout (about 16 ms on Windows with CPython
  3.12), because an asyncio timer can fire that much early.
- Known limitation: logprobe does not enforce `tail` itself. Without
  `max_entries` and `timeout`, an adb server or device that ignores `-t`, or
  never ends its output, can make the list and the time the dump takes grow
  without limit.
- `where` and the shortcuts are those of a stream; see
  [conditions.md](conditions.md).
- A snapshot returns no gaps and no summary; it logs the gaps it finds (a
  `chatty` notice), as described under [Gaps](#gaps-where-lines-may-be-missing-or-repeated).
  A `chatty` notice is returned as an ordinary entry. logprobe's own marker
  lines are left out.
- A final line without a line feed is returned only when logcat exited
  normally.
- Before `logcat -d`, the dump reads the device's API level (`getprop
  ro.build.version.sdk`, a read-only command of at most 5 seconds), so that
  isolated-process uid names are read right on Android 8 and 9 (see
  [entries.md](entries.md#uid-and-uid_raw)). When the command fails or takes
  longer, the dump goes on and reads them as on Android 10 and later.
- With a `Package` term or `package=`, the dump first takes one list of the
  device's installed packages (`pm list packages -U`, or
  `dumpsys package packages`; each command may take 5 seconds) and judges
  every line by it; see [conditions.md](conditions.md#package). An INFO names
  each watched package that is not installed, and a WARNING each that runs
  under a system uid.
- `adump()` starts no thread and never starts the adb server. Invalid arguments
  raise when it is awaited. Cancelling the task closes the connection.

Errors:

- Before any I/O: `TypeError` for a wrong type (a bool is not a valid `tail`,
  `timeout` or `max_entries`; `since` must be a `datetime`), and `ValueError`
  for `tail` or `max_entries` below 1, a `timeout` that is not a finite number
  above 0, a `keep` other than `"oldest"` or `"newest"`, a naive `since`,
  `since` together with `tail`, or a bad shortcut value.
- `LogprobeError` with code `adb_error` (for example the device lacks
  `shell_v2`, or the adb server refused the request, did not answer or broke
  the protocol; see [errors.md](errors.md#adb_error)), `logcat_failed` (logcat
  exited with a non-zero status; `details` has `exit_status`, and `stderr` as
  text decoded from its last 2000 bytes), `device_lost` (the connection closed
  before logcat reported its exit status; the partial last line is dropped),
  `device_not_found`, `device_offline`, `device_unauthorized` or
  `adb_server_unavailable`. With a `Package` term, `device_command_failed`
  when the package list failed: a non-zero exit status, none at all, no
  usable output, or a command that took more than 5 seconds (see
  [errors.md](errors.md#device_command_failed)).
- `DumpTimeoutError` (a `TimeoutError`) when the device sends no byte for 30
  seconds once logcat runs, or when the dump does not finish within `timeout`.
- An error raised after the dump began to read keeps what it had collected:
  `error.entries` is a tuple of the entries by then, in log order (at most
  `max_entries`). It is empty for an error before that, and for every other
  `LogprobeError`. Ctrl-C (`KeyboardInterrupt`) and a cancelled `adump()`
  task carry no entries. The blocking dump counts a line only once the shell
  packet that holds it is complete, so a line in a packet cut off by the
  error may be missing from `entries`.

```python
try:
    entries = device.dump(level="E", timeout=10)
except logprobe.DumpTimeoutError as error:
    entries = list(error.entries)  # what came in the 10 seconds
```

### Get the outcome instead of an exception: snapshot and asnapshot

`device.snapshot()` (and `await device.asnapshot()`) reads as `dump()` does,
with the same arguments (except `since`, which it does not take yet), but
returns a `DumpResult` instead of raising for what happens on the device or
the adb server:

| Field | Meaning |
| --- | --- |
| `serial` | The device. |
| `entries` | The matching entries read, in log order (a tuple; at most `max_entries`). |
| `ended` | `True` when logcat finished and everything it printed was read; `False` after an error, the timeout, or when the read stopped at `max_entries` with `keep="oldest"`. |
| `limited` | `True` when `max_entries` cut the list: more entries matched than it keeps (`keep="newest"`), or the read stopped once it had them (`keep="oldest"`, so more may have matched; also when exactly `max_entries` matched before the end). `False` when the read went on to the end and every matching entry is in the list. |
| `error` | The `LogprobeError`, `DumpTimeoutError` or `TimeoutError` that ended the read, or `None`. |
| `complete` | `ended`, not `limited`, and no `error`: these are all the matching entries of what logcat printed (with `tail`, of its last records only). |
| `reports_cut` | With `Crash(report=True)` or `Anr(report=True)`, the crash and ANR reports longer than 2,000 lines whose rest was left out (see [conditions.md](conditions.md#the-whole-report-reporttrue)); 0 without it. It does not affect `complete`. It is counted as the lines are read, before `max_entries` chooses which entries to keep: with `keep="newest"` and `max_entries=1`, for example, the result can hold one later, unrelated entry and still show `reports_cut=1`. With `keep="oldest"`, the read stops once the list is full: the blocking snapshot still counts the cuts in the rest of the read it was in, but `asnapshot()` reads in batches of about 8 KiB and stops after the batch that filled the list, so it can count fewer cuts than `snapshot()` on the same log. |

```python
result = device.snapshot(level="E", timeout=10, max_entries=1000)
if not result.complete:
    print("partial:", result.to_dict())
for entry in result.entries:
    print(entry.message)
```

`result.to_dict()` gives `schema` (`"logprobe.snapshot/1"`), `serial`,
`count`, `ended`, `limited`, `complete` and `reports_cut`, and `error` as `{"code": ...,
"message": ...}` when there is one (the code `"timeout"` for a timeout). It
leaves the entries out; write them with `export_logs`. With `keep="oldest"`,
the read stops at the entry that fills the list, so an error or an exit
status that arrived in the same read as that entry is not reported (the
asyncio snapshot reads in larger batches, so this is more likely there).
Invalid arguments still
raise `TypeError` or `ValueError`, Ctrl-C still raises `KeyboardInterrupt`,
and cancelling the `asnapshot()` task still raises `CancelledError`.

## Create a stream, then start it

`logprobe.stream(devices, ...)` reads several devices in one stream.
`device.stream(...)` is the same as `logprobe.stream([device], ...)`. Both
return a `LogStream` that is not started yet. Start it with a `with` block (or
call `start()`), then iterate it:

```python
import logprobe

device = logprobe.Device()
with device.stream(level="W") as stream:
    for entry in stream:
        print(entry.logged_at, entry.tag, entry.message)
```

The arguments are the same for both functions, except that `devices` and
`on_device_error` exist only on `logprobe.stream` (and `logprobe.astream`):

| Argument | Default | Meaning |
| --- | --- | --- |
| `devices` | required | `Device` objects or serial strings; at least one, no serial twice. |
| `where` | `None` | A condition; only entries that match it are delivered. |
| `level`, `tag`, `message`, `package`, `pid` | `None` | Shortcuts, combined with `where` by AND. See [conditions.md](conditions.md). |
| `since` | `None` | `None` starts with the backlog the device still holds; `"now"` skips it; a timezone-aware `datetime` starts at that time on the device's clock. See [Skip the backlog](#skip-the-backlog-with-sincenow) and [Start from a time](#start-from-a-time-with-sincedatetime). |
| `on_entry` | `None` | A callback for every entry, called on a consumer thread (blocking API only). |
| `reconnect` | `60.0` | Reconnect budget in seconds, per device. It is not a deadline, and `0` does not turn reconnecting off: connections that logd cut off are still resumed (until three in a row each end within a second), and so are those that `detect_skips` closed. See [Reconnect and resume](#reconnect-and-resume). |
| `idle_timeout` | `None` | Seconds a connection may bring no data before the reader closes it and connects again. A quiet device is reconnected too, every `idle_timeout` seconds. See [`idle_timeout`](#a-connection-that-stays-silent-idle_timeout). |
| `on_device_error` | `"stop_all"` | What a device's failure while the stream runs does to the others: `"stop_all"` ends the whole stream, `"continue"` ends only that device. See [Several devices in one stream](#several-devices-in-one-stream). |
| `detect_skips` | `False` | Also detect lines that an older logd skips without notice when the consumer falls behind. Its own reconnect can itself lose lines. See [Detect skipped lines with `detect_skips`](#detect-skipped-lines-with-detect_skips). |
| `buffers` | `None` | The log buffers to read, such as `("main", "crash")`; `None` reads the device's default ones. See [Choose the log buffers](#choose-the-log-buffers-with-buffers). |
| `buffer_lines` | `10_000` | Most lines queued for the consumer, over all devices (at least 1). A limit on the queue, not on memory: see [Back-pressure](#back-pressure-a-slow-consumer-makes-the-readers-wait). |
| `buffer_bytes` | `4 * 1024 * 1024` | The same limit in bytes of logcat output (at least 65536). |

A serial string becomes `Device(serial)` with the default server settings, so
creating the stream contacts the adb server (and may start it) and may raise
`LogprobeError` for a missing or unusable device. To use another adb server,
pass `Device` objects.

Wrong arguments fail when the stream is created: `TypeError` for a wrong type
(a bool is not a number), and `ValueError` for a value out of range, an empty
`devices`, a malformed serial string or a repeated serial.

`start()` runs on the calling thread. It checks each device in turn (the device
must support the `shell_v2` feature, otherwise `adb_error`; with a condition
on the app it takes the device's package list, see
[Filter by app](#filter-by-app-extra-commands-and-messages); it reads the
device's API level once with `getprop ro.build.version.sdk`, which tells how
isolated-process uid names are read (see
[entries.md](entries.md#uid-and-uid_raw)), after every device's other start
commands and before any logcat connection opens (with `detect_skips`, as the
first command after the feature check), and goes on when that command fails or
takes more than 5 seconds), opens one logcat
connection per device, and then starts one reader thread per device, plus a
consumer thread when `on_entry` is given. When a step fails, everything that
was opened is closed and the `LogprobeError` is raised. A stream is used once:
a second `start()` raises `RuntimeError`, also after a failed start.

Each device runs `logcat` with its default buffers (unless you pass
`buffers`), in the `threadtime` format
with the `year`, `usec`, `zone` and `uid` modifiers.

## Read entries by iterating or with a callback

There are two ways to consume a stream. You choose one when you create it.

Iterate it with `for entry in stream`. The entries are handed over on your
thread. Only one iteration can run at a time, and on asyncio only one
`anext()` of it: a second one while the first still waits raises
`RuntimeError`. The loop ends when every device
has ended and the queue is empty. If the stream failed, the error is raised
after the queued entries were delivered.

Or pass `on_entry`. A consumer thread then calls it for every entry, one at a
time, and the stream cannot be iterated (`RuntimeError`). The callback must
return. An `async` function or async generator function is refused with
`TypeError`: its coroutine would never be awaited, its generator never
iterated. Use `astream()` on asyncio. A wrapper or mock that returns a
coroutine (such as `AsyncMock`) may not be detected; nothing awaits it either.
The check unwraps `functools.partial` through its `func`, so a partial
subclass must keep `func` pointing at the wrapped callable. If the callback
raises, including `SystemExit`, the stream is killed, the entries still queued
are dropped, and `join()` raises that exception (after
`kill(wait_callback=False)`, only one raised before `join()` returned; see
below). So does the end
of the `with` block, unless the body raised its own exception (see
[Leaving the `with` block](#leaving-the-with-block)). If the stream had already
failed with another error, that error is raised instead.

```python
import time


def handle(entry):
    print(entry.serial, entry.tag, entry.message)


with device.stream(tag="ActivityManager", on_entry=handle) as stream:
    time.sleep(10)
print(stream.summary.complete)
```

Entries of one device come in the order the device logged them. Entries of
different devices are not reordered. Every entry has the `serial` of its
device.

## Stop, flush or kill a stream

A stream runs until you end it or it fails. These calls end it:

| Call | Effect |
| --- | --- |
| `stop()` | The readers notice at their next check, every 0.25 seconds (a blocking reader that waits for log lines: at once), process every complete line of the network reads they took, deliver the matching entries (up to the device's pending flush marker, if it is among them) and end. Once a reader sees the stop, it starts no further read; a read already under way may still bring lines, and those are handled the same way. Output not read, and a line whose end has not arrived (unless it was already cut at the 64 KiB line limit), are not delivered. To end after everything logged so far, use `stop(flush=...)`. |
| `stop(flush=seconds)` | Each device ends at a marker line written into its log after the call. See below. |
| `stop(flush=seconds, deadline=seconds)` | The same, but the whole flush ends within `deadline` seconds of the call, whatever the consumer does. See below. |
| `kill()` | The readers end at their next check and queue nothing more. Queued entries are dropped. `kill(wait_callback=False)` also lets `join()` and the end of the `with` block return without waiting for a running `on_entry` callback (see below). |
| `join(timeout=None)` | Waits for the stream to end and returns its `StreamSummary`. |

`stop()` and `kill()` never block, and you can call them from any thread, from
a signal handler, any number of times. After `kill()` returns, no new entry is
handed to the consumer, except one that another thread was already handing
over. A `stop()` before `start()` makes the stream end at once without
connecting, and without an error.

With `on_entry`, neither `stop()` nor `kill()` interrupts a callback that is
running: `join()` and the end of the `with` block wait until it returns, also
after `kill()` (Ctrl-C ends that wait). A callback that never returns keeps
them waiting. Keep the callback short, and pass `join(timeout=...)` when that
call must not wait longer than a given time.

To end without waiting for the callback, call `kill(wait_callback=False)`, from
any thread, also while `join()` waits. `join()` and the end of the `with` block
then wait only for the readers and the package list threads, as after Ctrl-C,
and may return while the callback is still running: `callback_running` tells
whether it is. If the callback raises after `join()` returned, the exception is
logged as an ERROR on the logger `logprobe._stream.state` and not raised by
`join()`; one raised before that is raised as usual. The cut-off is the moment
`join()` decides, just before it returns. An entry that was already being
handed over when `kill()` was called can still reach the callback after
`join()` returned, even if `callback_running` was false at that moment. After
a plain `kill()`, `join()` and the end of the `with` block still wait for the
callback.

A reader inside a long `Message.matches` search (see
[Message](conditions.md#message)) checks for a stop or a kill only after the
search returns. `join()` and the end of the `with` block wait for that reader,
and so does the cleanup when Ctrl-C arrives during them. On asyncio the search
runs on the event loop, so the whole loop waits.

After `stop()` you keep iterating until the loop ends by itself:

```python
with device.stream(tag="ActivityManager") as stream:
    for entry in stream:
        if "Start proc" in entry.message:
            stream.stop()  # the loop delivers what is queued, then ends
```

`join()` raises `TimeoutError` when `timeout` passes; the stream keeps running.
It raises the error that ended the stream, the same object every time, or the
exception that `on_entry` raised. It raises `RuntimeError` before `start()` and
when called from inside `on_entry`. Without `on_entry`, the readers can end
only when the queue is consumed or the stream is stopped.

### Leaving the `with` block

What happens at the end of the `with` block depends on how you consume the
stream:

- Iterated stream: if the loop ran to its end, the block waits for the readers.
  If you leave earlier (with `break`, `return` or an exception), the stream is
  killed and the queued entries are dropped. In both cases, when the body
  raised nothing, the block raises the stream's error, if there is one and
  the loop did not raise it already.
- Stream with `on_entry`: the block calls `stop()`, unless you already called
  `stop()` or `stop(flush=...)`, and waits until the queued entries were given
  to the callback. A pending flush is waited for. If the body raised, the block
  calls `stop()` in any case, which ends a pending flush as a `stop()` does
  (`cancelled`, or `done` on a device whose marker was already read).
- An exception from the body goes on unchanged. If the stream failed with a
  different error meanwhile, that error is logged.
- Ctrl-C kills the stream. All waits are cut into 0.25 second slices, so
  Ctrl-C works while waiting, also on Windows.

The loop raises the stream's error after the entries queued before it. The
end of the block does not raise it a second time, so you can catch it inside
the block or around it. This holds also when another thread or task ran the
loop and raised the error before the block began to end: then that code must
pass the error on (for example through the result of its future or task),
because the end of the block does not. (A Ctrl-C that lands exactly as the
loop's raise completes can replace the error after it was counted as raised;
if the body then catches that Ctrl-C, the end of the block raises nothing.)
Catching it
around the whole block also catches an error that the block itself raises
when the body raised nothing and the loop did not end:

```python
try:
    with logprobe.stream([device]) as stream:
        for entry in stream:
            ...
except logprobe.LogprobeError as error:
    print(error.code, error.details.get("serial"))
```

### Flush: end after the lines logged so far

`stop(flush=seconds)` writes a marker line into each device's log, and each
device's reader ends at its marker. The marker is written after the call, so
lines logged shortly after it can be included, and each device has its own
cutoff. The connections stay open until then, and the stream ends by itself.
A device's flush ends as `done` when its reader saw the marker. At that
moment the last matching entries before it may still wait for room in the
queue, so keep consuming until the stream ends (a `kill()` can still drop
them). Gaps still apply: a
`Gap` before the marker means lines may be missing. `seconds` is a budget. Writing the marker,
receiving, processing and reconnecting use it up. Time a reader spends waiting
for room in a full queue does not count, so a slow consumer does not use it up.

The marker is an ordinary log line with the tag `logprobe` and the message
`flush-` followed by 32 hex digits. Other readers of the device log, such as
`adb logcat`, see it. logprobe never delivers or counts its own marker lines,
also ones that earlier runs left in the log.

How each device's flush ended is in `summary.devices[i].flush`:

| Value | Meaning |
| --- | --- |
| `done` | The marker came back. |
| `timed_out` | The budget ran out, or the deadline passed. |
| `failed` | The marker could not be written: the command exited with an error. |
| `cancelled` | A `stop()`, `kill()` or a failure of the stream came first. |
| `not_requested` | No flush was requested, the flush is still pending, or the device had ended before the request. |

A flush that did not end as `done` makes the summary incomplete. The stream
raises nothing for it. Other rules:

- While the connection to a device is down, or
  [another device has its serial](#another-device-with-the-same-serial), no marker is
  written. It is written after the next connection to the device; `seconds` runs on
  meanwhile. Another device is told by its boot id: when the first one did not give
  its own, the marker can be written into the log of the other.
- `stop(flush=...)` does nothing after a `stop()` or an earlier
  `stop(flush=...)`. Before `start()` it is the same as `stop()`.
- A `stop()` while a flush is pending ends it as `cancelled`, unless its marker
  is in the output the readers took; then it ends `done`.
- A consumer that does not take entries holds a flush up until a `stop()`,
  a `kill()` or the deadline.
- It takes the queue's lock for a moment, so do not call it from a signal
  handler.
- `flush` must be a positive, finite number: `TypeError` for another type (a
  bool is not a number), `ValueError` for NaN, infinity, zero or a negative
  value.

`deadline=seconds` (only together with `flush`, and at least as long) limits
the whole flush the way a clock does: it counts from the call, and time spent
waiting for room in the queue counts too. When it passes, the stream stops as
after `stop()`: the queue's limits no longer apply, so the readers no longer
wait for a consumer that stopped taking entries, and what was queued can
still be taken. Each device whose flush has not ended then ends it as
`timed_out`, as `stop()` would end it as `cancelled`; a marker that is
already in the output a reader took still counts (`done`), and a device
whose flush ended before the deadline keeps its result. A `stop()` or
`kill()` before the deadline ends a pending flush as `cancelled`, as without
a deadline; a marker command whose error arrives only after the deadline
ends the flush as `timed_out`. A device whose last lines before the marker are
still waiting for a package list at the deadline may end as `done` or
`timed_out`, depending on which reader notices the deadline first, and one
whose list check ends after a `stop()` that came just before the deadline may
end as `timed_out`. The readers notice the deadline at their next check, at
least every 0.25 seconds. When the start ends early with an error, or (on
asyncio) when a `stop()` ends it before the event loop took in a flush asked
for from another thread, the flush may stay `not_requested`, also after its
deadline passed. A `not_requested` flush does not make a summary incomplete,
so when the start fails on one device with an error, the other devices'
summaries can show `complete=True` although their flush never ended. `deadline` must be a
finite number not below `flush`: `TypeError` for another type (a bool is not
a number), `ValueError` for NaN, infinity or a value below `flush`, and also
when it is given without `flush`.

### Stop in steps

To end a stream without waiting for long and keep as much as possible, go
from the gentlest step to the hardest:

```python
stream.stop(flush=5, deadline=10)  # 1. what was logged so far, within 10 s
try:
    summary = stream.join(timeout=15)  # 2. wait for the end, but not forever
except TimeoutError:
    stream.kill(wait_callback=False)  # 3. drop what is queued and end now
    summary = stream.join()  # 4. wait for the readers to leave
```

1. `stop(flush=..., deadline=...)` asks for everything logged until now and
   bounds that request. Each device's `flush` in the summary tells how it
   ended.
2. `join(timeout=...)` only stops waiting; it raises `TimeoutError` and the
   stream keeps running. Leave it more time than the deadline: after the
   deadline the readers still deliver what they had read, and with `on_entry`
   the callback still gets the queued entries.
3. `kill()` drops the queued entries and ends the readers at their next check.
   `wait_callback=False` (blocking API) also stops `join()` from waiting for an
   `on_entry` callback that does not return; with a plain `kill()`, `join()`
   waits for it.
4. `join()` then returns soon. A blocking reader that waits for log lines ends at
   once, because its connection is shut down; one that waits for room in the
   queue or for a reconnect ends at its next check, every 0.25 seconds. `join()`
   has no time limit of its own, though: a package list that a reader left
   running may take longer to notice (see
   [Filter by app](#filter-by-app-extra-commands-and-messages)), and a reader
   in the middle of a long regular-expression search of a `Message` condition
   ends only when the search does.

On asyncio the steps are the same, with `stream.kill()` and
`await stream.join(timeout=...)` (or `asyncio.timeout` around
`await stream.join()`); its readers end only while the event loop runs.

## Gaps: where lines may be missing or repeated

A `Gap` marks a place in a device's stream where lines may be missing or
repeated. Plain iteration skips gaps. `stream.items()` yields them in place,
where the stream noticed them, together with the entries:

```python
with device.stream() as stream:
    for item in stream.items():
        if isinstance(item, logprobe.Gap):
            print("gap on", item.serial, item.reason, item.cause, item.lost)
        else:
            print(item.message)
```

A `Gap` has these fields:

| Field | Meaning |
| --- | --- |
| `serial` | The device the gap belongs to. |
| `reason` | `ring_rotated`, `continuity_unknown` or `device_reported` (below). |
| `cause` | `released` (logd cut the reader off), `disconnected` (the connection was lost, or logcat ended or failed), `stalled` (the reader closed the connection itself, see [`detect_skips`](#detect-skipped-lines-with-detect_skips)), `idle` (the reader closed a silent connection, see [`idle_timeout`](#a-connection-that-stays-silent-idle_timeout)) or `notice` (for `device_reported`). |
| `detected_at` | Host clock, aware UTC: when the `chatty` notice was read, or, for the other reasons, when the reconnect was planned (before the new connection opened). |
| `start_at` | Roughly where in the device's time the gap lies; a hint, not a bound. `None` when unknown. |
| `lost` | The number of lost lines when the device says so, else `None`. |

The reasons mean:

- `ring_rotated`: lines read before a disconnect had not come back when the
  resume check ended, so the device probably no longer has them. Lines after
  them may be missing too. The number is not known (it can be 0). If those
  lines do come back later, they are delivered a second time.
- `continuity_unknown`: the stream could not verify that the new connection
  continues the old one. Lines may be missing or repeated. A stream that
  ends (by a stop, say) while it still compares the new connection's lines
  with the old ones reports it too, if a line with a time had got through by
  then, whether or not the condition matched it.
- `device_reported`: an Android 7 device wrote a `chatty` notice that it dropped
  lines. `lost` holds the count. The notice line is also delivered as an entry
  (if it matches the condition), and the gap comes right before it.

Gaps are not filtered by the condition. `gap.to_dict()` returns a dict that
`json.dumps` accepts, with `"schema": "logprobe.gap/1"`.

Gaps are also logged on the `logprobe` logger, so that they are seen without
`items()`: the first gap of each reason on a device is a WARNING, later ones of
that reason are only counted, and when the device's read ends one WARNING gives
those counts (none when there were no later gaps), also when the read ended
with an error or a stop. A dump (`Device.dump`, `Device.adump`) logs its gaps
the same way, also when it fails or is cancelled. The messages are logged on
the thread of the device's reader (the event loop for an asyncio stream or
`adump`), so a slow logging handler slows the read; use a queue-based handler
(`logging.handlers.QueueHandler`) for a slow destination.

## Reconnect and resume

When the connection to a device ends (the adb server restarted, the cable was
pulled, logd cut the reader off, or logcat exited), the stream connects again.
It starts the new connection one second before the newest line it had read,
and drops the replayed lines it recognises, so that usually nothing is missing
or repeated (the limits are listed below). Each reconnect adds 1 to
`reconnects` in the summary and is logged as a warning (an `idle_timeout`
reconnect as INFO). If the stream cannot verify the result, it reports at most
one gap for that disconnect.

How a connection ended decides what happens next:

| The connection | What the stream does | Error when it gives up |
| --- | --- | --- |
| was cut off by logd (exit status 1 and logcat's "unexpected EOF" message) | Reconnects at once. This is not a failure, unless three connections in a row each end within one second of opening. | `logcat_failed` |
| was closed by the reader itself after waiting a whole second for room (`detect_skips`), before an exit status arrived | Waits until the queue is at most half full, then reconnects. This is not a failure and never counts as a quick end. | none |
| was closed by the reader itself because nothing came for `idle_timeout` seconds | Reconnects at once. This is not a failure, uses no budget and never counts as a quick end. | none |
| was lost: closed without an exit status | Counts a failure and retries. | `device_lost` |
| ended with exit status 0, or 128 or higher (a signal) | Counts a failure and retries. The first such retry after the start, and the first after each stable connection, is immediate. | `device_lost` |
| failed with another status before any standard output, on the first connection | Ends the stream at once. | `logcat_failed` |
| failed with another non-zero status | Counts a failure and retries. | `logcat_failed` |

Each device has its own budget of `reconnect` seconds, shared by its
failures. The budget counts from the first failure after the last stable
connection: a connection that stayed open for 10 seconds after its first
standard output is stable and resets the budget and the waits. The waits
between attempts are 1, 2, 4, 8, 16 and then 30 seconds, never longer than the
budget that is left.
The budget is checked when a failure happens, so it is not a strict deadline:
an attempt that starts just before it runs out can still connect afterwards. A
reconnect attempt that fails before a connection exists also counts. When the
budget is used up after such attempts, the error depends on the last attempt:
`adb_server_unavailable` or `adb_error` as raised, `device_lost` when the
device was not found, offline or unauthorized, and `adb_error` for anything
else (for example a timeout or a broken connection).

- `reconnect=math.inf` never runs out of budget. A first connection that
  fails before any standard output (see the table), a late start
  marker or a broken shell protocol still end the stream.
- `reconnect=0` does not recover a lost connection, an ended logcat or a failed
  logcat. Connections that logd cut off are still resumed, and three in a row
  that each end within one second end the stream with `logcat_failed`.
  Connections the reader closed itself (`detect_skips`) before an exit status
  arrived are always resumed. When a read holds both the stall and logcat's
  exit status, the exit status decides, as in the table.
- When different failures share one budget, the failure that finds the budget
  used up decides the error.
- Reconnecting never starts the adb server.

### Another device with the same serial

A stream connects again by serial, and another device can have taken it: the
serial of an emulator is only its port. So the command that starts logcat first
prints who the device is (a few `getprop` values and the kernel's boot id), and the
stream compares that with the first connection that said it before it takes a line.

| After a reconnect | What the stream does |
| --- | --- |
| The same device, also after a restart | Goes on. |
| Another device | Ends with `device_lost`; `details["reason"]` is `"another_device"`. |
| It cannot be told | Ends with `device_lost`; `details["reason"]` is `"identity_unknown"`. But it goes on when only the connection had ended (the first three rows of the table above), the device had said who it is on that connection, and the next one came at the first attempt. |

No line of a device that ends the stream this way is delivered, and no flush marker
is written on it (if the device gives its boot id, which that is checked with).

What counts as the same device:

- It has not restarted since: the boot id is the same.
- A phone after a restart: its own serial number (`ro.serialno`) is the same. A
  number that only stands for "none", such as `unknown` or only zeros, does not
  count.
- An emulator after a restart: the name of its virtual device is the same. Two
  virtual devices with the same name, serial number and image, such as two copies
  started with `-read-only`, count as one.
- A device that comes back with another build, after a system update for example,
  counts as one that cannot be told.

A device that could not be recognized after a restart gets a warning at the first
connection.

### A connection that stays silent: `idle_timeout`

A connection can stay open while nothing comes through it, for example when
the network between the host and a remote adb server stops passing data
without closing the connection. By default the stream then waits for as long
as it takes, and `reconnect` never comes into play. With
`idle_timeout=seconds`, the reader closes a connection that brought no data
for that long and connects again at once, as in the table above.

- Any data counts, including lines the condition removes and logcat's
  standard error. Time spent waiting for room in the full queue does not
  count as silence. The silence is measured roughly, to a few milliseconds,
  and while the replay of a reconnect is being checked, by up to a quarter
  second, so use a limit of at least a few seconds.
- While the replay of a reconnect is still being checked, the connection is
  not closed: the check ends after one second without data and reports what
  it found, and the limit applies after that. So with a limit below a second,
  the reconnects of a quiet device come about a second apart once a line
  was read (before that there is no replay to check).
- **A device that is simply quiet is reconnected too**, every `idle_timeout`
  seconds for as long as it logs nothing. Each such reconnect opens one more
  shell on the device, which reads
  [who the device is](#another-device-with-the-same-serial) and then becomes
  `logcat` (nothing else), adds 1 to `reconnects`, is
  logged as INFO, and replays the last second before the newest line read,
  as every reconnect does. When no line has been read yet, it repeats the
  first connection's command instead, so with `since=None` it reads the
  device's backlog again, without a replay check. On a quiet device the replay holds only lines
  already read, so they are dropped and no gap is reported, but each
  reconnect has the limits listed below. Choose a limit well above the
  longest pause the device normally has; a busy device seldom reaches it.
- If the reconnect attempt itself fails, it uses the `reconnect` budget like
  any failed attempt, so a server that stays unreachable still ends the stream
  (with `reconnect=0`, at the first failed attempt).
- A gap found after such a reconnect has the cause `idle`.

The resume check keeps the most recent lines (up to 2 MiB or 20,000 lines) to
recognise replayed lines. A gap is reported only when the check can tell, so
some losses go unreported:

- Lines that reached logd more than one second after their timestamp (or after
  the device clock stepped back), when logd leaves them out of the replay.
- Lines lost from a buffer in which no line was read during the last second
  before the disconnect, and deletions in the middle of a ring that remove only
  unread lines (logd pruning a chatty source, another tool running
  `logcat -c`).
- Lines an older logd skipped without a notice while the reader was slow: all
  of them without `detect_skips`; with it, those skipped before the reader had
  waited a whole second for room (see
  [Detect skipped lines](#detect-skipped-lines-with-detect_skips)).
- Lines that do not parse: a replayed one is delivered twice without a gap.

It may also report too much: `ring_rotated` when the ring dropped only lines
that had been read or when the replay came more than one second late (the
late lines are then delivered a second time), and
`continuity_unknown` with repeated lines when logd replays from before the
resume point and the kept lines no longer cover it.

## Choose the log buffers with `buffers`

Android keeps its log in several buffers. Without `buffers`, a dump and a
stream read the ones logcat reads by default, which depend on the release
and the device (on the emulators logprobe was tested with: `main`, `system`
and `crash` on API 24, 26, 28 and 29, and also `kernel` on API 30 to 37). Pass
`buffers` to choose them, for example only the crash reports:

```python
crashes = device.dump(buffers=["crash"])
with device.stream(buffers=("main", "crash")) as stream:
    ...
```

- The names are `"main"`, `"system"`, `"crash"`, `"radio"`, `"events"` and
  `"kernel"`; each becomes `logcat -b name`, also when a stream reconnects.
  A name given twice counts once. `"all"`, an empty list, an unknown name and
  a single string (`buffers="main"`) are refused with `ValueError` or
  `TypeError` before anything is sent to the device.
- `since="now"` and `stop(flush=...)` need `"main"`: logprobe writes its
  start and flush markers there. With `buffers` that leave out `"main"`,
  `stream(since="now")` and `stop(flush=...)` raise `ValueError`.
- A buffer the device does not have makes logcat fail: a dump raises
  `LogprobeError` with code `logcat_failed` and logcat's message in
  `details["stderr"]`. A stream ends that device with the same error: by
  default the whole stream ends with it; with `on_device_error="continue"`
  only that device ends, and `items()` yields a `DeviceFailed` for it; when
  every device has failed, iterating and `join()` raise the first error, so
  with a single device the error is raised either way.
- Any buffer can hold personal data (app names, account names, exception
  messages), and `"radio"`, `"events"` and `"kernel"` can hold more than
  `"main"`: phone numbers and network state in `radio`, system events in
  `events`, and kernel messages with hardware and process details in
  `kernel`. When you name them, you receive that data; take the same care
  when you store or share the entries, exports and captures.

## Skip the backlog with `since="now"`

By default a stream starts with the backlog the device still holds. With
`since="now"`, `start()` reads each device's clock (`date +%s`), writes a start
marker line into its log and connects. The stream drops every line up to that
marker and delivers what comes after it. A line logged in the same second as
the start may still come before or after the marker.

The start marker has the tag `logprobe` and the message `start-` followed by
32 hex digits, in the device's main log buffer. Other readers of the device log
see it.

The summary counts what was read before the marker in `lines`, `unparsed`,
`truncated` and `gaps` too; `entries` counts only entries after the marker.
The same holds at the other end: lines that came after a flush marker in the
same network read are counted in those fields, but not in `entries`.
So a line before the marker that does not parse still makes the summary
incomplete. After a reconnect, a replayed line without a time (one that does
not parse, or one whose time has no zone) cannot be matched, so it is
delivered on replay, even when the start marker had caused it to be skipped.

`start()` fails with `device_command_failed` when one of these commands exits
with a non-zero status, ends without an exit status, does not finish within 5
seconds, or `date` does not print a time. The same code ends the stream when the
marker does not come back within 10 seconds of the start of the device's
reading, which begins once all devices are connected. Its `details` has `serial`, `command`, `exit_status` and `stderr`. A device or adb server that
cannot be reached raises its own code instead (see [errors.md](errors.md)).

## Start from a time with `since=datetime`

```python
from datetime import UTC, datetime, timedelta

since = datetime.now(UTC) - timedelta(minutes=5)
with logprobe.stream([device], since=since) as s:
    for entry in s:
        ...
```

With a timezone-aware `datetime`, the first connection gives logcat `-T` with
that time (epoch seconds with six digits of microseconds), so the stream
starts there instead of at the oldest line the device holds. It writes no
marker and runs no extra command (with a condition on the app, `date +%s` runs
as with `since=None`; see [Filter by app](#filter-by-app-extra-commands-and-messages)).

- The time is compared with the times the device prints, so it is a time on
  the device's clock: when the host clock and the device clock differ, the
  start shifts by the difference. A naive `datetime` is refused with
  `ValueError` before any I/O; a type other than `None`, a string or a
  `datetime` raises `TypeError`.
- logcat may print a few lines from before the time, and a reconnect may
  replay some. A line whose time is earlier than `since` is not delivered;
  the summary counts it in `lines` (and `unparsed` or `truncated` where that
  applies) but not in `entries`. A `chatty` notice older than `since` gives no
  gap.
- A line whose time has no zone (one that does not parse, which carries the
  host time) cannot be compared and is delivered, as without `since`.
- A reconnect resumes from the newest line read, as always; one before any
  line with a time was read starts at `since` again.
- **No gap for a time the device no longer holds.** When the device's log
  buffer no longer reaches back to `since`, logcat silently starts with the
  oldest line it still holds. The lines in between are missing, and logprobe
  cannot tell: no `Gap` is reported and the summary looks complete.
- **A time later than the newest line can miss the first new one.** On an
  API 24 emulator, when `since` was later than the newest line the device
  held, logcat sometimes left out the first line logged after it. This is
  not reported either, and the summary can still be complete.

`Device.dump` and `Device.adump` take the same `since` (see
[Take a snapshot](#take-a-snapshot-with-dump-and-adump)).

## Filter by app: extra commands and messages

With a `Package` term or the `package=` shortcut, a stream finds the app of
each line from its uid and the device's list of installed packages. How the
verdict is reached, and which lines are counted as `unattributed`, is in
[conditions.md](conditions.md#package). This section lists what the stream
runs on each device and what it logs.

`start()` runs these commands on each device, after the API level check of
`detect_skips` (without it, every device's API level is read after all
devices' start commands and start markers) and before the start marker of
`since="now"`:

- `date +%s`, with `since=None` or a time, to tell the backlog from new
  lines. When it fails or takes more than 5 seconds, an INFO says so and the
  stream goes on without that clock.
- One package list: `pm list packages -U`, or `dumpsys package packages` when
  `pm` prints that it does not know `-U` or prints no usable list. The list
  has 5 seconds in all. When it fails (a non-zero exit status, none at all, no
  usable output, or no time left), the stream starts anyway, and the device has
  no list for 30 seconds: every line of an app id from 10000 to 19999 whose
  verdict depends on its app is counted as `unattributed` then, also one
  logged before the clock read by `date +%s`.

An adb error in either command fails `start()`.

While reading, the stream takes the list again:

- every 30 seconds, in the background: on a short-lived helper thread
  `logprobe-list-<serial>` in the blocking stream, on a task of that name in
  the asyncio stream. It has 5 seconds, and the reader goes on reading
  meanwhile. `stop()`, `kill()` and `stop(flush=...)` return without waiting
  for it, but a line before the flush marker that needs a list makes the
  reader wait for it within the flush budget; when the budget runs out first,
  the flush ends `timed_out`. `join()` of the blocking stream waits for the
  helper thread, which checks every 0.25 seconds of blocking I/O whether the
  reader ended and may take longer while it parses the output; use
  `join(timeout=...)` to stop waiting sooner (the stream keeps running then;
  see [Stop in steps](#stop-in-steps)).
- for a read with a line that needs a list, at most once in 0.5 seconds.
  Reading that device pauses for at most 2 seconds; the summary counts the
  pauses in `list_waits` and their seconds in `list_waited`.

A list that fails while reading, an adb error included, does not end the
stream, and the device gets no new list for 30 seconds: the last list that
succeeded still decides the app ids it names, and the lines it cannot decide
are counted as `unattributed`.

The stream logs these messages per device, through the `logprobe` loggers:

| Level | When |
| --- | --- |
| WARNING | The first list of the device that failed (once): the command and what went wrong. |
| WARNING | The first line of the device that had to be judged without knowing its app (once), with the cause. |
| WARNING | A watched package runs under a system uid, so every process of that uid is taken as its own (once per package). |
| WARNING | A list shows that a watched package has a new uid or is no longer installed, and lines judged with its old uid since the last list are counted (an INFO when there are none). |
| WARNING | A watched package appeared under a uid whose lines were judged before it was known; the message gives the count. |
| INFO | After the first list that succeeded: a watched package that is not installed (once per package). |
| INFO | The device clock could not be read. |

## Check the summary

`stream.summary` is a `StreamSummary` with one `DeviceSummary` per device in
`summary.devices`, in the order given. `join()` returns the same. While the
stream runs the summary may be slightly old; once the readers ended it is
exact, except `delivered`, which still grows while your code takes the
entries that are left in the queue. Reading it never waits for a lock, so it
can be read from another thread or a signal handler.

| Field | Meaning |
| --- | --- |
| `serial` | The device. |
| `started_at`, `ended_at` | When the stream started, and when this device's reader ended (`None` while it runs). |
| `lines` | Lines read, including lines the condition removed (replayed lines and markers excluded). |
| `entries` | Entries that matched the condition and were passed on for delivery, without those before a start marker or after a flush marker. Entries that a kill, an early exit or a failing `on_entry` dropped are counted too. |
| `unparsed` | Lines that could not be parsed. |
| `truncated` | Lines cut short at the line length limit (64 KiB). |
| `gaps`, `lost` | Gaps reported, and the total of the known lost-line counts. |
| `reconnects` | Connections made after the first. |
| `unattributed` | With a condition on the app, lines whose app could not be determined, plus lines that may have been judged with an outdated package list (see [conditions.md](conditions.md#package)); 0 without one. |
| `flush` | How the flush ended (see above). |
| `error` | The error that ended this device, or `None`. |
| `delivered` | Entries handed to your code: yielded by the loop (or `items()`), or given to `on_entry`. |
| `end` | How this device ended, `None` while it runs: `stopped` (`stop()`, `stop(flush=...)`, or the end of the `with` block after the loop ended), `killed` (`kill()`, an early exit, a failing `on_entry` or Ctrl-C: queued entries were dropped), `failed` (this device's own error, in `error`), or `stopped_by_other_device` (another device failed, so the whole stream ended). |
| `waited` | Seconds this device's reader waited in all for room in the full queue (see [Back-pressure](#back-pressure-a-slow-consumer-makes-the-readers-wait)). |
| `isolated` | With a condition on the app, lines of isolated processes (app ids 90000 to 99999 of any user, such as a WebView renderer), including lines the condition removed; 0 without one. No package owns them, so a `Package` term never accepts them (see [conditions.md](conditions.md#package)); the count shows they were there. It does not affect `complete`. It counts the isolated lines of every app and user on the device, so it does not tell which app they belong to, and it leaves out lines before the start marker and after the flush marker. A line read again after a reconnect that logprobe could not recognise as read (see [Reconnect and resume](#reconnect-and-resume)) is counted again. On Android 8 and 9 a uid printed as a name is read with the device's start of isolated uids (99000); where the API level could not be read it is 9000 too low, but it stays in that range, so the count is right there too. A dump and a snapshot do not count them. |
| `list_waits`, `list_waited` | With a condition on the app, the network reads with a line that needed a newer package list, so that the reader stopped receiving from that device until the list came or the read gave up on it, and the seconds all those waits took (a float); 0 and 0.0 without one, and always written by `to_dict()` (also into a capture's summary). A read counts once, also when several of its parts waited (the blocking stream judges a read in chunks of 2,048 lines, the asyncio stream in parts of about 8 KiB; see [conditions.md](conditions.md#package)), and also when it gave up at once, with too little of its 2 seconds left for a list, or was cancelled during the wait; `list_waited` adds the time of every waiting part. The list at the start is not counted. They do not affect `complete`. |
| `reports_cut` | With `Crash(report=True)` or `Anr(report=True)`, the crash and ANR reports longer than 2,000 lines whose rest was not delivered (see [conditions.md](conditions.md#the-whole-report-reporttrue)), each counted once; 0 without it. Reports cut before the start marker or after the flush marker are not counted. It does not affect `complete`: the lines were read, and the condition left the rest out. |

`complete` is `True` when nothing is known to be missing, uncertain or failed:
no gaps, no unparsed, truncated or unattributed lines, a flush that is not
`timed_out`, `failed` or `cancelled`, and no error. `StreamSummary.complete` is
`True` when every device is complete.

`complete` describes what the stream read, not what your code received. After
`kill()`, an early exit from the `with` block, a failing `on_entry` or Ctrl-C
it can be `True` although queued entries were dropped. `delivered` and `end`
tell that part: `entries` counts what the stream passed on for delivery,
`delivered` what your code got. For example, a loop that breaks after two of
five matching lines leaves `entries=5`, `delivered=2`, `end="killed"` and
`complete=True`; the same loop with `stop()` instead, run to its end, leaves
`entries=5`, `delivered=5`, `end="stopped"`.

`summary.to_dict()` returns one dict per device (schema
`"logprobe.summary/1"`), ready to write as one JSON line each. New keys can
be added without a new schema version (see
[to_dict and to_json](entries.md#to_dict-and-to_json)), so readers should
ignore keys they do not know. Summaries that
carry an error compare equal only when they share the same error object;
compare `error.code`, `error.message` and `error.details` instead.

## Back-pressure: a slow consumer makes the readers wait

All devices of a stream share one queue. When it is full, the readers wait;
logprobe drops nothing. `buffer_lines` limits the queued entries, and
`buffer_bytes` limits the logcat output bytes they were read from. Those bytes
include lines the condition removed from the same read; a read from which
nothing is queued counts nothing. A gap, and the end of each device, count as
one more line and 256 more bytes. A batch of entries is let in whenever the
queue is below both limits, so the queue can go over a limit by less than one
batch (at most 2,048 entries, plus their gaps).
After a stop, the limits no longer apply.

The two limits bound the queue, not the memory the stream uses. Besides the
queued entries, it holds the read each reader is working on, each device's
history for the resume check (at most 20,000 lines and 2 MiB of logcat output,
counted as for `buffer_bytes`; see [Reconnect and resume](#reconnect-and-resume)). The entries your code took
and still keeps are on top of that, in your program's own memory.

While a reader waits, it does not read its connection, but the device keeps
logging. If the reader falls far behind, the device's logd may cut it off or
skip lines. When logd cuts it off, the stream reconnects and resumes as
described above, and reports what it can detect as a gap. Skipped lines are
detected, in part, only with `detect_skips` (below).

## Detect skipped lines with `detect_skips`

On API levels 25 and below and on 30, logd may skip lines of a reader that does
not keep up, without any notice, instead of cutting it off. Without
`detect_skips` the stream cannot tell. Pass `detect_skips=True` when you read
such a device and your consumer may fall behind. It is off by default because
it costs a reconnect whenever the queue stays full, and that reconnect can
itself lose lines (below).

```python
with device.stream(detect_skips=True) as stream:
    for item in stream.items():
        if isinstance(item, logprobe.Gap) and item.cause == "stalled":
            print("lines may be missing on", item.serial)
```

With `detect_skips=True`:

- The option uses the API level that `start()` reads from each device once,
  with or without it (`getprop ro.build.version.sdk`).
- On API levels 25 and below and on 30, the reader closes its connection itself
  once it has waited a whole second for room in the queue since it last read
  from the device. A WARNING says so. It then waits until the queue is at most
  half full (in lines and in bytes), and connects again as after any other
  disconnect. A gap with the cause `stalled` is reported when the replay check
  finds lines missing or cannot verify that the new connection continues the
  old one; lines lost in a log buffer from which nothing was read in the last
  second before the stall can go unreported. The wait counts as waiting for room, so it does not use up
  the budget of `stop(flush=...)`.
- Closing the connection can itself cost lines: unread lines that the log
  buffer on the device overwrites before the new connection replays them are
  lost. They are reported as a gap with the cause `stalled` where the gap check
  can tell; the losses listed as unreported under
  [Reconnect and resume](#reconnect-and-resume) stay unreported. In one test on
  an API 24 emulator, the test wrote about 1.5 times the capacity of the
  256 KiB main buffer while the consumer was paused, with the queue limited to
  100 lines; the stream lost lines this way with the option and none without
  it.
- Other API levels cut a slow reader off themselves, which the stream always
  detects, so the option is ignored for them. An INFO message says so.
- A device whose API level cannot be read (the command fails, prints no number
  or a number of more than four digits, or takes longer than 5 seconds) is
  treated as an older one, and a WARNING says so. An adb error while reading
  it fails `start()` as the other start steps do.
- logd's behaviour was measured on emulators at API levels 24, 26, 28 to 32
  and 36. Levels 25, 27, 33 to 35 and above 36 were not; 25 is treated as
  older, the others as newer.

Not detected, even with the option:

- Lines logd skipped before the reader had waited a whole second.
- Lines skipped while the reader never waits a whole second in all for room
  between two reads from the device (a slow consumer that still takes lines
  often enough).

With several devices, a device that closed its connection this way connects
again only once the queue is half empty. While the other devices keep it
fuller than that (they log more than a slow consumer takes), it stays
disconnected, and lines that its own log buffer on the device overwrites
meanwhile are lost. They are reported as a gap when it connects again where the
gap check can tell; the losses listed as unreported under
[Reconnect and resume](#reconnect-and-resume) stay unreported.

## Several devices in one stream

```python
with logprobe.stream(["emulator-5554", "emulator-5556"], level="E") as stream:
    for entry in stream:
        print(entry.serial, entry.tag, entry.message)
```

`start()` checks and connects all devices; if one fails, nothing is left open.
What happens when a device fails while the stream runs depends on
`on_device_error`:

- `"stop_all"` (the default): the failure ends the whole stream. The other
  devices are stopped, the entries already queued are delivered, and then the
  first error is raised. `error.details["serial"]` names the device. In the
  summary, that device has the error and `end="failed"`, and a device that was
  only stopped has `error=None` and `end="stopped_by_other_device"`.
- `"continue"`: only that device ends; the others go on. Its entries already
  queued are delivered, then `items()` yields a `DeviceFailed` record for it
  (plain iteration skips it, as it skips gaps), and a WARNING is logged:
  `emulator-5556 failed (device_lost: the log connection to emulator-5556
  ended); with on_device_error='continue' only this device ends`. Nothing is
  raised for it. Its summary has the error and `end="failed"`, so the stream's
  summary is not `complete`. Only when every device has failed is the first
  error raised at the end, as with `"stop_all"`. An `internal_error` (a fault in
  logprobe itself) still ends the whole stream and is raised, without a
  `DeviceFailed` record.

```python
with logprobe.stream(serials, on_device_error="continue") as stream:
    for item in stream.items():
        if isinstance(item, logprobe.DeviceFailed):
            print("lost", item.serial, item.error.code)
        elif isinstance(item, logprobe.LogEntry):
            print(item.serial, item.message)
```

With `"continue"`, a failure is easy to miss in a plain loop: look at the
summary's `error` and `end` of each device, or iterate with `items()`.
`DeviceFailed.to_dict()` gives `{"schema": "logprobe.device_failed/1",
"serial": ..., "detected_at": ..., "error": {"code": ..., "message": ...}}`.

## Use streams on asyncio

`logprobe.astream` and `Device.astream` take the same arguments as the blocking
functions, except `on_entry`, and return an `AsyncLogStream`. The entries,
gaps, summaries and errors are the same.

```python
import asyncio
import logprobe


async def main():
    device = await logprobe.Device.aopen()  # does not block the loop
    async with device.astream(tag="ActivityManager") as stream:
        async for entry in stream:
            print(entry.message)


asyncio.run(main())
```

The differences:

- The stream reads every device on a task of the running event loop. It starts
  no thread, process or executor, and it never starts the adb server. One
  stream lives on the loop that was running when it was started.
- `astream()` is not a coroutine, but a serial string becomes `Device(serial)`,
  which blocks and may start the adb server. Inside a running loop, create
  the devices with `await Device.aopen(...)` and pass them.
- `start()` and `join()` are coroutines. `stop()` and `kill()` are plain
  methods that never block.
- Leaving `async with` after the loop ran to its end waits for the readers.
  Leaving it any other way (break, exception,
  cancellation) kills the stream, also during a pending flush. After
  `stop(flush=...)`, keep iterating until the loop ends. When the body raised
  nothing, the block raises the stream's error, if there is one and the loop
  did not raise it already.
- `stop(flush=...)` takes effect at once on the loop's thread. From another
  thread it is handed to the loop. If the loop is closed it does nothing. Do not
  call it from a handler installed with `signal.signal`; a callback added with
  `loop.add_signal_handler` runs on the loop's thread and may call it.
- A cancelled `__anext__` (for example under `asyncio.timeout`) loses nothing.
  It ends that iteration, the stream keeps running, and you can start a new
  `async for`.
- Cancelling the task that awaits `start()` closes everything and ends the
  stream early. `CancelledError` goes on, and `join()` then returns the summary
  without an error.

## Errors that end a running stream

Iteration and `join()` raise the error that ended the stream, and so does the
end of the `with` block when the body ends normally, unless the loop already
raised it. The codes are described in [errors.md](errors.md):

| Code | When |
| --- | --- |
| `device_lost` | The device did not come back within the reconnect budget, or `reconnect=0` and the connection was lost or logcat ended; or [another device](#another-device-with-the-same-serial) has its serial. |
| `logcat_failed` | logcat failed before any standard output on the first connection, or kept failing or being cut off quickly (with `reconnect=0`, one failure is enough, but logd cut-offs end the stream only at the third quick one in a row). `details` has `stderr`. |
| `adb_server_unavailable`, `adb_error` | The last reconnect attempt failed that way, or (`adb_error`) the adb server broke the shell protocol. |
| `device_command_failed` | The start marker of `since="now"` did not come back within 10 seconds. |
| `internal_error` | A reader failed unexpectedly. |

Each has `serial` in `details`. The stream also logs warnings with the
standard `logging` module, through child loggers of the `logprobe` logger:
each reconnect (an `idle_timeout` reconnect is logged as INFO instead), and
lines that logcat wrote to its standard error (at most 10 lines a second, each
cut to 1,024 bytes).

## Use a stream in CI

A job that runs tests on a device and keeps the log as an artifact usually
needs four things.

**When the device goes away.** A device or adb server that went away usually
ends the stream with `device_lost` or `adb_server_unavailable`, and sometimes
with `adb_error`, which also covers a server that broke the protocol and a
device without `shell_v2`. Before and during the start, `Device()`,
`stream()` and `start()` can raise `device_not_found`, `device_offline` or
`device_unauthorized`. `logcat_failed` and `device_command_failed` point at
the device's log itself rather than at the connection. To tell the cases
apart, use the code together with `details` (see [errors.md](errors.md)).

**How long a failure takes.** The default `reconnect=60.0` lets a device that
went away come back for up to about a minute before the stream fails. In CI,
where a lost device rarely comes back, a few seconds (or `0`) makes the job
fail sooner.

**Pass or fail.** Look at the summary after the stream ended:

- an error was raised, or a device's `error` is not `None`: the capture
  failed;
- `complete` is `False`: lines may be missing, unparsed or uncertain;
- `delivered` is lower than `entries`: your code did not get every matching
  entry (`end` is then usually `killed`, but a kill can also come when
  nothing was left to deliver);
- `waited` is large: the consumer was slow, and an older logd may have
  skipped lines (see `detect_skips`).

**Keep what was read.** `export_logs` writes its file only when its input
ends, so collect the entries yourself and write them in a `finally` block,
together with the summary. When the tests raise, wait for the flush with
`join()` before the exception leaves the `with` block: an exception leaving
the block cancels a flush that is still running. If the capture failed too,
print its error and raise the tests' exception, so the job shows both.

```python
import json
import os
import sys

import logprobe

entries: list[logprobe.LogEntry] = []
stream = logprobe.stream([device], since="now", reconnect=5, on_entry=entries.append)
try:
    with stream:
        try:
            run_the_tests()  # your own test run
        except Exception:
            stream.stop(flush=5)  # take what the device logged until now
            try:
                stream.join()
            except logprobe.LogprobeError as error:
                print(f"the log capture failed too: {error!r}", file=sys.stderr)
            raise
        stream.stop(flush=5)  # the end of the with block waits for it
finally:
    os.makedirs("artifacts", exist_ok=True)
    logprobe.export_logs(entries, "artifacts/logcat.jsonl")
    with open("artifacts/summary.jsonl", "w", encoding="utf-8") as file:
        for record in stream.summary.to_dict():
            file.write(json.dumps(record) + "\n")
```

## Limits

- On asyncio, when the replay of a reconnect arrives in the last quarter
  second before its check would end (after about 0.75 seconds without data)
  and the event loop runs late at that moment, the stream can report a
  `ring_rotated` gap that did not happen and deliver the replayed lines a
  second time. `idle_timeout` makes reconnects more frequent, and so this
  more likely.
- `end` tells what the reader of a device saw when it finished. When a
  `stop()` or `kill()` and the failure of another device come at nearly the
  same time, it can name either one.
- When the start cannot start a reader thread or task (for example, when the
  process is out of threads), `end` can name the wrong device as `failed`.
- While the stream runs, a summary taken just as a wait for room ends can
  count that wait twice or leave it out, so `waited` can go down slightly
  between two copies. Once the readers ended it is exact.
- When the task running an `async with` block is cancelled while the block
  is leaving, a reader that never ran may keep `ended_at` and `end` at
  `None`.
- While a stream takes a package list at the start or for a read, it does not
  read that device. An older logd may skip lines then, and `detect_skips` does
  not see it.
- The threading rules of the blocking stream are verified on CPython with the
  global interpreter lock. On the free-threaded build the tests run too, but a
  failure there does not stop a change; see [compatibility.md](compatibility.md#python-and-operating-systems).
