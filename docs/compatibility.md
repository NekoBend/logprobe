# Compatibility and known gaps

What logprobe is tested with, what it is not, and what it cannot do yet.

## Python and operating systems

| | State |
| --- | --- |
| Python 3.12, 3.13, 3.14 on Linux and Windows | tested in CI |
| macOS | untested |
| Free-threaded Python (3.14t) | not in CI; checked once |

The one-off check of the free-threaded build was made in November 2026 (commit
7f41576): 155 test cases, chosen for thread and timing races, passed in each of
50 runs on CPython 3.14.10 with the GIL disabled, on Linux and on Windows.

## Devices

A device must support adb's shell protocol v2 (the `shell_v2` feature), because
logprobe runs every device command with it. Android 7.0, the oldest version
tested, has it. Dumps and streams check for it first and raise `LogprobeError`
with code `adb_error` when it is missing (see
[Device features](connecting.md#device-features)).

The tests use a fake adb server and logcat output recorded on emulators:

| Android | Recorded |
| --- | --- |
| 7.0 (API 24) and 16 (API 36) | the full set of recordings |
| 8.0 (API 26), 9 to 15 (API 28 to 35), 17 (API 37) | the log formats, `tail`, the package list, an app's crash and ANR reports |
| other versions | untested |
| physical devices | untested |

## Known gaps

- **Isolated processes.** logprobe finds the app of a line by its uid, and that
  does not work for the app's isolated processes, such as a WebView renderer. A stream that filters by app
  counts such lines, of every app and user, in `isolated` of its summary (not
  those before its start marker or after its flush marker). It cannot tell whose
  they are. A dump does not count them.
- **Lines whose app is uncertain.** A stream that filters by app counts them in
  `unattributed`. [Package](conditions.md#package) says which lines count.
- **Apps of another user.** How the device lists an app that is installed only
  for another user is not verified.
- **Files from Android 8 and 9.** The uid of an isolated process printed as a
  name (`u0_i0` to `u9_i9`) is read 9000 too low from a file or text, because a
  line does not say which Android release printed it. Dumps and streams get it
  right when they can read the device's API level. `LogEntry.uid_raw` keeps the
  printed name. See [uid and uid_raw](entries.md#uid-and-uid_raw).
- **Losses that cannot be detected.** See
  [Gaps](streams.md#gaps-where-lines-may-be-missing-or-repeated) and
  [Detect skipped lines](streams.md#detect-skipped-lines-with-detect_skips).

## What gets installed

- logprobe has one dependency, [adbwire](https://github.com/NekoBend/adbwire), a
  small adb client that needs only the standard library. pip and uv install it
  from GitHub, at the commit that logprobe names.
- `import logprobe` does not import asyncio; the asyncio functions do that when
  you use them.
- `logprobe.__version__` gives the installed version, or `0+unknown` when there
  is no installed package metadata, as in a source tree that is not installed.

## Beside uiprobe in one environment

[uiprobe](https://github.com/NekoBend/uiprobe) uses adbwire too. Compare the line
that names adbwire in the `pyproject.toml` of both: the address and the commit
must be the same. This version of logprobe has:

```
adbwire @ git+https://github.com/NekoBend/adbwire.git@b29265aca871b58a40096a20645eb40c4e8bb90f
```

| uiprobe has | Beside logprobe |
| --- | --- |
| the same address and commit | both share this adbwire |
| another commit or address | pip and uv refuse to install both at once |
| no such line, but its own copy of the `adbwire` package (older versions) | do not install it: both claim the same files |

Nothing stops you in the last case. A sign of it is a `TypeError` about
`AdbClient` when logprobe has to start the adb server.
