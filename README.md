# logprobe

[![ci](https://github.com/NekoBend/logprobe/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/NekoBend/logprobe/actions/workflows/ci.yml) [![license](https://img.shields.io/badge/license-MIT-blue)](LICENSE) [![python](https://img.shields.io/badge/python-3.12%2B-blue)](#requirements)

Read Android logcat from Python: a snapshot, the live log, or a saved file.

The warnings, errors and fatal entries among the last 1,000 log records:

```python
import logprobe

for entry in logprobe.Device().dump(tail=1000, level="W"):
    print(entry.logged_at, entry.level, entry.tag, entry.message)
```

- **Light:** one small dependency; the import took about 45 ms.
- **Fast:** a blocking stream read about 250,000 waiting lines a second from a
  fake adb server.
- **Easy:** you get Python objects, blocking or on asyncio.

Both numbers are from [benchmarks](bench/BASELINE.md) on one PC, late in 2026.

**Status: alpha.** The API may change without notice until a stable release.

## Installation

logprobe is not on PyPI. Install the latest release from GitHub (git is needed):

```sh
pip install "git+https://github.com/NekoBend/logprobe@v0.1.0a3"
```

Without `@v0.1.0a3` you get the newest state instead. In a uv project, write
`uv add` instead of `pip install`.

Do you use [uiprobe](https://github.com/NekoBend/uiprobe) too? Not every version
fits beside logprobe: see
[Beside uiprobe](docs/compatibility.md#beside-uiprobe-in-one-environment).

## What it can do

| You want to | Use | More |
| --- | --- | --- |
| read what the log holds now | `Device.dump()` | [streams.md](docs/streams.md#take-a-snapshot-with-dump-and-adump) |
| get the entries and a read error in one result | `Device.snapshot()` | [streams.md](docs/streams.md#get-the-outcome-instead-of-an-exception-snapshot-and-asnapshot) |
| follow the live log of one or more devices | `logprobe.stream()` | [streams.md](docs/streams.md) |
| do both on asyncio | `Device.aopen()`, `adump()`, `astream()` | [streams.md](docs/streams.md#use-streams-on-asyncio) |
| follow one app, with its crash and ANR reports (those logprobe recognizes) | `App("com.example.app")` | [conditions.md](docs/conditions.md#app) |
| filter by level, tag, message, pid, crash, ... | `(Level >= "W") & Tag("MyTag")` | [conditions.md](docs/conditions.md) |
| read a saved logcat file or text | `read_file()`, `parse_lines()` | [entries.md](docs/entries.md#reading-logcat-text) |
| filter entries you have already read | `select()` | [conditions.md](docs/conditions.md#filtering-entries-already-read-select) |
| write JSON Lines, JSON, CSV or text | `export_logs()` | [entries.md](docs/entries.md#export_logs) |
| record a run that may be interrupted | `CaptureWriter`, `read_capture()`, `CaptureReader` | [capture.md](docs/capture.md) |

## Examples

Follow the live log of the device with this serial. The first fatal entry asks
the stream to stop; lines it has read already still arrive:

```python
import logprobe

with logprobe.stream(["emulator-5554"], since="now") as live:
    for entry in live:
        print(entry.tag, entry.message)
        if entry.level == "F":
            live.stop()
print(live.summary.complete)
```

The lines of one app, and the crash and ANR reports about it that logprobe
recognizes ([what it finds](docs/conditions.md#app)):

```python
import logprobe
from logprobe import App

entries = logprobe.Device().dump(App("com.example.app"))
```

Follow one tag on asyncio:

```python
import asyncio
import logprobe


async def main() -> None:
    device = await logprobe.Device.aopen()
    async with device.astream(tag="ActivityManager") as live:
        async for entry in live:
            print(entry.logged_at, entry.message)


asyncio.run(main())
```

The errors and fatal entries of a file saved with `adb logcat -v threadtime`, as JSON Lines:

```python
from logprobe import Level, export_logs, read_file

errors = filter(Level >= "E", read_file("logcat.txt"))
count = export_logs(errors, "errors.jsonl")
```

## Good to know

- **A stream can miss lines.** It reconnects by itself and reports a
  [`Gap`](docs/streams.md#gaps-where-lines-may-be-missing-or-repeated) where it
  can tell. Some losses cannot be detected.
- **`summary.complete`** means that the stream noticed nothing missing, uncertain
  or failed. It does not prove that nothing was lost, or that your code got every
  entry ([what it covers](docs/streams.md#check-the-summary)).
- **`Package(...)` alone can miss crashes and ANRs**, because other processes log
  them. `App(...)` adds the reports it recognizes
  ([its limits](docs/conditions.md#app)).
- **logprobe may run `adb start-server`** when no server answers at the default
  address. `start_server=False` prevents it
  ([the conditions](docs/connecting.md#starting-the-adb-server)).
- **An export writes its file only when its input has ended.** To save a live
  stream as it runs, use a [capture](docs/capture.md).
- **A `LogprobeError` has a fixed `code`** to test for. Time limits have rules of
  their own ([errors](docs/errors.md)).
- **Some failures are not raised but returned:** the `error` of a snapshot, the
  exit status of `shell()`, the `flush` state in a stream's summary.
- **Physical devices are untested.** The tests use a fake adb server and
  recordings from emulators ([versions and known gaps](docs/compatibility.md)).

## Requirements

- Python 3.12 or later. Tested on Linux and Windows, not on macOS.
- To read a device: an adb server, and a device with the adb feature `shell_v2`.
  Android 7.0, the oldest version tested, has it.
- To read log files: nothing more.

## Documentation

| Page | About |
| --- | --- |
| [connecting.md](docs/connecting.md) | the adb server, choosing a device, shell commands |
| [streams.md](docs/streams.md) | snapshots, live streams, reconnects, gaps, summaries |
| [conditions.md](docs/conditions.md) | every condition and its rules |
| [entries.md](docs/entries.md) | `LogEntry`, file formats, timestamps, exports |
| [capture.md](docs/capture.md) | the capture format |
| [errors.md](docs/errors.md) | `LogprobeError` and its codes |
| [compatibility.md](docs/compatibility.md) | tested systems, known gaps, uiprobe |
| [CHANGELOG.md](CHANGELOG.md) | what changed in each release |

## Questions and contributions

- Bugs and questions: [GitHub issues](https://github.com/NekoBend/logprobe/issues)
- Security problems: privately, see [SECURITY.md](SECURITY.md)
- Pull requests are not accepted while logprobe is in alpha.

## Development

With [uv](https://docs.astral.sh/uv/), from the repository root. No device is
needed: the tests use a fake adb server. They run in four processes;
`uv run pytest -n 0` uses one.

```sh
uv sync
uv run pytest
uv run ruff check .
uv run ruff format --check .
uv run ty check
```

Benchmarks: [bench/README.md](bench/README.md).

## License

MIT. See [LICENSE](LICENSE).
