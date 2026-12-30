# logprobe

[![ci](https://github.com/NekoBend/logprobe/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/NekoBend/logprobe/actions/workflows/ci.yml) [![license](https://img.shields.io/badge/license-MIT-blue)](LICENSE) [![python](https://img.shields.io/badge/python-3.12%2B-blue)](#requirements)

Read Android logs from Python: a snapshot, the live log, or a saved file.

```python
import logprobe

for entry in logprobe.Device().dump(tail=1000, level="W"):
    print(entry.logged_at, entry.level, entry.tag, entry.message)
```

- **Light:** one small dependency, and imported in about 45 ms.
- **Fast:** a stream reads about 250,000 lines a second.
- **Easy:** you get Python objects, blocking or on asyncio.

Both numbers are from [the benchmarks](bench/BASELINE.md), on one PC with a fake
adb server.

**Status: alpha.** The API may still change.

## Installation

logprobe is not on PyPI. Install it from GitHub (git is needed):

```sh
pip install "git+https://github.com/NekoBend/logprobe@v0.1.0a2"  # the latest release
uv add "git+https://github.com/NekoBend/logprobe"                 # the newest state
```

Do you use [uiprobe](https://github.com/NekoBend/uiprobe) too? Not every version
fits beside logprobe: see
[Beside uiprobe](docs/compatibility.md#beside-uiprobe-in-one-environment).

## What it can do

| You want to | Use | More |
| --- | --- | --- |
| read what the log holds now | `Device.dump()`, `Device.snapshot()` | [streams.md](docs/streams.md#take-a-snapshot-with-dump-and-adump) |
| follow the live log of one or more devices | `logprobe.stream()` | [streams.md](docs/streams.md) |
| do both on asyncio | `Device.aopen()`, `adump()`, `astream()` | [streams.md](docs/streams.md#use-streams-on-asyncio) |
| see everything about one app | `App("com.example.app")` | [conditions.md](docs/conditions.md#app) |
| filter by level, tag, message, pid, crash, ... | `(Level >= "W") & Tag("MyTag")` | [conditions.md](docs/conditions.md) |
| read a saved logcat file or text | `read_file()`, `parse_lines()` | [entries.md](docs/entries.md#reading-logcat-text) |
| write JSON Lines, JSON, CSV or text | `export_logs()` | [entries.md](docs/entries.md#export_logs) |
| record a run that may be interrupted | `CaptureWriter`, `read_capture()` | [capture.md](docs/capture.md) |

## Examples

Follow the live log, and stop at the first fatal entry:

```python
import logprobe

with logprobe.stream(["emulator-5554"], since="now") as live:
    for entry in live:
        print(entry.tag, entry.message)
        if entry.level == "F":
            live.stop()
print(live.summary.complete)
```

Everything about one app, with its whole crash and ANR reports:

```python
import logprobe
from logprobe import App

entries = logprobe.Device().dump(App("com.example.app"))
```

On asyncio:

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

From a file saved with `adb logcat -v threadtime` to JSON Lines:

```python
from logprobe import Level, export_logs, read_file

errors = filter(Level >= "E", read_file("logcat.txt"))
count = export_logs(errors, "errors.jsonl")
```

## Good to know

- **A stream can miss lines.** It reconnects by itself and reports a `Gap` where
  it can tell. Some losses cannot be detected.
- **`summary.complete`** means that the stream noticed no loss. It does not prove
  that there was none ([what it covers](docs/streams.md#check-the-summary)).
- **`Package(...)` alone can miss crashes and ANRs**, because other processes log
  them. `App(...)` adds them.
- **logprobe may run `adb start-server`** when no server answers at the default
  address. `start_server=False` prevents it
  ([the conditions](docs/connecting.md#starting-the-adb-server)).
- **An export replaces its file only when the input has ended**, so not while a
  live stream runs. For that, use a capture.
- **Expected failures raise `LogprobeError`** with a fixed `code`, such as
  `device_not_found` ([all codes](docs/errors.md)).
- **Tested on emulators only:** Android 7.0, 8.0 and 9 to 17
  ([tested systems and known gaps](docs/compatibility.md)).

## Requirements

- Python 3.12 or later. Tested on Linux and Windows, not on macOS.
- To read a device: an adb server, and Android 7.0 or later.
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
needed: the tests use a fake adb server.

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
