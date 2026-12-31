# Benchmarks

Tooling for developers; it is not part of the installed package and uses only
the standard library. CI runs the benchmark's tests with small inputs; the full
benchmark is run by hand. Run everything from the repository root, inside
the project's environment (`uv run`, as below): `logprobe` is imported from
`src/`.

## Rows

    uv run python -m bench.stream_bench                 # every row
    uv run python -m bench.stream_bench transport feeder delivery memory
    uv run python -m bench.stream_bench burst --repeat 3 --json

| row | measures |
|---|---|
| `transport` | fake server (separate process) -> socket -> `ShellV2Decoder` |
| `feeder` | `Feeder.feed` over bytes in memory, no I/O |
| `delivery` | chunks of 500 entries through `Outbox` to a consumer thread |
| `memory` | memory per entry (tracemalloc) and resident memory of a full queue |
| `throughput` | `for entry in Device.stream()` over a 200,000-line backlog |
| `burst` | 10,000 and 50,000 lines at the default settings |
| `slow-burst` | the same with a consumer spending 20 us per entry |
| `async-throughput` | `async for` over `Device.astream()` with a 200,000-line backlog |
| `async-lag` | a task that wakes every millisecond records how late it ran during a 50,000-line burst of 60-byte lines (`--burst-lines`, the last value); the gate is a maximum of 10 ms and a p99 of 5 ms |
| `multi` | two fake devices in one `logprobe.stream`, the lines of each serial checked (correctness only, the rate is recorded, no speed gate) |
| `async-multi` | the same with `logprobe.astream` and `async for` (correctness only, the rate is recorded, no speed gate) |

In every row that runs a stream, each delivered line is compared with the line that
was sent, in order, as it arrives; the time of a run includes that. "100% delivery:
yes" says that the texts of the entries (`entry.raw`), up to the expected number and
for each serial in the rows with two devices, are the texts that were sent. So it
does not see:

- entries after the expected number (of all devices together): the run ends there;
- a loss, a repetition or an exchange that leaves the same texts in the same order:
  some recorded lines are equal, also neighbours;
- a wrong serial in the rows with one device, or two equal lines with each other's
  serial in the rows with two: both devices send the same lines. The tests of the
  library cover the serial.

Options: `--lines`, `--burst-lines`, `--slow-us`, `--repeat` (default 5; each
timed row prints the median and the range, the `memory` row measures once),
`--packing` (`line`, or `bytes:N`) and `--json` (one object per run).

## Import, connecting and source size

    uv run python -m bench.connect_bench                 # every row
    uv run python -m bench.connect_bench import size --json

| row | measures |
|---|---|
| `import` | `import logprobe` in a fresh interpreter per run (50 runs after 3 discarded): time inside the process, modules loaded by the import and, on Linux, the resident memory of the process before and after, estimated from `/proc/self/statm` |
| `devices` | `logprobe.devices(adb_server=...)` against the fake server listing 1 and 20 devices: us per call, 200 calls per run, 5 runs |
| `device` | `logprobe.Device(serial, adb_server=...)`, the same way |
| `aopen` | `await Device.aopen(...)`, the same way, inside one event loop |
| `size` | the source files (`*.py` and `py.typed`) of the imported `logprobe` package and of each of its installed dependencies: how many and their bytes. This is not the installed footprint. A dependency is a requirement without a marker, and its files are those its distribution lists. The total counts a file listed by two of them once, and says how many dependencies it leaves out because their files are not known |

Options: `--repeat` (runs per variant), `--calls` (calls per run) and `--json`.
Each timed row prints the median and the range. Only logprobe's public API is
used, so another source tree can be measured by putting its `src` directory in
`PYTHONPATH`; a tree without `Device.aopen` skips that row. Starting an adb
server is not measured: logprobe starts one only at the default address,
127.0.0.1:5037.

The processes of `import` get a byte code cache of their own
(`PYTHONPYCACHEPREFIX`, a temporary folder removed after the row, without
`PYTHONDONTWRITEBYTECODE`), so the discarded runs fill it and every timed run
uses it, for a read-only source tree too.

`devices`, `device` and `aopen` time warmed-up calls: each variant makes up to
10 untimed calls first (`devices` one more, to check the list). The start of
the server and, for `aopen`, of the variant's one event loop are outside the
timer.

Many runs in a row can stall. Each call of these three rows opens at least one
connection, so a full run with the defaults opens thousands. Where Linux tracks
connections (`nf_conntrack`), each stays in a table of limited size for about
two minutes, and new connections are dropped while the table is full: leave two
minutes after a few full runs.

## The fake adb server

`bench/fake_adb.py` is a small adb server that runs in its own process, so its
work does not share the interpreter lock of the client. It answers the requests
logprobe's client makes (`host:version`, `host:devices-l`, features,
`host:transport:`, `shell,v2,raw:`) and sends the lines of `bench/corpus.py` as
shell protocol v2 packets, then an exit packet (or, with `--hold`, nothing: the
connection stays open, as a live device's does; the stream rows use that). With
`--devices N` its device list holds N devices (the rows of
`bench.connect_bench` use that). Start it by hand with
`uv run python -m bench.fake_adb --kind live --lines 200000`; it prints its port as JSON.

`bench/corpus.py` builds the lines, deterministically: the live-format lines of the
recordings that it names (`live`; recordings added for the tests do not change
them), `dense` lines of 60 bytes, `multibyte` lines and short `broken` lines.

## Results

`bench/BASELINE.md` holds the recorded results.
