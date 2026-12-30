# Captures: a save format that survives interruption

`export_logs` writes its file in one step when its input ends, so a stream
that is interrupted leaves nothing. A capture is written record by record:
every record reaches the operating system before `write()` returns, so a
crash or a kill of the process keeps everything written, except possibly a
torn last line. Gaps, device failures and the summary go in the same file,
and `read_capture` reads it all back.

```python
import logprobe

with (
    logprobe.CaptureWriter(
        "run.capture.jsonl", source="stream", serials=["emulator-5554"]
    ) as writer,
    logprobe.stream(["emulator-5554"], since="now") as stream,
):
    for item in stream.items():  # entries, gaps and device failures
        writer.write(item)
        if done():  # your own condition
            stream.stop()
    stream.join()
    writer.finish(stream.summary)

capture = logprobe.read_capture("run.capture.jsonl")
print(len(capture.entries), capture.end, capture.complete)
```

## CaptureWriter

```python
CaptureWriter(
    path, *, source="custom", serials=(), condition=None, options=None,
    describe=False, overwrite=False, fsync_every=None,
)
```

| Argument | Default | Meaning |
| --- | --- | --- |
| `path` | required | The file to create. The suggested extension is `.capture.jsonl`; the content is ordinary JSON Lines. A path that ends in a slash or in a part `.` or `..` names a directory and raises `IsADirectoryError`. |
| `source` | `"custom"` | What the records come from, for the header: such as `"stream"`, `"astream"`, `"dump"`, `"snapshot"`, `"file"`. |
| `serials` | `()` | The devices, for the header. |
| `condition`, `options` | `None` | The condition and other settings (a dict of JSON values). Written only with `describe`. |
| `describe` | `False` | Also write the condition, the options, and the messages and details of errors. Off by default, because they may hold app names, filter text or a device's own output, and capture files are easily shared. Without it every error is written as its code only, at any depth of a summary. Must be a bool. |
| `overwrite` | `False` | Replace a file that exists. Without it an existing file raises `FileExistsError` and is left untouched. Appending is not supported. Must be a bool. |
| `fsync_every` | `None` | Also sync the file to the disk (`os.fsync`) this many seconds after the last sync, when a record is written. Without it the file is synced once, when it is closed. |

- `write(item)` takes a `LogEntry` (written with its `raw` line), a `Gap` or
  a `DeviceFailed`, and raises `TypeError` for anything else.
- `finish(result)` writes the end line as `finished`, with `result` if
  given: a `StreamSummary`, the `DumpResult` of `Device.snapshot()`, or
  anything else with a `to_dict()`, written with every error reduced to its
  code unless `describe`; with `describe`, an error keeps what the
  result's `to_dict()` gives (a summary gives the code and the message, not
  the details). Nothing more can be written after it. For a dump,
  write each entry of the list it returns.
- Leaving the `with` block (or `close()`) ends a capture that has not
  ended: `finished` after a normal end, `error` (with the exception's code)
  when an exception leaves the block, `interrupted` after Ctrl-C. The file
  is kept in every case. When the end line cannot be written after a normal
  end, `close()` and the end of the block raise that failure; when an
  exception is already leaving the block, it is that exception you see.
- When a write fails (a full disk, say), it raises, and the writer takes
  nothing more. When it ends, it first cuts the file back to the last
  complete line, then adds the end line `error` with the failure's code, if
  the file can still be written; the records before stay readable.
- `count` is the number of records written.
- What `write()` sends to the operating system survives a crash or a kill
  of the process. Without `fsync_every`, a power loss can still lose what
  the operating system had not written to the disk yet. The final sync can
  fail too: `close()` (or the end of a `with` block that ended normally)
  then raises, and the end line may not be on the disk.
- The writes are short blocking file writes, also on asyncio; with
  `fsync_every` a sync blocks while the disk catches up.

## The file

JSON Lines, UTF-8, one LF after each line:

1. The header: `schema` (`"logprobe.capture/1"`), `created_at` (UTC),
   `logprobe` (the version), `source`, `serials`, `utc_offset` (the host's
   offset from UTC in seconds when the file was made: host metadata; it does
   not tell a device's own offset), and with `describe` `condition` and
   `options`.
2. One line per record, in the order written: an entry (`entry.to_dict()`
   plus `raw`), a gap (`gap.to_dict()`) or a device failure
   (`DeviceFailed.to_dict()`, its error as the code only unless `describe`).
3. The end line: `schema` (`"logprobe.capture_end/1"`), `end` (`finished`,
   `error` or `interrupted`), `count`, `ended_at`, and `summary` or `error`
   when there is one.

Text is written as `export_logs` writes it: characters such as the
bidirectional controls are escaped, and a lone surrogate is written as its
`\udcXX` escape, so every string reads back as it was. Exceptions: two lone
surrogates in a row that form a pair read back as the one character they
form, and a time's `fold` and a UTC offset below one second are not kept
(neither comes from a log line).

## read_capture

`read_capture(path)` returns a `Capture`:

| Field | Meaning |
| --- | --- |
| `header` | The header line as a dict. |
| `entries`, `gaps` | The entries and the gaps, each in the order written. Every `LogEntry` field reads back as it was: a naive time stays naive, an aware one keeps its offset. An entry line without `time_source` reads as `"device"`. |
| `failures` | The device failures, as their dicts. |
| `end` | `"finished"`, `"error"` or `"interrupted"`; `None` when the file has no end line (the process stopped before it could write one). |
| `written` | The number of records the end line says were written; `None` without an end line. |
| `summary`, `error` | What `finish()` wrote, and the error the writer ended with; `None` without them. A stream summary is a list of `DeviceSummary.to_dict()` records, with every key they have (such as `isolated`, `list_waits` and `list_waited`). |
| `torn` | `True` when the last line was cut off (also inside a character); it is left out. A complete last record without its line feed is kept. |
| `skipped` | Lines of a `logprobe.` kind this version does not know, left out. |
| `complete` | `end` is `"finished"`, `written` matches the records read, nothing torn and nothing skipped. It says nothing about what the source itself missed: look at `summary` for that. |

A first line that is not a valid `logprobe.capture/1` header, and any line
but the last that is not UTF-8, not JSON (`NaN` and the infinities
included), not a valid record (every field is checked, types too), not a
`logprobe.` record, or after the end line, raise `ValueError` with the line
number.

There is no size limit and no rotation, and a stream cannot write a capture
by itself (`stream(..., capture=path)`); write the records from
`items()`, from `on_entry`, or from a dump's result.
