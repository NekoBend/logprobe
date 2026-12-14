# Device recordings

These files are recordings from Android emulators, all `google_apis` images
on x86_64. API 24 (Android 7.0) and API 36 hold the full set of recordings
(`C02` to `C13`, `R1` to `R6`). API 26, 28 to 35 and 37 (Android 8.0, 9 to
15 and 17) hold one recording each, `C14_version_formats.json`: `logcat -d
-t 40` in each `-v` format, `logcat -t N` for N = 1, 2 and 4 after three
messages of three lines each, `logcat -g`, the package lists, and a selection
of one `logcat -d -b all` dump taken after the clock app had an ANR, a native
crash and a Java crash (built like `C13`; the notes in each file give the
selection rules and the facts the kept line counts). Each file holds the
commands that were run (`argv`; most on the device, a few on the emulator
host), the output they produced (`stdout`, `stderr`), and the facts derived
from that output.

The recorded data is kept verbatim. This includes the marker strings that
were written into the device log during recording, so that those lines could
be found again: the messages `lp-mark-...` and `lp-tags-...` (tag
`logprobe`); `lp-lw-...`, `lp-burst-...`, `lp-st-...` and `lp-ch-...`
(written through `logwrapper`, so with the tags `echo` and `sh`); the
messages `recN line1` to `recN line3` (tag `lpTail`, in `C14`); and the
class name `com.example.logprobe.NoSuchFragment` in the commands of the crash
recording.
Do not rename them; they are part of what the device printed.

The tests use the files as ground truth for the real logcat output formats.
`tests/device_facts.py` loads them (one directory per API level,
`<KEY>_<slug>.json`, looked up by the key before the first underscore;
`ALL_LEVELS` lists the directories and `levels_with` the levels that hold a
recording), `tests/test_parser_recordings.py` checks that the parsers read
the recorded lines of every level as the facts say, and
`tests/test_version_recordings.py` checks `C14`.
