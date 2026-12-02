"""Live log streams on asyncio: one reader task per device, one shared queue.

``astream`` builds an `AsyncLogStream` for one or more devices. It is the
counterpart of `logprobe.stream`: the same arguments, the same entries, `Gap`
records, counters, summaries and errors. Starting it opens one ``logcat``
connection per device (with the asyncio adb client of ``_aadb``) and starts one
reader task per connection (``logprobe-reader-<serial>``). A reader decodes the
shell protocol, turns the bytes into entries with a `Feeder` and puts the
chunks into the `AsyncOutbox` that all readers share; the consumer is the
caller, iterating the stream with ``async for``. A reader makes the same
decisions as a reader thread of the blocking stream: what to do when a
connection ends, and what the markers ask for, come from the same pure code
(``_resume``, ``_marks``) and from the same helper functions of ``_stream``.
The two readers differ only in how they wait and do I/O.

Nothing here starts a thread, an executor or a process, and nothing ever starts
an adb server. One stream lives on one event loop: the loop that was running
when `AsyncLogStream.start` was called.

Tasks and shared state
----------------------

- There is no lock. Everything runs on the loop's thread, one step at a time,
  and a step that does not ``await`` cannot be interrupted. So the counts, the
  order in which waiting readers are let in, the time each reader spent waiting
  for room, the first error and the flush request are plain attributes.
- Three values may be written from another thread: the stop flag and the kill
  flag, which are the queue's own plain attributes (``stop()`` and ``kill()``
  only set them, so they are safe to call from any thread, a signal handler or
  a finalizer; the finalizer of an abandoned stream sets the kill flag), and
  the flush request noted by ``stop(flush=)`` (below). Every wait is cut into
  slices of ``TICK`` (0.25) seconds and looks at the flags after each slice: a
  reader between two reads, a consumer between two takes, a waiting producer
  between two waits, a pause between two sleeps. ``stop(flush=)`` changes
  shared state, so from another thread it only notes the request (budget and
  moment, one plain attribute, so that it keeps its order with a ``stop()`` or
  ``kill()`` of the same thread) and hands it to the loop with
  ``call_soon_threadsafe``, which applies it there.
- Two more writes are harmless exceptions: the iteration slot, which the
  garbage collector may give back from another thread when an iterator ends up
  in a reference cycle, and a kill that arrives from another thread while the
  consumer is handing over an entry (that one is still delivered).
- A reader alone writes the counters of its device (they live in its
  `Feeder`), its summary fields and its flush state; ``summary`` copies them
  without any protection, so a summary read while the stream runs may be
  slightly old, and is exact once the readers ended.
- Reading is cut into slices of ``TICK``: a read runs under
  ``asyncio.timeout``, and a read that is cut loses nothing (the client keeps
  what it decoded). A reader stops taking output for one step once it holds
  about 8 KiB, and yields to the loop after every read; the iteration yields
  once per chunk it takes from the queue. The part of one packet that one
  network read brings (up to 64 KiB) is fed in one step, so a large packet can
  make a long step: devices send about one line per packet, and the step is
  then short. A fast device or a consumer that never waits therefore keeps the
  other tasks waiting for a few milliseconds at most.
- Only the reads of logcat output ask a cancel callback of the client
  (`AsyncShellStream.set_cancelled`); a one-shot command, the check of the
  device features and a connection handshake have none, so they run as a
  child task of the reader, which looks at its flags every ``TICK`` seconds
  and cancels the child when the stream stops or a deadline of the device
  passes.
- The package list taken every 30 seconds with a condition on the app runs
  as a task of its own (``logprobe-list-<serial>``) beside the reader, which
  goes on reading. The task only runs the list's commands and fills in its
  `ListJob`; the reader hands the job to the device's attributor once the
  task is done: by itself only before a new network read, never between the
  batches of one; but a batch that needs a list waits for the task and hands
  the job over as soon as it is done, so the batches of that network read
  before it were judged with the older list (each line judged with a list
  that the new one shows was outdated is still counted). The reader cancels
  the task when it ends: a reader that ends by itself also awaits it, and
  leaving ``async with`` through an exception or a cancellation cancels and
  waits for the list tasks with the readers, also one that a reader dropped and
  was still awaiting. A list task is cancelled once only: its cleanup awaits
  the command it runs. A list task that failed unexpectedly after its reader
  stopped looking at it is logged at ERROR level.

Cancellation. A reader that is cancelled at any ``await`` closes its connection
and lets ``CancelledError`` pass; since nobody would then take what it queued,
it also kills the stream. As after a kill, a protocol error it had decoded
already still ends the stream. Leaving ``async with`` through an exception or a
cancellation first aborts the transports of all open connections (no
``await``), then cancels the readers and waits for them for a short time; a
second cancellation in that wait cancels the readers again and waits for the
package list tasks to end before it goes on, so that no list is left running.

A reader references only the shared internal state (`_ACore` and `_AUnit`),
never the public `AsyncLogStream`, so an abandoned stream is finalized and its
readers stop within a tick.
"""

from __future__ import annotations

from .api import astream
from .attempts import _pause as _pause
from .attempts import _reader as _reader
from .attempts import _serve as _serve
from .commands import _write_marker as _write_marker
from .listing import _run_listing as _run_listing
from .listing import _tend_listing as _tend_listing
from .logstream import AsyncLogStream
from .reading import _enqueue as _enqueue
from .reading import _queue_read as _queue_read
from .reading import _read as _read
from .reading import gather as gather
from .state import _BATCH_BYTES as _BATCH_BYTES
from .state import _ACore as _ACore
from .state import _ARun as _ARun
from .state import _AUnit as _AUnit
from .state import _run_command as _run_command

__all__ = ["AsyncLogStream", "astream"]
