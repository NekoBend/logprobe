"""Live log streams: one reader thread per device, one shared output queue.

``stream`` builds a `LogStream` for one or more devices. Starting it opens one
``logcat`` connection per device and starts one reader thread per connection
(``logprobe-reader-<serial>``). A reader decodes the shell protocol, turns the
bytes into entries with a `Feeder` and puts the chunks into the `Outbox` that
all readers share. When a connection ends, the reader decides from ``_resume``
(pure code) whether to stop or to connect again and resume, and what to do about
markers and a flush from ``_marks`` (pure code as well); it only measures
times, waits in slices of ``TICK`` and does the I/O. The consumer is either the
caller (iterating the stream) or one extra thread (``logprobe-consumer``) that
calls ``on_entry`` for every entry. A reader runs the one-shot commands it
needs (the flush marker, a package list for a read) itself, one at a time;
while one runs, that device's logcat is not read. The one exception is the
package list taken every 30 seconds with a condition on the app: it runs on a
short-lived helper thread (``logprobe-list-<serial>``) that exists only while
that list runs, and the reader goes on reading. There are no other threads.

Threads and shared state
------------------------

- The only lock is the `Outbox`'s. It guards the queue, the order in which
  waiting readers are let in, the time each reader spent waiting for room, the
  first error and the flush request. Two conditions share it: producers wait
  on one and consumers on the other.
- The stop flag and the kill flag are the `Outbox`'s own plain attributes,
  set by ``stop()`` and ``kill()`` without any lock (so both are safe to call
  from a signal handler or a finalizer) and read by their owner at least every
  ``TICK`` (0.25) seconds: a reader between two receives, a consumer between
  two takes, a waiting producer between two waits. After setting one, ``stop()``
  and ``kill()`` shut the connections down, which ends a receive that waits. Only
  the reader asks for its socket to be closed; when a shutdown is under way just
  then, the thread that does it closes the socket right after. ``stop(flush=)``
  takes the lock briefly, so it is not for signal handlers.
- Each reader adds its device to ``readers_done`` after its last ``put``. Appending
  to a list needs no lock, and the reader that completes the list wakes the
  consumers.
- A reader alone writes the counters of its device (they live in its
  `Feeder`), its summary fields and its flush state; ``summary`` copies them
  without a lock, so a summary read while the stream runs may be slightly old,
  and is exact once the readers ended.
- Four values are written by more than one thread: the stop flag, the kill
  flag, the flush request and the first error. The flush request is set once,
  under the lock, by the first ``stop(flush=)`` that finds neither a stop nor
  an earlier request, and the readers read it without the lock. The first
  error is set under the lock, and the first one wins. Three more writes are
  harmless exceptions:

  - the iteration slot, which the garbage collector may give back from
    another thread when an iterator ends up in a reference cycle;
  - when ``start()`` fails after some readers are already running, ``start()``
    and those readers both close the same connections and stamp the end time;
    closing is idempotent and the time is just overwritten;
  - the ``error`` field of a device, which its reader and a failed ``start()``
    both write, but never at the same time (``start()`` writes it only for a
    failure before any reader started).

- A helper thread of the package list only runs the list's commands and
  fills in its `ListJob`. The reader alone hands the job to the device's
  attributor, after the thread ended, so the attributor has one writer. When
  the reader ends it tells the thread to give up and does not wait for it, so
  the end of the device is queued at once; the thread gives up at its next
  check, within ``TICK`` seconds (the slice of its command's waits) unless
  it is parsing output, and ``join`` waits for it after
  the readers, so no thread of the stream is left once ``join`` returned
  (except, after ``kill(wait_callback=False)``, the consumer thread, which may
  still be in an ``on_entry`` call or about to end).
- This is verified on CPython with the global interpreter lock. The
  free-threaded build is not verified. The guarantee of ``kill()`` allows for
  one entry in flight, so it does not rely on a thread switch never happening
  between reading a flag and handing over an entry.

A reader references only the shared internal state (`_Core` and `_Unit`), never
the public `LogStream`, so an abandoned stream is finalized and its readers
stop.

The asyncio stream (``_astream``) reads with tasks instead of threads and uses
the functions of this module that do no I/O: the decisions between two reads
and two commands (what the markers ask for, what the end of a connection
leads to, how to plan and judge a reconnect, how a reader ends), the argument
checks and the start's error handling. The functions that wait or do I/O stay
here for the threads and in ``_astream`` for the tasks.
"""

from __future__ import annotations

from .api import _check_arguments as _check_arguments
from .api import _check_on_device_error as _check_on_device_error
from .api import _devices as _devices
from .api import stream
from .attempts import _Attempt as _Attempt
from .attempts import _attempt_cancelled as _attempt_cancelled
from .attempts import _attempt_failed as _attempt_failed
from .attempts import _attempt_limit as _attempt_limit
from .attempts import _begin_connection as _begin_connection
from .attempts import _connection_ended as _connection_ended
from .attempts import _next_attempt as _next_attempt
from .attempts import _pause_step as _pause_step
from .attempts import _Retry as _Retry
from .commands import _arm_start_marker as _arm_start_marker
from .commands import _begin_start_marker as _begin_start_marker
from .commands import _command_timed_out as _command_timed_out
from .commands import _device_clock as _device_clock
from .commands import _first_argv as _first_argv
from .commands import _judge_logd as _judge_logd
from .commands import _marker_command as _marker_command
from .commands import _marking_step as _marking_step
from .commands import _read_limit as _read_limit
from .commands import _succeeded as _succeeded
from .commands import _use_sdk as _use_sdk
from .commands import _write_marker as _write_marker
from .list_rules import _LIST_CUT as _LIST_CUT
from .list_rules import _STOPPED_LISTING as _STOPPED_LISTING
from .list_rules import _end_list as _end_list
from .list_rules import _flush_overran as _flush_overran
from .list_rules import _judge_read as _judge_read
from .list_rules import _list_cancelled as _list_cancelled
from .list_rules import _list_is_due as _list_is_due
from .list_rules import _list_limit_of as _list_limit_of
from .list_rules import _list_too_late as _list_too_late
from .list_rules import _list_wait_step as _list_wait_step
from .list_rules import _listing_wait_step as _listing_wait_step
from .list_rules import _report_read as _report_read
from .list_rules import _sample_clock as _sample_clock
from .list_rules import _scheduled_late as _scheduled_late
from .list_rules import _set_boundary as _set_boundary
from .list_rules import _start_list_late as _start_list_late
from .list_rules import _take_listing as _take_listing
from .listing import _run_list_commands as _run_list_commands
from .listing import _settle_failed as _settle_failed
from .listing import _tend_listing as _tend_listing
from .logstream import LogStream
from .reader import _RECORDS as _RECORDS
from .reader import _count_handed as _count_handed
from .reader import _end_early_all as _end_early_all
from .reader import _ending as _ending
from .reader import _finish as _finish
from .reader import _reader as _reader
from .reader import _start_failure as _start_failure
from .reader import _unpack as _unpack
from .reading import _accept as _accept
from .reading import _decode as _decode
from .reading import _enqueue as _enqueue
from .reading import _feed_output as _feed_output
from .reading import _idle_ended as _idle_ended
from .reading import _queue_read as _queue_read
from .reading import _read as _read
from .reading import _receive_limit as _receive_limit
from .reading import _routed as _routed
from .reading import _went_idle as _went_idle
from .state import _BOUNDARY_COMMAND as _BOUNDARY_COMMAND
from .state import _SDK_COMMAND as _SDK_COMMAND
from .state import _Core as _Core
from .state import _CoreBase as _CoreBase
from .state import _DeviceEnded as _DeviceEnded
from .state import _failure_of as _failure_of
from .state import _Phase as _Phase
from .state import _receive as _receive
from .state import _Run as _Run
from .state import _RunBase as _RunBase
from .state import _StderrTail as _StderrTail
from .state import _Unit as _Unit

__all__ = ["LogStream", "stream"]
