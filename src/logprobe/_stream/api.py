"""`stream()` and the checks of its arguments."""

from __future__ import annotations

import functools
import inspect
import math
import types
from collections.abc import Callable, Iterable
from datetime import datetime
from typing import Literal

from .. import _adb
from .._conditions import Condition, build_condition
from .._device import Device
from .._entry import LogEntry, LogLevel
from .._resume import since_time_arg
from .logstream import LogStream
from .state import _MIN_BUFFER_BYTES


def _check_limit(name: str, value: object, minimum: int) -> None:
    if not isinstance(value, int) or isinstance(value, bool):
        msg = f"{name} must be an int, not {type(value).__name__}"
        raise TypeError(msg)
    if value < minimum:
        msg = f"{name} must be at least {minimum}, got {value}"
        raise ValueError(msg)


def _check_reconnect(value: object) -> float:
    """``value`` as a budget in seconds (``math.inf`` allowed), or raise."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        msg = f"reconnect must be a number of seconds, not {type(value).__name__}"
        raise TypeError(msg)
    try:
        seconds = float(value)
    except OverflowError:  # an int beyond the range of a float
        seconds = math.inf if value > 0 else -math.inf
    if math.isnan(seconds) or seconds < 0:
        msg = f"reconnect must be 0 or more seconds, got {value}"
        raise ValueError(msg)
    return seconds


def _check_idle_timeout(value: object) -> float | None:
    """``value`` as seconds above 0, or None for no limit (``math.inf`` too)."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        msg = (
            f"idle_timeout must be a number of seconds or None, "
            f"not {type(value).__name__}"
        )
        raise TypeError(msg)
    try:
        seconds = float(value)
    except OverflowError:  # an int beyond the range of a float
        seconds = math.inf if value > 0 else -math.inf
    if math.isnan(seconds) or seconds <= 0:
        msg = f"idle_timeout must be above 0 seconds, got {value}"
        raise ValueError(msg)
    return None if seconds == math.inf else seconds


def _check_on_device_error(value: object) -> bool:
    """``value`` as "go on after a device failed" (True for ``"continue"``)."""
    if not isinstance(value, str):
        msg = (
            f"on_device_error must be 'stop_all' or 'continue', "
            f"not {type(value).__name__}"
        )
        raise TypeError(msg)
    if value not in {"stop_all", "continue"}:
        msg = f"on_device_error must be 'stop_all' or 'continue', got {value!r}"
        raise ValueError(msg)
    return value == "continue"


def _check_since(value: object) -> None:
    """Check ``since``: None, ``"now"`` or a timezone-aware datetime."""
    if value is None:
        return
    if isinstance(value, datetime):
        since_time_arg(value)  # raises for a naive one
        return
    if not isinstance(value, str):
        msg = (
            "since must be 'now', a timezone-aware datetime or None, "
            f"not {type(value).__name__}"
        )
        raise TypeError(msg)
    if value != "now":
        msg = f"since must be 'now', a timezone-aware datetime or None, got {value!r}"
        raise ValueError(msg)


def _devices(devices: Iterable[Device | str]) -> list[Device]:
    """The devices as a list of `Device`; strings become ``Device(serial)``."""
    if isinstance(devices, str | bytes):
        msg = "devices must be an iterable of Device objects or serial strings"
        raise TypeError(msg)
    try:
        given = list(devices)
    except TypeError:
        msg = f"devices must be an iterable, not {type(devices).__name__}"
        raise TypeError(msg) from None
    if not given:
        msg = "devices must not be empty"
        raise ValueError(msg)
    serials: list[str] = []
    for item in given:
        if isinstance(item, Device):
            serials.append(item.serial)
        elif isinstance(item, str):
            serials.append(item)
        else:
            msg = (
                "devices must hold Device objects or strings, "
                f"not {type(item).__name__}"
            )
            raise TypeError(msg)
    if len(set(serials)) != len(serials):
        msg = "devices must not repeat a serial"
        raise ValueError(msg)
    return [Device(item) if isinstance(item, str) else item for item in given]


def _is_async(function: object) -> bool:
    """True when calling ``function`` gives a coroutine or an async generator.

    A ``functools.partial`` (that keeps partial's own ``__call__``) and a bound
    method are unwrapped. Only real Python functions are inspected, by their
    actual type (``type()``, not ``isinstance``, which a mock with a ``spec``
    answers as the spec). Any other object counts by the ``__call__`` of its
    type, looked up without running descriptors; one that is not a plain
    function is taken as synchronous. So wrappers and mocks that return a
    coroutine (``AsyncMock``, for example) are not detected.
    """
    target = function
    while issubclass(type(target), functools.partial) and (
        inspect.getattr_static(type(target), "__call__") is functools.partial.__call__
    ):
        target = target.func
    if type(target) is types.MethodType:
        target = target.__func__
    if type(target) is not types.FunctionType:
        call = inspect.getattr_static(type(target), "__call__", None)
        if type(call) is staticmethod or type(call) is classmethod:
            call = call.__func__
        if type(call) is not types.FunctionType:
            return False
        target = call
    return inspect.iscoroutinefunction(target) or inspect.isasyncgenfunction(target)


def _check_arguments(
    where: Condition | None,
    *,
    level: LogLevel | None,
    tag: str | list[str] | tuple[str, ...] | None,
    message: str | None,
    package: str | list[str] | tuple[str, ...] | None,
    pid: int | list[int] | tuple[int, ...] | None,
    since: object,
    reconnect: object,
    buffer_lines: object,
    buffer_bytes: object,
    detect_skips: object = False,
    on_entry: object = None,
    idle_timeout: object = None,
    buffers: object = None,
) -> tuple[Condition | None, float, float | None, tuple[str, ...] | None]:
    """Check the arguments `stream` and `astream` have in common.

    Returns the condition (None when there is none), the reconnect budget in
    seconds, the idle limit in seconds (None for none) and the log buffers
    (None for the device's default ones).
    """
    _check_since(since)
    chosen = _adb.check_buffers(buffers)
    if since == "now" and _adb.without_main(chosen):
        msg = (
            "since='now' needs the main buffer, where logprobe writes its start "
            "marker; add 'main' to buffers"
        )
        raise ValueError(msg)
    budget = _check_reconnect(reconnect)
    idle = _check_idle_timeout(idle_timeout)
    if not isinstance(detect_skips, bool):
        msg = f"detect_skips must be a bool, not {type(detect_skips).__name__}"
        raise TypeError(msg)
    _check_limit("buffer_lines", buffer_lines, 1)
    _check_limit("buffer_bytes", buffer_bytes, _MIN_BUFFER_BYTES)
    if on_entry is not None and not callable(on_entry):
        msg = f"on_entry must be callable, not {type(on_entry).__name__}"
        raise TypeError(msg)
    if on_entry is not None and _is_async(on_entry):
        msg = (
            "on_entry must be a synchronous callable: the consumer thread calls "
            "it and ignores the result, so the coroutine of an async function "
            "would never be awaited and an async generator never iterated; use "
            "logprobe.astream and iterate it with async for instead"
        )
        raise TypeError(msg)
    condition = build_condition(
        where, level=level, tag=tag, message=message, package=package, pid=pid
    )
    return condition, budget, idle, chosen


def stream(
    devices: Iterable[Device | str],
    where: Condition | None = None,
    *,
    level: LogLevel | None = None,
    tag: str | list[str] | tuple[str, ...] | None = None,
    message: str | None = None,
    package: str | list[str] | tuple[str, ...] | None = None,
    pid: int | list[int] | tuple[int, ...] | None = None,
    since: Literal["now"] | datetime | None = None,
    on_entry: Callable[[LogEntry], object] | None = None,
    reconnect: float = 60.0,
    idle_timeout: float | None = None,
    detect_skips: bool = False,
    on_device_error: Literal["stop_all", "continue"] = "stop_all",
    buffers: list[str] | tuple[str, ...] | None = None,
    buffer_lines: int = 10_000,
    buffer_bytes: int = 4 * 1024 * 1024,
) -> LogStream:
    """Read the log of one or more devices live.

    The stream is returned without being started. Entries of one device come
    in the order the device logged them; entries of different devices are not
    reordered. When a device fails while the stream runs, by default the whole
    stream ends: the other devices are stopped (a device that was only stopped
    ends without an error), the entries already queued are delivered, and then
    the first error is raised (``details["serial"]`` names its device); with
    ``on_device_error="continue"`` only that device ends (see below). A failing
    ``start()`` raises at once and leaves nothing open. Every entry has the
    ``serial`` of its device.

    When the connection to a device ends (the adb server restarted, the cable
    was pulled, logd cut the reader off, or logcat exited) the stream connects
    again and resumes from just before the newest line it had read, dropping the
    lines it already delivered, so that usually nothing is missing or repeated. It
    reports what it cannot tell as `Gap` records, which `LogStream.items`
    yields at the place where the stream noticed them (iterating the stream
    skips them; the counts in `LogStream.summary` include them). A gap has a
    ``reason``:

    - ``ring_rotated``: lines read before the disconnect did not come back
      when the resume check ended, so the device probably no longer has them;
      lines after them may be missing too. The number is not known (it can be
      0). If they come back later, they are delivered a second time.
    - ``continuity_unknown``: it could not be verified that the new connection
      continues the old one (less history than the overlap needed, a line older
      than the resume point that had not been read, a device clock that
      stepped back, or a stream that ended before this was settled); lines may
      be missing or repeated.
    - ``device_reported``: an Android 7 device wrote a ``chatty`` notice that
      it dropped lines (``lost`` holds the count). The notice line is delivered
      as an entry as well, and the gap comes right before it.

    and a ``cause``: ``released`` (logd cut the reader off), ``disconnected``
    (the connection was lost or logcat ended), ``stalled`` (with
    ``detect_skips``, on an older logd: the reader closed the connection itself
    because it waited a second for room in the queue), ``idle`` (with
    ``idle_timeout``: the reader closed a connection that brought no data) or
    ``notice`` (for ``device_reported``). At most one gap is reported for one
    disconnect. A gap is reported only when the check can tell, so some losses
    go unreported:

    - Lines that reached logd more than one second after their time stamp (or
      after the device clock stepped back), when logd leaves them out of the
      replay.
    - Lines lost from a buffer in which no line was read during the last second
      before the disconnect, and deletions in the middle of a ring that remove
      only unread lines (logd pruning a chatty source, another tool running
      ``logcat -c``).
    - Lines an older logd skipped without a notice while the reader was slow:
      all of them without ``detect_skips``; with it, those skipped before the
      reader had waited a whole second for room.
    - Lines that do not parse: a replayed one is delivered twice without a gap.

    It may also report too much: ``ring_rotated`` when the ring dropped only
    lines that had been read or when the replay came more than one second
    late, and ``continuity_unknown`` together with repeated lines when logd
    replays from before the resume point and the history no longer holds those
    lines.

    With a condition on the app (``Package`` or ``package``), the app of a line
    is found from its uid. ``start()`` reads each device's list of every
    installed package with its uid (``pm list packages -U``, or ``dumpsys
    package packages`` on devices that do not know ``-U``; 5 seconds at
    most), and with ``since`` None or a time the device clock just before it
    (``date +%s``). A line whose app the list does not name and that was logged after
    that clock (an app installed while reading) makes the reader take the
    list again before it delivers that read, at most once in 0.5 seconds.
    Only then does the reader pause reading the device: normally 0.03-0.14
    seconds, at most 2 seconds counted from when the read's bytes arrived
    (time spent waiting for room in the queue counts), and the read starts a
    list only when at least 1 second of that is left. The list is also taken
    again every 30 seconds, to notice a reinstall. That list runs in the
    background (on a short-lived helper thread ``logprobe-list-<serial>``,
    or as a task on the asyncio stream) for at most 5 seconds, and the
    reader goes on reading: the lines read meanwhile are judged with the
    previous list, and the new list applies from the next network read on
    (when the reader ends first, other than by a kill, it still takes a list
    that ended by then, and counts what it shows).
    A read that needs a list while it runs waits for it, within its own 2
    seconds, rather than starting another (and takes its own afterwards when
    that list does not name its app); the new list then applies from that
    read on. The asyncio stream judges a network read in batches of about 8
    KiB, so the batches of one network read before such a read are judged
    with the previous list, where the blocking stream judges the whole
    network read with the new one (it too judges a network read of more than
    2048 lines in parts). The two may then deliver different lines and count
    different lines as unattributed, but each counts every line it judged
    with a list that the new one shows was outdated. Stopping or killing the
    stream does not wait for it, nor does a request for a flush, the start
    marker or a reader that ends; but a line before the flush marker that
    needs a list makes the reader wait for it within the flush budget, and the
    flush ends ``timed_out`` when the budget runs out first. ``join`` of the
    blocking stream waits for the helper thread to leave: it checks every 0.25
    seconds of blocking I/O whether the reader ended, and may take longer
    while it parses the output (``join(timeout=...)`` stops waiting sooner). A
    read whose list did not come in time (an answer that is ready only after
    the read's time, the flush budget or the start marker's time counts as not in
    time), or failed, is delivered as if no package owned its undecided lines,
    and those lines are counted in the device's ``unattributed`` (the summary
    is then incomplete). A list that fails, or is cut by a time limit, leaves
    the device without a new list for 30 seconds (a read may still wait for the
    list that ends that time, but starts none): the last list that succeeded
    still decides the apps it names, and the lines it cannot decide are counted
    (before any list succeeded, every line of an app id from 10000 to 19999
    whose verdict depends on its app is, also one older than the device
    clock, and the lines of other uids are counted when the first list that
    succeeds shows a watched app under their uid). After a list shows that a
    watched app got a new uid or was removed, every line of its old uid (a
    system uid too, and whatever else the condition asks about it) is counted
    the same way until a list that started
    30 seconds or more after that one (normally the next list taken every 30
    seconds; a list taken for a read in between does not end it) or that shows
    a watched app under that uid, since they may be late lines of the app. A
    line whose app the list taken for its read does not name either is
    delivered as if no package owned it; when its verdict depends on its app
    and it was logged at or after the device clock read before the first list
    (any such line with ``since="now"`` or when that clock could not be read),
    it is counted the same way, since a watched app may have been installed
    and removed while the reader was behind the device. This also counts the
    lines of an app that is not watched, installed and removed meanwhile, and
    those of an app id that no list ever names (perhaps an app installed only
    for another user, which is not verified) for as long as the stream runs. A
    WARNING says so, once per device for the first failed list, and once for
    the device's first line that had to be judged without knowing its app,
    naming its cause. ``entries`` in
    the summary counts the delivered entries. Lines of a watched app's
    isolated processes (such as a WebView renderer, app ids 90000 to 99999)
    are not attributed to the app; they are counted in the summary's
    ``isolated``. How an app
    installed only for a secondary user is listed is not verified; see
    `Package` for the rest of what is not promised. An adb error while the list
    is read fails ``start()``; while reading it counts as a failed list.

    Args:
        devices: `Device` objects or serial strings (a string becomes
            ``Device(serial)``), at least one, no serial twice.
        where: Only entries for which the condition holds are delivered.
        level: Shortcut: at least this level: ``"V"``, ``"D"``, ``"I"``,
            ``"W"``, ``"E"`` or ``"F"``, from verbose to fatal.
        tag: Shortcut: one of these tags.
        message: Shortcut: the message contains this text.
        package: Shortcut: lines of these apps (see below and `Package`).
        pid: Shortcut: one of these process ids.
        since: ``None`` (the default) starts with the backlog the device still
            holds. ``"now"`` skips it: ``start()`` reads each device's clock,
            writes a marker line into its log and connects; the stream drops
            every line up to that marker and delivers what comes after. The
            marker itself, and markers that earlier runs left in the log, are
            never delivered. A line the device logged in the same second as
            the start may still come before or after the marker. The summary
            counts what was read before the marker in ``lines``, ``unparsed``,
            ``truncated`` and ``gaps`` too; ``entries`` counts only entries
            after the marker. So a line before the marker that does not parse
            still makes the summary incomplete (``complete`` is False). The marker
            is an ordinary line in the device's main log buffer (tag
            ``logprobe``, message ``start-`` and 32 hex digits): other
            readers of the device log, such as ``adb logcat``, see it. If a
            command fails (in ``start()``; a device or adb server that cannot
            be reached raises its own code instead), or the marker does
            not come back within 10 seconds of the start of reading, the
            stream fails with ``device_command_failed``.

            A timezone-aware ``datetime`` starts at that time on the device's
            clock (a difference between the host clock and the device clock
            shifts it; a naive one is refused). The first connection gives
            logcat ``-T`` with it; a reconnect resumes as usual, and one before
            any line was read starts at the time again. A line logged earlier
            (logcat may print a few) is not delivered: the summary counts it
            in ``lines`` (and ``unparsed`` or ``truncated``) but not in
            ``entries``, and a ``chatty`` notice older than the time gives no
            gap. A line whose time has no zone (one that did not parse) cannot
            be compared and is delivered. When the device's log buffer no
            longer reaches back to the time, logcat starts with the oldest
            line it still holds: the lines in between are missing and no
            `Gap` says so.
        on_entry: Called on a consumer thread for every entry, one at a time.
            It must return. The stream cannot then be iterated. An ``async``
            function or async generator function is refused (``TypeError``):
            its coroutine would never be awaited, its generator never
            iterated.
        reconnect: Seconds the stream may spend getting a device back after it
            lost its connection (not a deadline, and 0 does not turn
            reconnecting off: see below), counted from the first failure after
            the last connection that stayed open for 10 seconds after its first
            standard output. The waits between attempts grow from 1 to 30
            seconds. The budget is checked when a failure happens, so it is not
            a deadline: an attempt that starts just before it runs out can
            still connect. When a failure finds it used up, the stream
            ends with the error of that failure: ``device_lost`` for a lost
            or ended connection, ``logcat_failed`` for a failed logcat
            (``adb_server_unavailable`` or ``adb_error`` when the last attempt
            failed that way). ``math.inf``
            never runs out of budget. 0 means: do not reconnect after a lost
            connection, an ended logcat or a failed logcat (the stream then ends with
            ``device_lost`` or ``logcat_failed``); connections that logd cut
            off are still resumed, and three in a row that each end within a
            second of opening end the stream with ``logcat_failed``.
            Connections the reader closed itself (``detect_skips``) before an
            exit status arrived are always resumed. Reconnecting never
            starts the adb server. After a reconnect another device with the
            same serial ends the stream with ``device_lost`` too, and so does
            one that may have been away and cannot be told from the first
            (the first connection that said who the device is counts).
            ``logcat_failed`` also ends the stream when the first connection
            exits with a status from 1 to 127 before any standard output, other
            than logd's cut-off (even with ``math.inf``), or when logcat keeps
            failing or keeps being cut off quickly until the budget is used up.
        idle_timeout: Seconds a connection may bring no data at all before
            the reader closes it and connects again at once, as after a logd
            cut-off: this uses no ``reconnect`` budget, but a reconnect
            attempt that fails does. None (the default) waits as long as it
            takes, so a connection that stays open but passes nothing (a
            stalled network to a remote adb server) is never noticed. Any
            data counts, including lines the condition removes; waits for
            room in the queue do not; the silence is measured roughly (to a
            few milliseconds), and a connection whose replay after a
            reconnect is still being checked is not closed before that check
            ends (one second without data). A device that is simply quiet is
            reconnected too, every ``idle_timeout`` seconds while it logs
            nothing (once a line was read, at least a second apart, see
            above): each time one more ``logcat`` command runs,
            ``reconnects`` grows by 1, an INFO message is logged, and the
            last second is replayed and checked
            as on any reconnect (on a quiet device without a gap; before the
            first line is read, the first command runs again without a
            check). A gap found then has the cause ``idle``. Choose a value
            well above the device's normal pauses.
        on_device_error: What a device's failure while the stream runs does
            to the others. ``"stop_all"`` (the default): it ends the whole
            stream, and the error is raised at the end. ``"continue"``: only
            that device ends; the others go on, `items` yields a
            `DeviceFailed` record for it after its last entries (plain
            iteration skips it), a WARNING is logged, and nothing is raised
            unless every device has failed (then the first error is raised
            at the end). An ``internal_error`` always ends the whole stream.
            The start is not affected: a device that fails there fails it.
        detect_skips: Also detect the lines that an older logd drops without
            any notice when the consumer falls behind. Off by default: it
            costs a reconnect whenever the queue stays full, and that
            reconnect can itself lose lines (see below). It uses the API
            level that ``start()`` reads from each device once, with or
            without it (``getprop ro.build.version.sdk``). On API levels 25
            and below and on 30, logd may skip lines of a reader that does not
            keep up instead of cutting it off. There the reader closes its
            connection itself once it has waited a whole second for room in
            the queue since it last read from the device, waits until the
            queue is at most half full (in lines and in bytes), and connects
            again as after any other disconnect; a gap with the cause
            ``stalled`` is reported when the replay check finds lines missing
            or cannot verify that the new connection continues the old one.
            Closing the connection can itself cost lines: unread lines that the
            device's log buffer overwrites before the new connection replays
            them are lost, and they are reported as a ``stalled`` gap only
            where the replay check can tell (see the unreported losses above).
            In one test on an API 24 emulator, the test wrote about 1.5 times
            the capacity of the 256 KiB main buffer while the consumer was
            paused, with the queue limited to 100 lines; the stream lost lines
            this way with the flag and none without it. The wait for the
            queue counts as waiting for room, so it does not use up the budget
            of ``stop(flush=)``. Other API levels cut a slow reader off
            themselves, which the stream always detects, so the flag is
            ignored for them (an INFO message says so). A device whose API
            level cannot be read (the command fails, prints no number or a
            number of more than four digits, or takes longer than 5 seconds)
            is treated as an older one (a WARNING says
            so); an adb error while reading it fails ``start()`` as the other
            start steps do. API levels 25, 27, 33 to 35 and above 36 were not
            tested; 25 is treated as older, the others as newer. Not detected
            even with the flag: lines logd skipped before the reader had
            waited a whole second, and lines skipped while the reader never
            waits a whole second in all for room between two reads from the
            device (a slow consumer that still takes lines often enough).
            With several devices, a device that closed its connection this
            way connects again only once the queue is half empty: while the
            other devices keep it fuller than that (they log more than a slow
            consumer takes), it stays disconnected, and lines that its own log
            buffer on the device overwrites meanwhile are lost. They are
            reported as a gap when it connects again where the gap check can
            tell; the losses listed above as unreported stay unreported, such
            as those of a buffer in which no line was read during the last
            second before the disconnect.
        buffers: The log buffers to read, such as ``("main", "crash")``:
            any of ``"main"``, ``"system"``, ``"crash"``, ``"radio"``,
            ``"events"`` and ``"kernel"`` (each becomes ``logcat -b``). None
            (the default) reads the device's default buffers, as before.
            ``since="now"`` and ``stop(flush=...)`` need ``"main"``, where
            logprobe writes its markers. A buffer the device does not have
            makes logcat fail (``logcat_failed``). Any buffer can hold
            personal data, and ``"radio"``, ``"events"`` and ``"kernel"``
            more than ``"main"`` (phone numbers, network and system events).
        buffer_lines: Most lines queued for the consumer, over all devices (at
            least 1). A slow consumer makes the readers wait; nothing is dropped.
            It limits the queue, not memory: the queue can go over it by less
            than one batch (at most 2,048 entries, plus their gaps), the limits
            no longer apply after a stop, and each device also keeps up to
            20,000 lines and 2 MiB of logcat output (counted as for
            ``buffer_bytes``) of history for the resume check.
        buffer_bytes: The same limit in bytes of logcat output (at least 65536).

    The shortcuts and ``where`` are combined with AND.

    Raises:
        TypeError: An argument has the wrong type (a bool is not a number).
        ValueError: A value is out of range (``reconnect`` is NaN or negative,
            ``idle_timeout`` is NaN, 0 or negative, ``since`` is a string
            other than ``"now"`` or a naive datetime), ``devices`` is empty or
            repeats a serial, a shortcut value is invalid, ``buffers`` is
            empty or names an unknown buffer, or ``since="now"`` is combined
            with ``buffers`` without ``"main"``.
        LogprobeError: A serial string names no usable device (see `Device`).

    When iterating or joining, the error that ended the stream is raised:
    ``device_lost``, ``logcat_failed`` or ``adb_error``,
    ``adb_server_unavailable``, as described under ``reconnect``, and
    ``device_command_failed`` when a command that ``since="now"`` needs
    failed after the start (the start marker did not come back).
    """
    condition, budget, idle, chosen = _check_arguments(
        where,
        level=level,
        tag=tag,
        message=message,
        package=package,
        pid=pid,
        since=since,
        reconnect=reconnect,
        buffer_lines=buffer_lines,
        buffer_bytes=buffer_bytes,
        detect_skips=detect_skips,
        on_entry=on_entry,
        idle_timeout=idle_timeout,
        buffers=buffers,
    )
    go_on = _check_on_device_error(on_device_error)
    return LogStream(
        _devices(devices),
        condition,
        on_entry,
        budget,
        buffer_lines,
        buffer_bytes,
        since,
        detect_skips=detect_skips,
        idle_timeout=idle,
        continue_on_error=go_on,
        buffers=chosen,
    )
