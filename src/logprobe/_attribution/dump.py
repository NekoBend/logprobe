"""The verdict of each line of a dump, against one list."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from .._reports import CrashReports
from .owners import _APP_ID_MODULUS, _FIRST_APP_ID, _owner_maps, _system_uid_text

if TYPE_CHECKING:
    from collections.abc import Callable

    from .._conditions import Condition
    from .._entry import LogEntry


class DumpFilter:
    """The filter of a dump: one call per list of entries, in log order.

    It keeps the entries the condition accepts and gives them their display
    package. With a ``Crash(report=True)`` term it also keeps the lines of the
    crash reports (see `logprobe._reports`); each call is then one read, and
    what is held at its end waits for the next call.

    Args:
        judge: The two-valued verdict of an entry.
        display: App id to the display package.
        reports: The crash reports, or None without a report term.
    """

    __slots__ = ("_display", "_judge", "_reports")

    def __init__(
        self,
        judge: Callable[[LogEntry], bool | None],
        display: dict[int, str],
        reports: CrashReports | None,
    ) -> None:
        self._judge = judge
        self._display = display
        self._reports = reports

    def __call__(self, entries: list[LogEntry]) -> list[LogEntry]:
        """Return the entries to keep, with their display package."""
        if self._reports is not None:
            return self._keep_reports(self._reports, entries)
        judge = self._judge
        display = self._display
        kept: list[LogEntry] = []
        for entry in entries:
            if judge(entry):
                uid = entry.uid
                if uid is not None:
                    name = display.get(uid % _APP_ID_MODULUS)
                    if name is not None:
                        object.__setattr__(entry, "package", name)
                kept.append(entry)
        return kept

    def excluded(self, entries: list[LogEntry]) -> None:
        """Lines logged before ``since``: they only end crash reports."""
        reports = self._reports
        if reports is not None:
            ignored: list[LogEntry] = []  # nothing matched is held between calls
            for entry in entries:
                reports.excluded(entry, ignored)

    def _keep_reports(
        self, reports: CrashReports, entries: list[LogEntry]
    ) -> list[LogEntry]:
        judge = self._judge
        display = self._display
        kept: list[LogEntry] = []
        for entry in entries:
            # The package is set when the line is judged, also on a line held
            # for a report.
            uid = entry.uid
            if uid is not None:
                name = display.get(uid % _APP_ID_MODULUS)
                if name is not None:
                    object.__setattr__(entry, "package", name)
            reports.take(entry, kept, matched=bool(judge(entry)))
        reports.settle(kept)
        return kept


def dump_judge(
    condition: Condition, uids: dict[str, int], serial: str = ""
) -> tuple[DumpFilter, list[tuple[int, str]]]:
    """The filter a dump applies, from the list read just before it.

    The verdict is two-valued: an app id that no watched package has in the
    list belongs to none (a dump takes no second list). Delivered entries get
    their display package in ``package``. See `DumpFilter`.

    Args:
        condition: The dump's condition (it has a `Package` term).
        uids: Package name to uid, as `Listed` holds it.
        serial: The device's serial, for the messages.

    Returns:
        The filter (a list of entries in, the kept entries out) and the
        messages, as ``(logging level, text)``: an INFO for each watched
        package that is not installed, a WARNING for each that runs under a
        system uid.
    """
    names = condition._package_names()  # noqa: SLF001
    app_ids = {name: uid % _APP_ID_MODULUS for name, uid in uids.items()}
    watched, owners, display = _owner_maps(names, app_ids)
    messages: list[tuple[int, str]] = [
        (
            logging.INFO,
            f"{name} is not installed on {serial}; the dump has no lines of it",
        )
        for name in sorted(names - watched.keys())
    ]
    messages.extend(
        (logging.WARNING, _system_uid_text(serial, name, app_id))
        for name, app_id in watched.items()
        if app_id < _FIRST_APP_ID
    )

    def member(entry: LogEntry, wanted: frozenset[str]) -> bool:
        uid = entry.uid
        if uid is None:
            return False
        found = owners.get(uid % _APP_ID_MODULUS)
        return found is not None and not wanted.isdisjoint(found)

    judge = condition._compile_membership(member)  # noqa: SLF001
    # A dump sees no gaps after this filter: its only gaps come from chatty
    # notices, and the notice line right after such a gap ends a report.
    return DumpFilter(judge, display, CrashReports.of(condition, serial)), messages
