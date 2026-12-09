"""The verdict of each line of a dump, against one list."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from .._reports import CrashReports
from .owners import (
    _APP_ID_MODULUS,
    _FIRST_APP_ID,
    _owned_by,
    _owner_maps,
    _set_owners,
    _set_unknown,
    _system_uid_text,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from .._conditions import Condition
    from .._entry import LogEntry
    from .owners import Owned


class DumpFilter:
    """The filter of a dump: one call per list of entries, in log order.

    It keeps the entries the condition accepts and gives them their display
    package and their owners. The list was taken before the dump, so the
    ownership of a line it names is ``"listed"`` unless it is ``"ambiguous"``
    (see `LogEntry.ownership`). With a ``Crash(report=True)`` term
    (`reporting`) it also keeps the lines of the crash reports (see
    `logprobe._reports`): the lines that may start a report are held back
    across calls, the matched ones until `settle` at the end of a read, and
    the dump hands it its gaps (`end`) and its lines older than ``since``
    (`excluded`).

    Args:
        judge: The two-valued verdict of an entry.
        display: App id to the display package.
        reports: The crash reports, or None without a report term.
        owned: App id to all its packages by the list (see `_owned_by`).
    """

    __slots__ = ("_display", "_judge", "_owned", "_reports")

    def __init__(
        self,
        judge: Callable[[LogEntry], bool | None],
        display: dict[int, str],
        reports: CrashReports | None,
        owned: dict[int, Owned],
    ) -> None:
        self._judge = judge
        self._display = display
        self._reports = reports
        self._owned = owned

    @property
    def reporting(self) -> bool:
        """Whether the condition has a ``Crash(report=True)`` term."""
        return self._reports is not None

    @property
    def reports_cut(self) -> int:
        """The crash reports the 2,000-line cap cut (see `logprobe._reports`)."""
        return 0 if self._reports is None else self._reports.reports_cut

    def __call__(self, entries: list[LogEntry]) -> list[LogEntry]:
        """Return the entries to keep, with their display package and owners."""
        if self._reports is not None:
            return self._keep_reports(self._reports, entries)
        judge = self._judge
        kept: list[LogEntry] = []
        for entry in entries:
            if judge(entry):
                self._fill(entry)
                kept.append(entry)
        return kept

    def _fill(self, entry: LogEntry) -> None:
        """Set the display package and the owners of an entry to deliver."""
        uid = entry.uid
        if uid is None:
            _set_unknown(entry)
            return
        app_id = uid % _APP_ID_MODULUS
        name = self._display.get(app_id)
        if name is not None:
            object.__setattr__(entry, "package", name)
        _set_owners(entry, self._owned.get(app_id), listed=True)

    def excluded(self, entries: list[LogEntry]) -> list[LogEntry]:
        """Lines logged before ``since``: they only end crash reports.

        Returns the held matched lines that a report or run they end releases.
        """
        out: list[LogEntry] = []
        reports = self._reports
        if reports is not None:
            for entry in entries:
                reports.excluded(entry, out)
        return out

    def end(self) -> list[LogEntry]:
        """A `Gap`: no report goes on across it; returns the held matched lines."""
        out: list[LogEntry] = []
        if self._reports is not None:
            self._reports.end(out)
        return out

    def settle(self) -> list[LogEntry]:
        """The end of a read: returns the matched lines held."""
        out: list[LogEntry] = []
        if self._reports is not None:
            self._reports.settle(out)
            self._reports.close(queued=True)  # a dump charges no queue
        return out

    def _keep_reports(
        self, reports: CrashReports, entries: list[LogEntry]
    ) -> list[LogEntry]:
        judge = self._judge
        kept: list[LogEntry] = []
        for entry in entries:
            # The package and the owners are set when the line is judged, also
            # on a line held for a report.
            self._fill(entry)
            reports.take(entry, kept, matched=bool(judge(entry)))
        return kept


def dump_judge(
    condition: Condition, uids: dict[str, int], serial: str = ""
) -> tuple[DumpFilter, list[tuple[int, str]]]:
    """The filter a dump applies, from the list read just before it.

    The verdict is two-valued: an app id that no watched package has in the
    list belongs to none (a dump takes no second list). Delivered entries get
    their display package in ``package``, and ``owners`` and ``ownership``.
    See `DumpFilter`.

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

    owned = _owned_by(app_ids, watched)

    def ambiguous(entry: LogEntry) -> bool:
        uid = entry.uid
        found = None if uid is None else owned.get(uid % _APP_ID_MODULUS)
        return found is not None and found[1]

    judge = condition._compile_membership(member, ambiguous)  # noqa: SLF001
    keep = DumpFilter(judge, display, CrashReports.of(condition, serial), owned)
    return keep, messages
