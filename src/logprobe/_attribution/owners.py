"""App ids, and which watched packages own them."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

    from .._entry import LogEntry, Ownership

#: The packages of one app id by a list, sorted by name, and whether a line of
#: it is ambiguous (see `_owned_by`).
type Owned = tuple[tuple[str, ...], bool]


# Uids are app_id + 100000 * user. App ids from 10000 up to (excluding) 20000
# are those of installed apps; the ranges around them hold system services,
# sandboxes and isolated processes (90000 and up) that no list names.
_APP_ID_MODULUS = 100_000
_FIRST_APP_ID = 10_000
_LAST_APP_ID = 20_000
# Isolated processes (a WebView renderer, an app zygote's children): app ids
# 90000 to 99999, on Android 8 and 9 too (they start at 99000 there).
_FIRST_ISOLATED_APP_ID = 90_000


def _owner_maps(
    names: Iterable[str], app_ids: dict[str, int]
) -> tuple[dict[str, int], dict[int, frozenset[str]], dict[int, str]]:
    """The watched names that are installed, and the owners and display per app id.

    ``app_ids`` maps every installed package to its app id. The display
    package of an app id is the first of its watched owners by name.
    """
    watched = {name: app_ids[name] for name in sorted(names) if name in app_ids}
    owners: dict[int, list[str]] = {}
    for name, app_id in watched.items():
        owners.setdefault(app_id, []).append(name)
    return (
        watched,
        {key: frozenset(value) for key, value in owners.items()},
        {key: value[0] for key, value in owners.items()},
    )


def _system_uid_text(serial: str, name: str, app_id: int) -> str:
    return (
        f"{serial}: {name} runs under the system uid {app_id}: every process of "
        "that uid is taken as belonging to it"
    )


def _no_owner(_entry: LogEntry, _names: frozenset[str]) -> bool:
    return False


def _owned_by(
    app_ids: Mapping[str, int], watched: Mapping[str, int]
) -> dict[int, Owned]:
    """Every app id the list names: all its packages, and whether it is ambiguous.

    ``app_ids`` maps every installed package to its app id, ``watched`` the
    watched ones that are installed. An app id is ambiguous when several
    packages share it, or when it is a system uid (below 10000) that a
    watched package runs under: every process of that uid is taken as the
    package's.
    """
    names: dict[int, list[str]] = {}
    for name in sorted(app_ids):
        names.setdefault(app_ids[name], []).append(name)
    system = {app_id for app_id in watched.values() if app_id < _FIRST_APP_ID}
    return {
        app_id: (tuple(owners), len(owners) > 1 or app_id in system)
        for app_id, owners in names.items()
    }


def _set_owners(entry: LogEntry, owned: Owned | None, *, listed: bool) -> None:
    """Set ``owners`` and ``ownership`` of an entry that is about to be delivered.

    ``owned`` is what the list says of the entry's app id (None: it names
    none); ``listed``: the list was taken after the line was logged.
    """
    ownership: Ownership
    if owned is None:
        _set_unknown(entry)
        return
    owners, ambiguous = owned
    if ambiguous:
        ownership = "ambiguous"
    elif listed:
        ownership = "listed"
    else:
        ownership = "certain"
    # Nobody has seen the entry yet, so filling these fields of the frozen
    # record cannot be observed from outside.
    object.__setattr__(entry, "owners", owners)
    object.__setattr__(entry, "ownership", ownership)


def _set_unknown(entry: LogEntry) -> None:
    """Mark an entry whose app no list could tell (see `_set_owners`)."""
    object.__setattr__(entry, "owners", ())
    object.__setattr__(entry, "ownership", "unknown")
