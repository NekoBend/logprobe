"""Checking a path that a file is going to be written to."""

from __future__ import annotations

import errno
import os


def check_names_file(path: str | os.PathLike[str]) -> str:
    """Return ``path`` as text if its last part can name a file.

    A path that ends in a separator, ``.`` or ``..`` names a directory: the
    system refuses to open ``result.jsonl/`` as a file. `Path` and
    `os.path.realpath` drop such an end, which would name the file
    ``result.jsonl`` instead, so this looks at the path as it was given.

    Raises:
        FileNotFoundError: ``path`` is empty.
        IsADirectoryError: ``path`` names a directory.
    """
    text = os.fspath(path)
    if not text:
        raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), text)
    if os.path.basename(text) in {"", os.curdir, os.pardir}:  # noqa: PTH119
        msg = "the path names a directory, not a file"
        raise IsADirectoryError(errno.EISDIR, msg, text)
    return text
