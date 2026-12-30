"""Files of this machine that the SDK writes."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path


def write_owner_only_file(path: Path, data: bytes) -> None:
    """Writes ``data`` to ``path`` opened atomically with ``0o600`` owner-only permissions."""
    _mkdir_owner_only(path.parent)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    if os.name == "posix":
        flags |= os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        if os.name == "posix":
            os.fchmod(fd, 0o600)
        handle = os.fdopen(fd, "wb")
    except BaseException:
        os.close(fd)
        raise
    with handle:
        handle.write(data)


def replace_file(path: Path, data: bytes, mode: int) -> None:
    """Puts ``data`` at ``path`` with the permission bits ``mode``, whole or not at all. Makes the missing folders."""
    # Through a link, to the file that it names.
    target = Path(os.path.realpath(path))
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, beside = tempfile.mkstemp(prefix=".clona-", dir=target.parent)
    try:
        with os.fdopen(fd, "wb") as file:
            file.write(data)
        os.chmod(beside, mode)
        os.replace(beside, target)
    except BaseException:
        # An interrupt can come after the file has its place.
        Path(beside).unlink(missing_ok=True)
        raise


def _mkdir_owner_only(directory: Path) -> None:
    """Creates any missing directory components with strict owner-only ``0o700`` mode."""
    missing: list[Path] = []
    cur = directory
    while not cur.exists():
        missing.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    for part in reversed(missing):
        try:
            os.mkdir(part, 0o700)
        except FileExistsError:
            pass
