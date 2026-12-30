"""The copy of a file into a sandbox, through commands."""

from __future__ import annotations

import base64
import hashlib
import io
import os
import posixpath
import secrets
import shlex
import stat
from pathlib import Path
from typing import BinaryIO

from clona._operations.sandboxes import check_guest_file
from clona._steps.file_commands import FileCommands
from clona._steps.step import AnyClient, Finish, Steps, Together
from clona.errors import InvalidArgumentError

MAX_UPLOAD_BYTES = 64 * 1024 * 1024
MAX_MODE = 0o777
# A multiple of 3, so that the base64 texts of the parts are one text.
_PART_BYTES = 30_000
_CONCURRENCY = 8
_RETRY_DELAYS_SECS = (0.25, 0.75)


def copy_file(
    client: AnyClient, sandbox_id: str, local_path: str | Path, remote_path: str, *, timeout_secs: float | None
) -> Steps[None]:
    check_guest_file("remote_path", remote_path)
    deadline = FileCommands.deadline_in(timeout_secs)

    with open(local_path, "rb") as source:
        status = os.fstat(source.fileno())
        _check_size(str(local_path), status.st_size)
        mode = stat.S_IMODE(status.st_mode) & MAX_MODE
        yield from _copy(client, sandbox_id, source, remote_path, mode, deadline)


def copy_content(
    client: AnyClient, sandbox_id: str, path: str, content: str | bytes, mode: int, *, timeout_secs: float | None
) -> Steps[None]:
    check_guest_file("path", path)
    deadline = FileCommands.deadline_in(timeout_secs)
    if not 0 <= mode <= MAX_MODE:
        raise InvalidArgumentError("mode must be permission bits, from 0 to 0o777", code="invalid_argument")

    if isinstance(content, str):
        content = content.encode("utf-8")
    _check_size("the content", len(content))
    yield from _copy(client, sandbox_id, io.BytesIO(content), path, mode, deadline)


def _check_size(source: str, size: int) -> None:
    if size > MAX_UPLOAD_BYTES:
        raise InvalidArgumentError(
            f"{source} is {size} bytes, and an upload takes {MAX_UPLOAD_BYTES} at most",
            code="invalid_argument",
        )


def _copy(
    client: AnyClient, sandbox_id: str, source: BinaryIO, remote_path: str, mode: int, deadline: float
) -> Steps[None]:
    commands = FileCommands(client, sandbox_id, "write", "upload_failed", _RETRY_DELAYS_SECS, deadline)
    # The name that `clona cp` gives this folder: the output history leaves the content of such a copy out.
    name = f".clona-cp.{secrets.token_hex(16)}"
    folder = f"/tmp/{name}"
    target = shlex.quote(remote_path)
    directory = posixpath.dirname(remote_path)
    # The file is put together beside its place, since a rename needs one file system.
    beside = shlex.quote(posixpath.join(directory, name))
    # A command ended by its time limit leaves its file beside the target.
    temporary = f"'{folder}' {beside}.*"

    try:
        yield from commands.run(f"mkdir -p -m 700 -- '{folder}'")
        checksum = yield from _copy_parts(commands, source, folder)
        # Each run of this command has a file of its own: one whose answer was lost may still go on.
        yield from commands.run(
            f"if [ -d {target} ]; then echo 'a folder has this path' >&2; exit 1; fi; "
            f"mkdir -p -- {shlex.quote(directory)} && file=$(mktemp {beside}.XXXXXX) || exit 1; "
            "trap 'rm -f -- \"$file\"' EXIT; "
            f"cat '{folder}'/p_* | base64 -d > \"$file\" || exit 1; "
            f"if [ \"$(sha256sum < \"$file\")\" != '{checksum}  -' ]; then echo 'the copy differs' >&2; exit 1; fi; "
            f"chmod {mode:o} \"$file\" && mv -f -- \"$file\" {target}",
        )
    except BaseException as error:
        yield Finish(commands.clean(f"rm -rf -- {temporary}", temporary, error), error)
        raise
    yield Finish(commands.clean(f"rm -rf -- {temporary}", temporary))


def _copy_parts(commands: FileCommands, source: BinaryIO, folder: str) -> Steps[str]:
    """Writes the content of ``source`` as base64 parts in ``folder``, and returns its SHA-256."""
    checksum = hashlib.sha256()
    sent = 0
    is_over = False
    while not is_over:
        parts: list[Steps[str]] = []
        while len(parts) < _CONCURRENCY and not is_over:
            part = source.read(_PART_BYTES)
            is_over = len(part) < _PART_BYTES
            # An empty file has one part, which is empty.
            if part or sent == 0:
                checksum.update(part)
                content = base64.b64encode(part).decode("ascii")
                parts.append(commands.run(f"printf '%s' '{content}' > '{folder}/p_{sent:06}'"))
                sent += 1
        yield Together(parts, _CONCURRENCY)

    return checksum.hexdigest()
