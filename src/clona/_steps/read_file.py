"""The copy of a file out of a sandbox, through commands."""

from __future__ import annotations

import base64
import binascii
import hashlib
import math
import re
import secrets
import shlex
from pathlib import Path
from typing import TYPE_CHECKING, NamedTuple

from clona._local_files import replace_file
from clona._operations.sandboxes import check_guest_file
from clona._steps.copy_file import MAX_MODE
from clona._steps.file_commands import FileCommands
from clona._steps.step import AnyClient, Finish, Steps, Together
from clona.errors import ClonaError, InvalidArgumentError

if TYPE_CHECKING:
    from collections.abc import Sequence

# Each 3,000 characters of the file's base64 text take a command: the answer to one keeps about 4 KB.
MAX_READ_BYTES = 8 * 1024 * 1024
_PART_CHARS = 3_000
_CONCURRENCY = 8
_RETRY_DELAYS_SECS = (0.25, 0.75, 2.0, 5.0)
_ERROR_CODE = "download_failed"
_PACKED = re.compile(
    r"(?P<checksum>[0-9a-f]{64})\s+-\s+(?P<size>\d+)\s+(?P<chars>\d+)\s+(?P<mode>[0-7]+)\s+(?P<suffix>[A-Za-z0-9]+)\s*"
)


class GuestFile(NamedTuple):
    content: bytes
    mode: int


def read_file(
    client: AnyClient, sandbox_id: str, path: str, *, timeout_secs: float | None, argument: str = "path"
) -> Steps[GuestFile]:
    """The file ``path`` of the sandbox. ``argument`` is the name its caller gave it."""
    check_guest_file(argument, path)

    deadline = FileCommands.deadline_in(timeout_secs)
    commands = FileCommands(client, sandbox_id, "read", _ERROR_CODE, _RETRY_DELAYS_SECS, deadline)
    # The parts are read from a file with a name of this form by a command of this form, as `clona cp` does: the output
    # history leaves the content of such a copy out.
    prefix = f"/tmp/.clona-cp-dl.{secrets.token_hex(16)}"
    # A run of the first command that ends after the removal leaves its files.
    temporary = f"'{prefix}'.*"
    target = shlex.quote(path)
    try:
        # Each run of this command has files of its own: one whose answer was lost may still go on.
        answer = yield from commands.run(
            f"if [ ! -f {target} ]; then echo 'no file has this path' >&2; exit 1; fi; umask 077; "
            f"packed=$(mktemp '{prefix}.XXXXXX') || exit 1; trap 'rm -f -- \"$packed.raw\"' EXIT; "
            f'head -c {MAX_READ_BYTES + 1} < {target} > "$packed.raw" && base64 < "$packed.raw" > "$packed" && '
            f'sha256sum < "$packed.raw" && wc -c < "$packed.raw" && wc -c < "$packed" && stat -L -c %a {target} && '
            'echo "${packed##*.}"'
        )
        found = _PACKED.fullmatch(answer)
        if found is None:
            raise ClonaError("the sandbox did not describe the file", code=_ERROR_CODE)
        if int(found["size"]) > MAX_READ_BYTES:
            raise InvalidArgumentError(
                f"{path} is over {MAX_READ_BYTES} bytes, the most that is read: read it in parts",
                code="invalid_argument",
            )

        packed = f"{prefix}.{found['suffix']}"
        count = math.ceil(int(found["chars"]) / _PART_CHARS)
        reads = [
            commands.run(f"dd if='{packed}' bs={_PART_CHARS} skip={index} count=1 2>/dev/null") for index in range(count)
        ]
        parts = yield Together(reads, _CONCURRENCY)
        content = _unpack(parts, found["checksum"])
    except BaseException as error:
        yield Finish(commands.clean(f"rm -f -- {temporary}", temporary, error), error)
        raise
    yield Finish(commands.clean(f"rm -f -- {temporary}", temporary))

    return GuestFile(content, int(found["mode"], 8) & MAX_MODE)


def download_file(
    client: AnyClient, sandbox_id: str, remote_path: str, local_path: str | Path, *, timeout_secs: float | None
) -> Steps[None]:
    if Path(local_path).is_dir():
        raise InvalidArgumentError(
            f"local_path must be the path of the file itself, and {local_path} is a folder", code="invalid_argument"
        )

    file = yield from read_file(client, sandbox_id, remote_path, timeout_secs=timeout_secs, argument="remote_path")
    replace_file(Path(local_path), file.content, file.mode)


def _unpack(parts: Sequence[str], checksum: str) -> bytes:
    """The content whose base64 text is ``parts``. Raises unless it has ``checksum``."""
    try:
        content = base64.b64decode("".join(parts))
    except binascii.Error:
        content = b""
    if hashlib.sha256(content).hexdigest() != checksum:
        raise ClonaError("the copy of the file differs from it", code=_ERROR_CODE)
    return content
