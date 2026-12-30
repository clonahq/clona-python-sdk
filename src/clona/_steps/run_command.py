"""A command in a sandbox, whose error says when the sandbox had ended."""

from __future__ import annotations

import contextlib
from functools import partial
from typing import TYPE_CHECKING

from clona._steps.step import AnyClient, Call, Steps
from clona.errors import (
    ClonaError,
    CommandFailedError,
    ConflictError,
    InternalError,
    NotFoundError,
)
from clona.errors import TimeoutError as ClonaTimeoutError

if TYPE_CHECKING:
    from clona._operations.operation import Operation
    from clona.models import ExecResult

_LIFETIME_EXCEEDED = "max_lifetime_exceeded"
# The exit code of a command that the host could not run.
_NOT_RUN_EXIT_CODE = -1


def run_command(
    client: AnyClient,
    sandbox_id: str,
    operation: Operation[ExecResult],
    *,
    check: bool,
) -> Steps[ExecResult]:
    """Sends ``operation``, a command. ``check`` raises ``CommandFailedError`` unless the command succeeds."""
    try:
        result: ExecResult = yield operation
    except (ConflictError, NotFoundError, InternalError, ClonaTimeoutError) as error:
        yield from _check_lifetime(client, sandbox_id, error)
        raise

    if result.exit_code == _NOT_RUN_EXIT_CODE:
        yield from _check_lifetime(client, sandbox_id, None)
    if check and result.has_failed:
        raise CommandFailedError(result)
    return result


def _check_lifetime(client: AnyClient, sandbox_id: str, error: ClonaError | None) -> Steps[None]:
    """Raises an error that says so when the sandbox was destroyed at the end of its maximum lifetime."""
    failure_reason = None
    with contextlib.suppress(ClonaError):
        failure_reason = (yield Call(partial(client.get_sandbox, sandbox_id))).failure_reason
    if failure_reason == _LIFETIME_EXCEEDED:
        raise ConflictError(
            f"sandbox {sandbox_id} was destroyed at the end of its maximum lifetime: "
            "give max_lifetime_secs when you create one that must live longer",
            code=_LIFETIME_EXCEEDED,
        ) from error
