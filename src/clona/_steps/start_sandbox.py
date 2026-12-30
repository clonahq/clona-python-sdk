"""The start of a sandbox that its caller only has to use, and the run of one command in such a sandbox."""

from __future__ import annotations

import contextlib
import secrets
import time
import warnings
from functools import partial
from typing import TYPE_CHECKING

from clona._operations.sandboxes import DEFAULT_EXEC_TIMEOUT_SECS, check_command
from clona._steps.boot_stack import BOOT_ID_LABEL
from clona._steps.retry import call_with_retries
from clona._steps.step import AnyClient, Call, Finish, Pause, Steps
from clona._steps.wait_running import wait_running
from clona.errors import ClonaError, NotFoundError

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from clona.models import CpuArch, ExecResult, Sandbox

DEFAULT_IMAGE = "ci-runner"
DEFAULT_MAX_LIFETIME_SECS = 86_400
START_TIMEOUT_SECS = 90.0
# What a sandbox made for one command may live beyond the time limit of the command.
_RUN_LIFETIME_MARGIN_SECS = 300
_POLL_SECS = 0.2
# A sandbox whose create had no answer can appear a moment later.
_SEARCH_DELAYS_SECS = (0.0, 1.0, 3.0, 6.0)
_SEARCH_TIMEOUT_SECS = 20.0
_DESTROY_DELAYS_SECS = (0.25, 0.75)


def start_sandbox(
    client: AnyClient,
    image: str,
    *,
    size: str | None = None,
    env: Mapping[str, str] | None = None,
    name: str | None = None,
    labels: Mapping[str, str] | None = None,
    arch: CpuArch | None = None,
    cpu_features: Sequence[str] | None = None,
    extra_hosts: Mapping[str, str] | None = None,
    max_lifetime_secs: int | None = None,
    auto_stop_ttl_secs: int | None = None,
    no_auto_stop: bool = False,
) -> Steps[Sandbox]:
    """Creates a sandbox and waits until it runs.

    With no time given, it is destroyed ``DEFAULT_MAX_LIFETIME_SECS`` after its creation: the program that would have
    destroyed it can be killed. After an error the sandbox is destroyed, one whose create had no answer included, which
    a label of this call finds.
    """
    if max_lifetime_secs is None and auto_stop_ttl_secs is None and not no_auto_stop:
        max_lifetime_secs = DEFAULT_MAX_LIFETIME_SECS

    boot_labels = {BOOT_ID_LABEL: secrets.token_hex(16)}
    all_labels = {} if labels is None else dict(labels)
    all_labels.update(boot_labels)
    create = partial(
        client.create_sandbox,
        image,
        size=size,
        env=env,
        name=name,
        labels=all_labels,
        arch=arch,
        cpu_features=cpu_features,
        extra_hosts=extra_hosts,
        max_lifetime_secs=max_lifetime_secs,
        auto_stop_ttl_secs=auto_stop_ttl_secs,
        no_auto_stop=no_auto_stop,
    )
    try:
        created: Sandbox = yield Call(create)
    except BaseException as error:
        if not isinstance(error, ClonaError) or not error.is_sandbox_not_created:
            yield Finish(_find_and_destroy(client, boot_labels, error), error)
        raise

    sandbox_id = created.sandbox_id
    try:
        return (
            yield from wait_running(
                client,
                sandbox_id,
                subject=f"sandbox {sandbox_id}",
                error_code="start_failed",
                deadline=time.monotonic() + START_TIMEOUT_SECS,
                poll_secs=_POLL_SECS,
            )
        )
    except BaseException as error:
        yield Finish(_destroy_or_note(client, sandbox_id, error), error)
        raise


def run_in_new_sandbox(
    client: AnyClient,
    command: str,
    image: str,
    *,
    size: str | None,
    env: Mapping[str, str] | None,
    timeout_secs: int | None,
    check: bool,
) -> Steps[ExecResult]:
    """Runs ``command`` in a sandbox made for it and destroyed after it."""
    check_command(command, timeout_secs)
    limit_secs = DEFAULT_EXEC_TIMEOUT_SECS if timeout_secs is None else timeout_secs
    max_lifetime_secs = limit_secs + _RUN_LIFETIME_MARGIN_SECS

    sandbox = yield from start_sandbox(client, image, size=size, env=env, max_lifetime_secs=max_lifetime_secs)
    sandbox_id = sandbox.sandbox_id
    try:
        result: ExecResult = yield Call(
            partial(client.exec_sandbox, sandbox_id, command, timeout_secs=timeout_secs, check=check)
        )
    except BaseException as error:
        yield Finish(_destroy_or_note(client, sandbox_id, error), error)
        raise

    try:
        yield Finish(_destroy(client, sandbox_id))
    except ClonaError as left:
        # The command ran: an error would lose its result.
        warnings.warn(
            f"sandbox {sandbox_id} was not destroyed ({left}): it ends {max_lifetime_secs} seconds after its creation",
            RuntimeWarning,
            # The line that called `clona.run`, above this generator, its driver and `run`.
            stacklevel=4,
        )
    return result


def _find_and_destroy(client: AnyClient, labels: dict[str, str], error: BaseException) -> Steps[None]:
    """Destroys the sandbox that ``labels`` find, which the create that ``error`` ended may have made."""
    note = (
        f"The outcome of the create is unknown: `list_sandboxes(live=True, labels={labels})` finds its sandbox, "
        "if it still runs or starts later."
    )
    error.add_note(note)
    deadline = time.monotonic() + _SEARCH_TIMEOUT_SECS
    try:
        for delay_secs in _SEARCH_DELAYS_SECS:
            if time.monotonic() >= deadline:
                return
            yield Pause(delay_secs)
            found: list[Sandbox] = []
            with contextlib.suppress(ClonaError):
                found = yield Call(partial(client.list_sandboxes, live=True, labels=labels))
            for sandbox in found:
                yield from _destroy_or_note(client, sandbox.sandbox_id, error)
            if found:
                return
    except BaseException as interrupt:
        # It ends the call in place of ``error``.
        interrupt.add_note(note)
        raise


def _destroy_or_note(client: AnyClient, sandbox_id: str, error: BaseException) -> Steps[None]:
    """Destroys the sandbox of a call that ``error`` ended, and notes on it one that is left."""
    if isinstance(error, ClonaError):
        # The refusal of a later request does not say that no sandbox was made.
        error.details["sandbox_created"] = True
    try:
        yield from _destroy(client, sandbox_id)
    except ClonaError as left:
        error.add_note(f"Sandbox {sandbox_id} was not destroyed ({left}): destroy it with `destroy_sandbox()`.")


def _destroy(client: AnyClient, sandbox_id: str) -> Steps[None]:
    """Destroys a sandbox, unless it is gone."""
    try:
        yield from call_with_retries(partial(client.destroy_sandbox, sandbox_id), _DESTROY_DELAYS_SECS)
    except NotFoundError:
        pass
    except BaseException as error:
        # An interrupt ends the call in place of its error or its result.
        error.add_note(f"Sandbox {sandbox_id} may still run: destroy it with `destroy_sandbox()`.")
        raise
