"""The wait for a sandbox to run."""

from __future__ import annotations

import time
from functools import partial
from typing import TYPE_CHECKING

from clona._steps.step import AnyClient, Call, Pause, Steps, StopSignal
from clona.errors import ClonaError
from clona.errors import TimeoutError as ClonaTimeoutError

if TYPE_CHECKING:
    from clona.models import Sandbox

_ENDED_STATUSES = frozenset({"failed", "terminated", "suspended"})


def wait_running(
    client: AnyClient,
    sandbox_id: str,
    *,
    subject: str,
    error_code: str,
    deadline: float,
    poll_secs: float,
    known: Sandbox | None = None,
    stop: StopSignal | None = None,
) -> Steps[Sandbox]:
    """Reads the sandbox until it runs, and returns it as it was last read.

    ``known`` is what the caller read already. Raises, with ``subject`` as what did not start, once the sandbox has ended
    (``error_code``), ``stop`` is set, or the monotonic clock is past ``deadline``. A read that fails for a reason that
    can pass is done again: the last one is named when the time is up.
    """
    sandbox = known
    read_error: ClonaError | None = None
    while True:
        if sandbox is None:
            try:
                sandbox = yield Call(partial(client.get_sandbox, sandbox_id))
                read_error = None
            except ClonaError as error:
                if not error.is_transient:
                    raise
                read_error = error

        if sandbox is not None:
            if sandbox.status == "running":
                return sandbox
            if sandbox.status in _ENDED_STATUSES:
                reason = sandbox.failure_reason or "no reason given"
                raise ClonaError(f"{subject} did not start: it is {sandbox.status} ({reason})", code=error_code)

        left_secs = deadline - time.monotonic()
        if left_secs <= 0:
            reason = "" if read_error is None else f": the last read of its state failed ({read_error})"
            raise ClonaTimeoutError(
                f"timed out waiting for {subject} to run{reason}", code="timeout", retryable=True
            ) from read_error
        yield Pause(min(poll_secs, max(0.01, left_secs)), stop)
        if stop is not None and stop.is_set():
            raise ClonaError(f"the start of {subject} was stopped", code="internal")
        sandbox = None
