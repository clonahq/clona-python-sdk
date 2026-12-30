"""The commands by which a file goes into a sandbox and out of it."""

from __future__ import annotations

import dataclasses
import math
import time
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Any

from clona._steps.retry import call_with_retries
from clona._steps.step import AnyClient, Steps
from clona.errors import ClonaError, InvalidArgumentError
from clona.errors import TimeoutError as ClonaTimeoutError

if TYPE_CHECKING:
    from clona.models import ExecResult

_EXEC_TIMEOUT_SECS = 120
_CLEANUP_TIMEOUT_SECS = 10


@dataclass(frozen=True, slots=True)
class FileCommands:
    """Runs commands that can run twice in one sandbox. ``act`` and ``error_code`` say which act on a file one failed.

    None runs past ``deadline``, of the monotonic clock.
    """

    client: AnyClient
    sandbox_id: str
    act: str
    error_code: str
    retry_delays_secs: tuple[float, ...]
    deadline: float

    @staticmethod
    def deadline_in(timeout_secs: float | None) -> float:
        """The deadline of a copy that begins now and may take ``timeout_secs``, or any time when it is None."""
        if timeout_secs is None:
            return math.inf
        # Not `<= 0`, which is false for a NaN.
        if not timeout_secs > 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")
        return time.monotonic() + timeout_secs

    def run(self, command: str) -> Steps[str]:
        """Runs ``command``, and again after an error that can pass. Returns its output, and raises unless it succeeds."""
        if time.monotonic() >= self.deadline:
            raise ClonaTimeoutError(f"the time to {self.act} the file is over", code="timeout", retryable=True)

        result: ExecResult = yield from call_with_retries(partial(self._send, command), self.retry_delays_secs, self.deadline)
        if result.has_failed:
            reason = "timed out" if result.timed_out else f"exit {result.exit_code}"
            raise ClonaError(
                f"the sandbox could not {self.act} the file ({reason}): {result.stderr.strip()}",
                code=self.error_code,
            )
        return result.stdout

    def _send(self, command: str) -> Any:
        """One try of ``command``, which the sandbox ends in the time that is left."""
        left_secs = min(_EXEC_TIMEOUT_SECS, self.deadline - time.monotonic())
        return self.client.exec_sandbox(self.sandbox_id, command, timeout_secs=max(1, math.ceil(left_secs)))

    def clean(self, command: str, files: str, error: BaseException | None = None) -> Steps[None]:
        """Runs ``command``, which removes ``files``, those that the copy has made for itself.

        A copy with a deadline gives it a short time of its own. When it fails, ``error``, which ended the copy, has a note.
        """
        commands = self
        if self.deadline != math.inf:
            commands = dataclasses.replace(self, deadline=time.monotonic() + _CLEANUP_TIMEOUT_SECS)
        try:
            yield from commands.run(command)
        except ClonaError as left:
            if error is not None:
                error.add_note(f"The sandbox may still have the temporary files {files} ({left}).")
