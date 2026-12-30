"""Typed error hierarchy mapped from Clona wire ``Envelope`` error codes."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from clona.models import ExecResult

# How much of the end of each stream the message of a failed command holds.
_OUTPUT_END_CHARS = 1_000


class ClonaError(Exception):
    """Base error raised for all Clona API and transport failures.

    ``details`` holds what the API adds to an error, such as the ``snapshot_id`` of a snapshot still being made, and
    ``sandbox_created`` once the SDK knows it.
    """

    def __init__(
        self,
        message: str,
        *,
        code: str = "internal",
        retryable: bool = False,
        status_code: int | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable
        self.status_code = status_code
        self.details: dict[str, Any] = {} if details is None else dict(details)

    @property
    def is_transient(self) -> bool:
        """Whether the same request may pass later: ``retryable``, or a 429 or a 5xx other than 501 that the answer does not mark so."""
        if self.retryable or self.status_code is None:
            return self.retryable

        return self.status_code == 429 or (self.status_code >= 500 and self.status_code != 501)

    @property
    def is_sandbox_not_created(self) -> bool:
        """Whether the create, restore or fork that raised this made no sandbox, for certain.

        ``False`` says that one was made, or that nobody knows: the answer was lost, or does not tell. One may then run.
        ``clona.run`` and ``clona.sandbox`` destroy theirs before they raise, and a note on the error tells of one that may
        be left.
        """
        is_created = self.details.get("sandbox_created")
        if isinstance(is_created, bool):
            return not is_created

        if self.status_code is None:
            return isinstance(self, _REFUSALS)

        return 400 <= self.status_code < 500

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(code={self.code!r}, message={self.message!r}, "
            f"retryable={self.retryable!r}, status_code={self.status_code!r})"
        )


class NotFoundError(ClonaError):
    """Resource does not exist or belongs to another account."""


class InvalidArgumentError(ClonaError):
    """Request failed schema, syntax, field, version, or body size validation."""


class UnauthenticatedError(ClonaError):
    """The API key is missing or invalid."""


class PermissionDeniedError(ClonaError):
    """Caller is authenticated but not permitted to execute the operation."""


class ConflictError(ClonaError):
    """Concurrent update or state precondition conflict."""


class QuotaExceededError(ClonaError):
    """Quota or rate limit exceeded."""


class TimeoutError(ClonaError):  # noqa: A001 - mirrors canonical wire code `timeout`
    """Operation exceeded its deadline."""


class UnavailableError(ClonaError):
    """The service is temporarily unavailable."""


class InternalError(ClonaError):
    """Unexpected server-side internal error."""


class TransportError(ClonaError):
    """Network, socket timeout, or malformed wire response error."""


class CommandFailedError(ClonaError):
    """A command run with ``check=True`` failed: it ended with another exit code than 0, or at its time limit.

    ``result`` is what the command answered. The message holds the exit code and the end of both streams.
    """

    def __init__(self, result: ExecResult) -> None:
        lines = [f"the command failed with exit code {result.exit_code}"]
        if result.timed_out:
            lines = ["the command was ended at its time limit"]

        for name, output in (("stderr", result.stderr), ("stdout", result.stdout)):
            end = output.strip()[-_OUTPUT_END_CHARS:]
            if end:
                lines.append(f"{name}: {end}")

        super().__init__("\n".join(lines), code="command_failed")
        self.result = result

    def __reduce__(self) -> tuple[type[CommandFailedError], tuple[ExecResult], dict[str, Any]]:
        return type(self), (self.result,), self.__dict__


# The errors that refuse a request before anything is made.
_REFUSALS = (
    NotFoundError,
    InvalidArgumentError,
    UnauthenticatedError,
    PermissionDeniedError,
    ConflictError,
    QuotaExceededError,
)

_WIRE_CODE_TO_ERROR: dict[str, type[ClonaError]] = {
    "not_found": NotFoundError,
    "invalid_argument": InvalidArgumentError,
    "unsupported_version": InvalidArgumentError,
    "payload_too_large": InvalidArgumentError,
    "unauthenticated": UnauthenticatedError,
    "permission_denied": PermissionDeniedError,
    "conflict": ConflictError,
    "snapshot_changes_too_large": ConflictError,
    "quota_exceeded": QuotaExceededError,
    "timeout": TimeoutError,
    "unavailable": UnavailableError,
    "internal": InternalError,
}


def error_from_wire(
    code: str,
    message: str,
    *,
    retryable: bool = False,
    status_code: int | None = None,
    details: Mapping[str, Any] | None = None,
) -> ClonaError:
    """Maps a Clona wire ``ProtocolErrorCode`` string into a typed ``ClonaError``."""
    error_cls = _WIRE_CODE_TO_ERROR.get(code, ClonaError)
    return error_cls(
        message,
        code=code,
        retryable=retryable,
        status_code=status_code,
        details=details,
    )
