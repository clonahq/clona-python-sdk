"""Typed error hierarchy mapped from Clona wire ``Envelope`` error codes."""

from __future__ import annotations


class ClonaError(Exception):
    """Base error raised for all Clona API and transport failures."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "internal",
        retryable: bool = False,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.retryable = retryable
        self.status_code = status_code

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(code={self.code!r}, message={self.message!r}, "
            f"retryable={self.retryable!r}, status_code={self.status_code!r})"
        )


class NotFoundError(ClonaError):
    """Resource does not exist or belongs to another tenant (cross-tenant equivalent)."""


class InvalidArgumentError(ClonaError):
    """Request failed schema, syntax, field, version, or body size validation."""


class UnauthenticatedError(ClonaError):
    """Caller identity or tenant header was missing or invalid."""


class PermissionDeniedError(ClonaError):
    """Caller is authenticated but not permitted to execute the operation."""


class ConflictError(ClonaError):
    """Concurrent update or state precondition conflict."""


class QuotaExceededError(ClonaError):
    """Tenant or project quota or rate limit exceeded."""


class TimeoutError(ClonaError):  # noqa: A001 - mirrors canonical wire code `timeout`
    """Operation exceeded its deadline."""


class UnavailableError(ClonaError):
    """The service is temporarily unavailable."""


class InternalError(ClonaError):
    """Unexpected server-side internal error."""


class TransportError(ClonaError):
    """Network, socket timeout, or malformed wire response error."""


_WIRE_CODE_TO_ERROR: dict[str, type[ClonaError]] = {
    "not_found": NotFoundError,
    "invalid_argument": InvalidArgumentError,
    "unsupported_version": InvalidArgumentError,
    "payload_too_large": InvalidArgumentError,
    "unauthenticated": UnauthenticatedError,
    "permission_denied": PermissionDeniedError,
    "conflict": ConflictError,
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
) -> ClonaError:
    """Maps a Clona wire ``ProtocolErrorCode`` string into a typed ``ClonaError``."""
    error_cls = _WIRE_CODE_TO_ERROR.get(code, ClonaError)
    return error_cls(
        message,
        code=code,
        retryable=retryable,
        status_code=status_code,
    )
