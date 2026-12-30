"""The two times a sandbox can be given: its auto-stop TTL and its maximum lifetime."""

from __future__ import annotations

from typing import Any

from clona.errors import InvalidArgumentError

MIN_AUTO_STOP_TTL_SECS = 60
MAX_AUTO_STOP_TTL_SECS = 2_592_000
MAX_EXTEND_HOURS = MAX_AUTO_STOP_TTL_SECS // 3_600
MIN_LIFETIME_SECS = 60
MAX_LIFETIME_SECS = 2_592_000


def set_auto_stop_ttl(body: dict[str, Any], auto_stop_ttl_secs: int | None, no_auto_stop: bool) -> None:
    """Writes ``auto_stop_ttl_secs`` into ``body``: the TTL, JSON ``null`` for ``no_auto_stop``, nothing for neither."""
    if no_auto_stop:
        if auto_stop_ttl_secs is not None:
            raise InvalidArgumentError(
                "pass either auto_stop_ttl_secs or no_auto_stop, not both",
                code="invalid_argument",
            )
        body["auto_stop_ttl_secs"] = None
        return
    _set_secs(body, "auto_stop_ttl_secs", auto_stop_ttl_secs, MIN_AUTO_STOP_TTL_SECS, MAX_AUTO_STOP_TTL_SECS)


def set_max_lifetime(body: dict[str, Any], max_lifetime_secs: int | None) -> None:
    """Writes ``max_lifetime_secs`` into ``body``, nothing for ``None``."""
    _set_secs(body, "max_lifetime_secs", max_lifetime_secs, MIN_LIFETIME_SECS, MAX_LIFETIME_SECS)


def _set_secs(body: dict[str, Any], field: str, secs: int | None, minimum: int, maximum: int) -> None:
    """Writes ``secs`` into ``body`` as ``field``, nothing for ``None``."""
    if secs is None:
        return
    if not isinstance(secs, int) or not minimum <= secs <= maximum:
        raise InvalidArgumentError(f"{field} must be an integer between {minimum} and {maximum}", code="invalid_argument")
    body[field] = secs
