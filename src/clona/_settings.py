"""Where a client sends its requests, with which key, and how long it waits."""

from __future__ import annotations

import ipaddress
import os
import re
from dataclasses import dataclass, field

from clona.errors import InvalidArgumentError, UnauthenticatedError

DEFAULT_ENDPOINT = "https://api.clonahq.com"
ENV_CLONA_API_KEY = "CLONA_API_KEY"
ENV_CLONA_ENDPOINT = "CLONA_ENDPOINT"
_ENV_CLONA_TOKEN = "CLONA_TOKEN"
_KEYS_PAGE = "https://clonahq.com/dashboard/api-keys"
_KEY = re.compile(r"[!-~]*")
# An endpoint every request path can follow: a host, then maybe a port and a path. No user, query or fragment.
_ENDPOINT = re.compile(
    r"https?://(?:\[(?P<ipv6>[0-9a-f:.]+(?:%[\w.-]+)?)\]|(?:[\w-]{1,63}\.)*[\w-]{1,63}\.?)(?::(?P<port>[0-9]{1,5}))?(?:/[!\"$->@-~]*)?",
    re.ASCII | re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class Settings:
    """The checked settings of one client. ``key_source`` names where its key was found: an argument or a variable."""

    endpoint: str
    api_key: str | None = field(repr=False)
    key_source: str | None
    timeout_secs: float
    traceparent: str | None

    @classmethod
    def from_arguments(
        cls,
        api_key: str | None,
        endpoint: str | None,
        timeout_secs: float,
        traceparent: str | None,
    ) -> Settings:
        """The arguments of a client, with the environment's key and endpoint in place of those that are None."""
        resolved_endpoint = endpoint
        if resolved_endpoint is None:
            resolved_endpoint = os.environ.get(ENV_CLONA_ENDPOINT) or DEFAULT_ENDPOINT

        cleaned = resolved_endpoint.strip().rstrip("/")
        if not cleaned:
            raise InvalidArgumentError("endpoint must not be empty", code="invalid_argument")
        if not cls._is_endpoint(cleaned):
            raise InvalidArgumentError(f"endpoint must be a URL such as {DEFAULT_ENDPOINT}", code="invalid_argument")

        if timeout_secs <= 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")

        resolved_key = api_key
        key_source = "api_key"
        if resolved_key is None:
            key_source = ENV_CLONA_API_KEY if os.environ.get(ENV_CLONA_API_KEY) else _ENV_CLONA_TOKEN
            resolved_key = os.environ.get(key_source, "")

        cleaned_key = resolved_key.strip()
        if "://" in cleaned_key:
            raise InvalidArgumentError("api_key holds a URL: pass the endpoint as endpoint=", code="invalid_argument")
        if _KEY.fullmatch(cleaned_key) is None:
            raise InvalidArgumentError(
                f"{key_source} holds a blank, a line break or a character that is not printable ASCII", code="invalid_argument"
            )

        return cls(
            endpoint=cleaned,
            api_key=cleaned_key or None,
            key_source=key_source if cleaned_key else None,
            timeout_secs=float(timeout_secs),
            traceparent=traceparent,
        )

    def check_api_key(self) -> None:
        """Raises the error that says where a key goes and where to get one, when there is none."""
        if self.api_key is None:
            raise UnauthenticatedError(
                f"no API key is set: give the api_key argument, or set {ENV_CLONA_API_KEY}. Create a key at {_KEYS_PAGE}",
                code="unauthenticated",
            )

    @staticmethod
    def _is_endpoint(url: str) -> bool:
        """Whether ``url`` has the form of ``_ENDPOINT``, with a valid address in its brackets and a valid port, if any."""
        parts = _ENDPOINT.fullmatch(url)
        if parts is None:
            return False
        if parts["ipv6"] is not None:
            try:
                ipaddress.IPv6Address(parts["ipv6"])
            except ValueError:
                return False
        port = parts["port"]
        return port is None or 1 <= int(port) <= 65535
