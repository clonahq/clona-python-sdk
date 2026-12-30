"""What a client sends to the Clona API and what comes back: a request, its response, and how an answer is read."""

from __future__ import annotations

import contextlib
import json
import math
import re
import secrets
import time
import urllib.parse
from collections.abc import Iterator, Mapping, Sequence
from contextvars import ContextVar
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, NoReturn

from clona.errors import InvalidArgumentError, TransportError
from clona.models import Envelope, WireError

TRACEPARENT_HEADER = "traceparent"
# The paths whose POST starts sandboxes, and those that name one.
_START_PATH = re.compile(r"/v1/(sandboxes|sandboxes/restore|(sandboxes|stacks)/[^/]+/fork)")
_SANDBOX_PATH = re.compile(r"/v1/sandboxes/(?P<sandbox_id>[^/?]+)")


def generate_traceparent() -> str:
    """Generates a valid W3C Trace Context ``traceparent`` header value."""
    trace_id = secrets.token_hex(16)
    span_id = secrets.token_hex(8)
    return f"00-{trace_id}-{span_id}-01"


_answer_deadline: ContextVar[float] = ContextVar("clona_answer_deadline", default=math.inf)


@contextlib.contextmanager
def answers_until(deadline: float) -> Iterator[None]:
    """No request sent inside the block waits for its answer past ``deadline``, of the monotonic clock.

    The synchronous client can pass it by the time of a name resolution, or of an answer that arrives in pieces.
    """
    token = _answer_deadline.set(min(deadline, _answer_deadline.get()))
    try:
        yield
    finally:
        _answer_deadline.reset(token)


def answer_secs_left() -> float | None:
    """The time before the deadline of ``answers_until``, or None outside such a block."""
    deadline = _answer_deadline.get()
    # A wait of 0 is no wait to a socket.
    return None if deadline == math.inf else max(0.01, deadline - time.monotonic())


class AnswerForm(Enum):
    """What an accepted request is answered with."""

    DATA = "data"  # an envelope, of which the ``data`` object is read
    JSON = "json"  # a JSON value with no envelope
    BYTES = "bytes"


@dataclass(frozen=True, slots=True)
class Request:
    """One request to the API.

    ``timeout_secs`` is how long to wait for its answer, the client's own time without it, and never less than
    ``min_timeout_secs``.
    """

    method: str
    path: str
    body: Mapping[str, Any] | None = field(default=None, repr=False)
    timeout_secs: float | None = None
    min_timeout_secs: float = 0.0
    accept: str = "application/json"
    has_key: bool = True

    @staticmethod
    def segment(value: str) -> str:
        """``value`` as one segment of a path."""
        return urllib.parse.quote(value, safe="")

    @staticmethod
    def query(path: str, params: Sequence[tuple[str, str]]) -> str:
        """``path`` with ``params`` as its query, if there are any."""
        if not params:
            return path
        return f"{path}?{urllib.parse.urlencode(params)}"

    @staticmethod
    def json_text(value: Mapping[str, Any], *, sort_keys: bool = False) -> str:
        """``value`` as JSON. Raises ``InvalidArgumentError`` for one that JSON cannot hold."""
        try:
            return json.dumps(value, sort_keys=sort_keys)
        except (TypeError, ValueError) as error:
            raise InvalidArgumentError(f"an argument cannot be sent as JSON: {error}", code="invalid_argument") from error

    def content(self) -> bytes | None:
        """The body as it is sent."""
        if self.body is None:
            return None
        return self.json_text(self.body).encode("utf-8")

    def headers(self, api_key: str | None, traceparent: str | None) -> dict[str, str]:
        """The headers of the request for a client that has ``api_key`` and ``traceparent``."""
        headers = {"Accept": self.accept, TRACEPARENT_HEADER: traceparent or generate_traceparent()}
        if self.body is not None:
            headers["Content-Type"] = "application/json"
        if self.has_key and api_key is not None:
            headers["Authorization"] = f"Bearer {api_key}"
        return headers

    def effective_timeout_secs(self, client_timeout_secs: float) -> float:
        """How long to wait for the answer, for a client that waits ``client_timeout_secs``. See ``answers_until``."""
        timeout_secs = max(client_timeout_secs if self.timeout_secs is None else self.timeout_secs, self.min_timeout_secs)
        left_secs = answer_secs_left()
        return timeout_secs if left_secs is None else min(timeout_secs, left_secs)

    def unsent_error(self, endpoint: str, reason: object) -> TransportError:
        """The error of a request that never left: the API did not run it."""
        return TransportError(
            f"request to {endpoint}{self.path} failed: {reason}",
            code="transport",
            retryable=True,
            details={"sandbox_created": False} if self._starts_sandbox() else None,
        )

    def unanswered_error(self, endpoint: str, cause: object, *, status_code: int | None = None) -> TransportError:
        """The error of a request sent and left without its whole answer: the API may have run it."""
        status = "" if status_code is None else f" (HTTP {status_code})"
        return TransportError(
            f"no complete answer from {endpoint}{self.path}{status}: {cause}{self._unanswered_hint()}",
            code="transport",
            status_code=status_code,
            retryable=True,
        )

    def _starts_sandbox(self) -> bool:
        return self.method == "POST" and _START_PATH.fullmatch(self.path) is not None

    def _unanswered_hint(self) -> str:
        """What an unanswered request may have left running, empty when it leaves nothing to look for."""
        if self._starts_sandbox():
            return ". A sandbox may exist: look for it with list_sandboxes()"
        if self.method == "DELETE" and self.path.startswith("/v1/stacks/"):
            return ". Sandboxes of the stack may still exist: look for them with list_sandboxes()"
        named = _SANDBOX_PATH.match(self.path)
        if named is None:
            return ""
        return f". Sandbox {named['sandbox_id']} may still exist: read its status with get_sandbox()"


@dataclass(frozen=True, slots=True)
class Response:
    """A whole answer of the API, to a request it accepted or refused."""

    status_code: int
    content: bytes = field(repr=False)

    def read(self, form: AnswerForm) -> Any:
        """What an accepted request, whose answer has ``form``, is answered with. Raises the error of a refused one."""
        if not 200 <= self.status_code < 300:
            self._raise_refusal()
        match form:
            case AnswerForm.BYTES:
                return self.content
            case AnswerForm.JSON:
                return self._json()
            case AnswerForm.DATA:
                return self._data()

    def _json(self) -> Any:
        try:
            return json.loads(self.content.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TransportError(
                f"invalid JSON response (HTTP {self.status_code})",
                code="transport",
                status_code=self.status_code,
            ) from exc

    def _data(self) -> Mapping[str, Any]:
        envelope = self._envelope()
        if envelope.status == "error":
            wire = envelope.error or WireError(code="internal", message="unknown error", retryable=False)
            raise wire.to_error()
        if not isinstance(envelope.data, Mapping):
            raise TransportError("envelope status=ok missing data object", code="transport")
        return envelope.data

    def _envelope(self) -> Envelope[Any]:
        raw = self._json()
        if not isinstance(raw, Mapping):
            raise TransportError("expected JSON envelope object", code="transport")
        version = raw.get("version")
        status = raw.get("status")
        if isinstance(version, bool) or not isinstance(version, int) or not isinstance(status, str):
            raise TransportError("malformed Clona envelope header", code="transport")
        err_raw = raw.get("error")
        wire_err = WireError.from_dict(err_raw) if isinstance(err_raw, Mapping) else None
        return Envelope(version=version, status=status, data=raw.get("data"), error=wire_err)

    def _raise_refusal(self) -> NoReturn:
        try:
            parsed = json.loads(self.content.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TransportError(
                f"HTTP {self.status_code} with non-JSON error body",
                code="transport",
                status_code=self.status_code,
            ) from exc

        if isinstance(parsed, Mapping) and isinstance(parsed.get("error"), Mapping):
            raise WireError.from_dict(parsed["error"]).to_error(status_code=self.status_code)
        raise TransportError(
            f"HTTP {self.status_code} error without Clona error envelope",
            code="transport",
            status_code=self.status_code,
        )
