"""Whether the API answers."""

from __future__ import annotations

from typing import Any

from clona._operations.operation import Operation
from clona._wire import AnswerForm, Request
from clona.errors import TransportError


def healthz() -> Operation[dict[str, Any]]:
    return Operation(Request("GET", "/healthz", has_key=False), _read_health, AnswerForm.JSON)


def _read_health(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise TransportError("unexpected non-object /healthz response", code="transport")
    return payload
