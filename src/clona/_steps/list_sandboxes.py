"""The list of sandboxes: its newest ones, or every live one, page after page."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from clona._operations.operation import Operation
from clona._steps.step import Steps
from clona._wire import Request
from clona.errors import TransportError
from clona.models import CpuArch, Sandbox, normalize_cpu_arch

_MAX_LIST_LIMIT = 500


def list_sandboxes(
    *,
    limit: int | None,
    labels: Mapping[str, str] | None,
    arch: CpuArch | None,
    live: bool,
) -> Steps[list[Sandbox]]:
    params: list[tuple[str, str]] = []
    if live:
        params.append(("live", "true"))
        limit = _MAX_LIST_LIMIT if limit is None else limit
    if limit is not None:
        params.append(("limit", str(limit)))
    if arch is not None:
        params.append(("arch", normalize_cpu_arch(arch)))
    if labels:
        for key, value in labels.items():
            params.append(("label", f"{key}={value}"))

    sandboxes: list[Sandbox] = []
    after = ""
    while True:
        page = [*params, ("after", after)] if after else params
        found, next_after = yield Operation(Request("GET", Request.query("/v1/sandboxes", page)), _read_page)
        sandboxes.extend(found)
        if not live or next_after is None:
            return sandboxes
        if not isinstance(next_after, str) or next_after <= after:
            raise TransportError("a page of the live sandboxes does not go past the one before", code="transport")
        after = next_after


def _read_page(data: Any) -> tuple[list[Sandbox], object]:
    """The sandboxes of a page, and the id after which the next one starts."""
    return Operation.read_list(data, "sandboxes", Sandbox.from_dict), data.get("next_after")
