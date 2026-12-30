"""Named stacks: their list, their snapshots, their forks and their end."""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import Any

from clona._operations.lifetime import set_auto_stop_ttl, set_max_lifetime
from clona._operations.operation import Operation
from clona._wire import Request
from clona.errors import InvalidArgumentError
from clona.models import (
    StackDestroyResult,
    StackForkResult,
    StackSnapshot,
    StackSummary,
)


def list_stacks() -> Operation[list[StackSummary]]:
    return Operation.listing(Request("GET", "/v1/stacks"), "stacks", StackSummary.from_dict)


def snapshot_stack(stack: str, *, label: str | None, timeout_secs: float | None) -> Operation[StackSnapshot]:
    _check_timeout(timeout_secs)
    body: dict[str, Any] = {}
    if label is not None:
        body["label"] = label
    request = Request("POST", f"/v1/stacks/{Request.segment(stack)}/snapshot", body, timeout_secs=timeout_secs)
    return Operation(request, StackSnapshot.from_dict)


def fork_stack(
    source_stack: str,
    target_stack: str,
    *,
    snapshot: StackSnapshot | None,
    max_lifetime_secs: int | None,
    auto_stop_ttl_secs: int | None,
    no_auto_stop: bool,
    labels: Mapping[str, str] | None,
    timeout_secs: float | None,
) -> Operation[StackForkResult]:
    _check_timeout(timeout_secs)
    body: dict[str, Any] = {"target_stack": target_stack}
    if snapshot is not None:
        body["snapshots"] = [dataclasses.asdict(entry) for entry in snapshot.snapshots]
    set_max_lifetime(body, max_lifetime_secs)
    set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
    if labels:
        body["labels"] = dict(labels)
    request = Request("POST", f"/v1/stacks/{Request.segment(source_stack)}/fork", body, timeout_secs=timeout_secs)
    return Operation(request, StackForkResult.from_dict)


def destroy_stack(stack: str) -> Operation[StackDestroyResult]:
    return Operation(Request("DELETE", f"/v1/stacks/{Request.segment(stack)}"), StackDestroyResult.from_dict)


def _check_timeout(timeout_secs: float | None) -> None:
    if timeout_secs is not None and timeout_secs <= 0:
        raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")
