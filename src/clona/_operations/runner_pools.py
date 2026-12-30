"""GitHub Actions runner pools: their life and the snapshot they start from."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from clona._operations.operation import Operation
from clona._wire import Request
from clona.models import RunnerPool, normalize_vm_size, parse_bool_field


def list_runner_pools(*, repo: str | None) -> Operation[list[RunnerPool]]:
    params: list[tuple[str, str]] = []
    if repo is not None:
        params.append(("repo", repo))
    return Operation(Request("GET", Request.query("/v1/runner-pools", params)), RunnerPool.list_from_dict)


def create_runner_pool(
    pool_name: str,
    repo: str,
    labels: Sequence[str] | str,
    image: str,
    *,
    snapshot_id: str | None,
    max_concurrency: int | None,
    size: str | None,
    extra_hosts: Mapping[str, str] | None,
) -> Operation[RunnerPool]:
    labels_csv = labels if isinstance(labels, str) else ",".join(labels)
    body: dict[str, Any] = {
        "pool_name": pool_name,
        "repo": repo,
        "labels_csv": labels_csv,
        "image": image,
    }
    if snapshot_id is not None:
        body["snapshot_id"] = snapshot_id
    if max_concurrency is not None:
        body["max_concurrency"] = max_concurrency
    if size is not None:
        body["size"] = normalize_vm_size(size)
    if extra_hosts:
        body["extra_hosts"] = dict(extra_hosts)
    return Operation(Request("POST", "/v1/runner-pools", body), RunnerPool.from_answer)


def set_runner_pool_warm_snapshot(pool_name: str, snapshot_id: str) -> Operation[RunnerPool]:
    request = Request("POST", f"{_pool_path(pool_name)}/warm-snapshot", {"snapshot_id": snapshot_id})
    return Operation(request, RunnerPool.from_answer)


def clear_runner_pool_warm_snapshot(pool_name: str) -> Operation[RunnerPool]:
    return Operation(Request("DELETE", f"{_pool_path(pool_name)}/warm-snapshot"), RunnerPool.from_answer)


def delete_runner_pool(pool_name: str) -> Operation[bool]:
    return Operation(Request("DELETE", _pool_path(pool_name)), lambda data: parse_bool_field(data, "deleted"))


def _pool_path(pool_name: str) -> str:
    return f"/v1/runner-pools/{Request.segment(pool_name)}"
