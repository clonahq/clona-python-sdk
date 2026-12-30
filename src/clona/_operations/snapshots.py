"""Snapshots: their list, one of them, and its end."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from clona._operations.operation import Operation
from clona._wire import Request
from clona.errors import ConflictError, InternalError, TransportError
from clona.models import CpuArch, Snapshot, normalize_cpu_arch, parse_bool_field


def list_snapshots(*, limit: int | None, arch: CpuArch | None) -> Operation[list[Snapshot]]:
    params: list[tuple[str, str]] = []
    if limit is not None:
        params.append(("limit", str(limit)))
    if arch is not None:
        params.append(("arch", normalize_cpu_arch(arch)))
    return Operation.listing(Request("GET", Request.query("/v1/snapshots", params)), "snapshots", Snapshot.from_dict)


def get_snapshot(snapshot_id: str) -> Operation[Snapshot]:
    def read(data: Any) -> Snapshot:
        inner = data.get("snapshot")
        save = data.get("save")
        if inner is None and isinstance(save, Mapping):
            details = {"error_code": "SNAPSHOT_IN_PROGRESS", "snapshot_id": snapshot_id, "save": dict(save)}
            if save.get("state") == "failed":
                details["error_code"] = "SNAPSHOT_FAILED"
                raise InternalError(str(save.get("reason") or "The snapshot failed."), details=details)
            raise ConflictError("The snapshot is still being made.", code="conflict", details=details)
        if not isinstance(inner, Mapping):
            raise TransportError("missing snapshot object", code="transport")
        return Snapshot.from_dict(inner)

    return Operation(Request("GET", f"/v1/snapshots/{Request.segment(snapshot_id)}"), read)


def delete_snapshot(snapshot_id: str) -> Operation[bool]:
    request = Request("DELETE", f"/v1/snapshots/{Request.segment(snapshot_id)}")
    return Operation(request, lambda data: parse_bool_field(data, "deleted"))
