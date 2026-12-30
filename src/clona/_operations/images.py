"""Guest images: their list and their registration."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from clona._operations.operation import Operation
from clona._wire import Request
from clona.errors import TransportError
from clona.models import CpuArch, Image, normalize_cpu_arch


def list_images(*, limit: int | None, arch: CpuArch | None) -> Operation[list[Image]]:
    params: list[tuple[str, str]] = []
    if limit is not None:
        params.append(("limit", str(limit)))
    if arch is not None:
        params.append(("arch", normalize_cpu_arch(arch)))
    return Operation.listing(Request("GET", Request.query("/v1/images", params)), "images", Image.from_dict)


def register_image(
    name: str,
    kernel_path: str,
    rootfs_path: str,
    *,
    arch: CpuArch | None,
    digest: str | None,
) -> Operation[Image]:
    body: dict[str, Any] = {
        "name": name,
        "kernel_path": kernel_path,
        "rootfs_path": rootfs_path,
    }
    if arch is not None:
        body["arch"] = normalize_cpu_arch(arch)
    if digest is not None:
        body["digest"] = digest
    return Operation(Request("POST", "/v1/images", body), _read_image)


def _read_image(data: Any) -> Image:
    inner = data.get("image")
    if not isinstance(inner, Mapping):
        raise TransportError("missing image object", code="transport")
    return Image.from_dict(inner)
