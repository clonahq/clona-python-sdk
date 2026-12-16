"""Typed immutable response models for the Clona control-plane API."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Generic, TypeVar

from clona.errors import TransportError

T = TypeVar("T")


def _require_str(data: Mapping[str, Any], key: str) -> str:
    val = data.get(key)
    if not isinstance(val, str):
        raise TransportError(f"missing or invalid string field: {key}", code="transport")
    return val


def _optional_str(data: Mapping[str, Any], key: str) -> str | None:
    val = data.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        raise TransportError(f"invalid optional string field: {key}", code="transport")
    return val


def _require_int(data: Mapping[str, Any], key: str) -> int:
    val = data.get(key)
    if isinstance(val, bool) or not isinstance(val, int):
        raise TransportError(f"missing or invalid int field: {key}", code="transport")
    return val


def _optional_int(data: Mapping[str, Any], key: str) -> int | None:
    val = data.get(key)
    if val is None:
        return None
    if isinstance(val, bool) or not isinstance(val, int):
        raise TransportError(f"invalid optional int field: {key}", code="transport")
    return val


def _require_bool(data: Mapping[str, Any], key: str) -> bool:
    val = data.get(key)
    if not isinstance(val, bool):
        raise TransportError(f"missing or invalid bool field: {key}", code="transport")
    return val


def _require_mapping(data: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    val = data.get(key)
    if not isinstance(val, Mapping):
        raise TransportError(f"missing or invalid object field: {key}", code="transport")
    return val


def _require_list(data: Mapping[str, Any], key: str) -> list[Any]:
    val = data.get(key)
    if not isinstance(val, list):
        raise TransportError(f"missing or invalid list field: {key}", code="transport")
    return val


@dataclass(frozen=True, slots=True)
class WireError:
    """Serialized error body embedded in a Clona response envelope."""

    code: str
    message: str
    retryable: bool

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WireError:
        return cls(
            code=_require_str(data, "code"),
            message=_require_str(data, "message"),
            retryable=bool(data.get("retryable", False)),
        )


@dataclass(frozen=True, slots=True)
class Envelope(Generic[T]):
    """Versioned Clona wire envelope shared across REST, MCP, and CLI responses."""

    version: int
    status: str
    data: T | None = None
    error: WireError | None = None


def _optional_str_map(data: Mapping[str, Any], key: str) -> dict[str, str]:
    val = data.get(key)
    if val is None:
        return {}
    if not isinstance(val, Mapping):
        raise TransportError(f"invalid string map field: {key}", code="transport")
    out: dict[str, str] = {}
    for k, v in val.items():
        if not isinstance(k, str) or not isinstance(v, str):
            raise TransportError(f"invalid string map entry in {key}", code="transport")
        out[k] = v
    return out


VALID_VM_SIZES = frozenset({"s", "m", "l", "xl"})


@dataclass(frozen=True, slots=True)
class AutoResizePolicy:
    """Automatic vertical scaling policy attached to a sandbox."""

    enabled: bool
    max_size: str
    sustain_secs: int = 30
    cooldown_secs: int = 300
    cpu_threshold_pct: int = 85
    memory_threshold_pct: int = 85

    def to_dict(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "max_size": self.max_size.lower(),
            "sustain_secs": self.sustain_secs,
            "cooldown_secs": self.cooldown_secs,
            "cpu_threshold_pct": self.cpu_threshold_pct,
            "memory_threshold_pct": self.memory_threshold_pct,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> AutoResizePolicy:
        return cls(
            enabled=_require_bool(data, "enabled"),
            max_size=_require_str(data, "max_size"),
            sustain_secs=_optional_int(data, "sustain_secs") or 30,
            cooldown_secs=_optional_int(data, "cooldown_secs") or 300,
            cpu_threshold_pct=_optional_int(data, "cpu_threshold_pct") or 85,
            memory_threshold_pct=_optional_int(data, "memory_threshold_pct") or 85,
        )


@dataclass(frozen=True, slots=True)
class Sandbox:
    """Status and placement metadata for a sandbox."""

    sandbox_id: str
    tenant_id: str
    status: str
    host_id: str | None = None
    snapshot_id: str | None = None
    image: str | None = None
    vcpus: int | None = None
    memory_mib: int | None = None
    rss_mib: int | None = None
    stack: str | None = None
    service: str | None = None
    size: str | None = None
    auto_resize: AutoResizePolicy | None = None
    labels: dict[str, str] = field(default_factory=dict)
    boot_mode: str | None = None
    cold_start_reason: str | None = None
    failure_reason: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Sandbox:
        raw_ar = data.get("auto_resize")
        auto_resize = AutoResizePolicy.from_dict(raw_ar) if isinstance(raw_ar, Mapping) else None
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            tenant_id=_require_str(data, "tenant_id"),
            status=_require_str(data, "status"),
            host_id=_optional_str(data, "host_id"),
            snapshot_id=_optional_str(data, "snapshot_id"),
            image=_optional_str(data, "image"),
            vcpus=_optional_int(data, "vcpus"),
            memory_mib=_optional_int(data, "memory_mib"),
            rss_mib=_optional_int(data, "rss_mib"),
            stack=_optional_str(data, "stack"),
            service=_optional_str(data, "service"),
            size=_optional_str(data, "size"),
            auto_resize=auto_resize,
            labels=_optional_str_map(data, "labels"),
            boot_mode=_optional_str(data, "boot_mode"),
            cold_start_reason=_optional_str(data, "cold_start_reason"),
            failure_reason=_optional_str(data, "failure_reason"),
        )


@dataclass(frozen=True, slots=True)
class ResizeResult:
    """Outcome of a live vertical resize request (``POST /v1/sandboxes/{id}/resize``)."""

    sandbox_id: str
    current_size: str
    vcpus: int
    memory_mib: int
    status: str
    previous_size: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ResizeResult:
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            previous_size=_optional_str(data, "previous_size"),
            current_size=_require_str(data, "current_size"),
            vcpus=_require_int(data, "vcpus"),
            memory_mib=_require_int(data, "memory_mib"),
            status=_require_str(data, "status"),
        )


@dataclass(frozen=True, slots=True)
class SandboxEvent:
    """Tenant-scoped operational or billing lifecycle event (``GET /v1/events``)."""

    event_id: str
    tenant_id: str
    sandbox_id: str
    kind: str
    payload: dict[str, Any]
    created_at_unix_secs: int

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SandboxEvent:
        raw_payload = data.get("payload")
        payload = dict(raw_payload) if isinstance(raw_payload, Mapping) else {}
        return cls(
            event_id=_require_str(data, "event_id"),
            tenant_id=_require_str(data, "tenant_id"),
            sandbox_id=_require_str(data, "sandbox_id"),
            kind=_require_str(data, "kind"),
            payload=payload,
            created_at_unix_secs=_require_int(data, "created_at_unix_secs"),
        )


@dataclass(frozen=True, slots=True)
class NetworkPolicyRule:
    """Label-selector egress network policy rule (``/v1/policies/network``)."""

    policy_id: str
    name: str
    selector: dict[str, str]
    egress_allow: tuple[str, ...]
    egress_deny: tuple[str, ...]
    allow_default_egress: bool = True

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> NetworkPolicyRule:
        allow_raw = data.get("egress_allow") or []
        deny_raw = data.get("egress_deny") or []
        if not isinstance(allow_raw, list) or not isinstance(deny_raw, list):
            raise TransportError("invalid egress policy lists", code="transport")
        allow_default = data.get("allow_default_egress", True)
        if not isinstance(allow_default, bool):
            raise TransportError("invalid allow_default_egress bool", code="transport")
        return cls(
            policy_id=_require_str(data, "policy_id"),
            name=_require_str(data, "name"),
            selector=_optional_str_map(data, "selector"),
            egress_allow=tuple(str(item) for item in allow_raw),
            egress_deny=tuple(str(item) for item in deny_raw),
            allow_default_egress=allow_default,
        )


@dataclass(frozen=True, slots=True)
class SecretBindingRule:
    """Label-selector encrypted secret binding metadata (``/v1/policies/secrets``).

    Never contains plaintext or ciphertext secret values.
    """

    binding_id: str
    name: str
    selector: dict[str, str]
    env_key: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SecretBindingRule:
        return cls(
            binding_id=_require_str(data, "binding_id"),
            name=_require_str(data, "name"),
            selector=_optional_str_map(data, "selector"),
            env_key=_require_str(data, "env_key"),
        )


@dataclass(frozen=True, slots=True)
class ExecResult:
    """Captured result of executing one command inside a sandbox."""

    sandbox_id: str
    exit_code: int
    stdout: str
    stderr: str
    duration_ms: int

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ExecResult:
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            exit_code=_require_int(data, "exit_code"),
            stdout=_require_str(data, "stdout"),
            stderr=_require_str(data, "stderr"),
            duration_ms=_require_int(data, "duration_ms"),
        )


@dataclass(frozen=True, slots=True)
class Snapshot:
    """Metadata summary for a durable sandbox snapshot."""

    snapshot_id: str
    tenant_id: str
    source_sandbox_id: str
    created_at_secs: int
    label: str | None = None
    image: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Snapshot:
        source_sbx = _optional_str(data, "source_sandbox_id") or _require_str(data, "sandbox_id")
        return cls(
            snapshot_id=_require_str(data, "snapshot_id"),
            tenant_id=_require_str(data, "tenant_id"),
            source_sandbox_id=source_sbx,
            created_at_secs=_require_int(data, "created_at_secs"),
            label=_optional_str(data, "label"),
            image=_optional_str(data, "image"),
        )


@dataclass(frozen=True, slots=True)
class ForkResult:
    """Result of forking one or more sandboxes from a parent sandbox."""

    parent_sandbox_id: str
    snapshot_id: str
    sandboxes: tuple[Sandbox, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ForkResult:
        raw_sandboxes = _require_list(data, "sandboxes")
        return cls(
            parent_sandbox_id=_require_str(data, "parent_sandbox_id"),
            snapshot_id=_require_str(data, "snapshot_id"),
            sandboxes=tuple(Sandbox.from_dict(item) for item in raw_sandboxes),
        )


@dataclass(frozen=True, slots=True)
class Image:
    """Registered guest kernel and rootfs image catalog entry."""

    name: str
    kernel_path: str
    rootfs_path: str
    created_at_secs: int
    digest: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Image:
        return cls(
            name=_require_str(data, "name"),
            kernel_path=_require_str(data, "kernel_path"),
            rootfs_path=_require_str(data, "rootfs_path"),
            created_at_secs=_require_int(data, "created_at_secs"),
            digest=_optional_str(data, "digest"),
        )


@dataclass(frozen=True, slots=True)
class StackService:
    """One service member belonging to a named stack."""

    service: str
    sandbox_id: str
    status: str
    image: str
    host_id: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackService:
        return cls(
            service=_require_str(data, "service"),
            sandbox_id=_require_str(data, "sandbox_id"),
            status=_require_str(data, "status"),
            image=_require_str(data, "image"),
            host_id=_optional_str(data, "host_id"),
        )


@dataclass(frozen=True, slots=True)
class StackSummary:
    """Active named stack and its member services."""

    stack: str
    services: tuple[StackService, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackSummary:
        raw_services = _require_list(data, "services")
        return cls(
            stack=_require_str(data, "stack"),
            services=tuple(StackService.from_dict(item) for item in raw_services),
        )


@dataclass(frozen=True, slots=True)
class StackSnapshotEntry:
    """One service snapshot inside a whole-stack snapshot manifest."""

    service: str
    sandbox_id: str
    snapshot_id: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackSnapshotEntry:
        return cls(
            service=_require_str(data, "service"),
            sandbox_id=_require_str(data, "sandbox_id"),
            snapshot_id=_require_str(data, "snapshot_id"),
        )


@dataclass(frozen=True, slots=True)
class StackSnapshot:
    """Result of snapshotting every active service in a named stack."""

    stack: str
    snapshots: tuple[StackSnapshotEntry, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackSnapshot:
        raw_snaps = _require_list(data, "snapshots")
        return cls(
            stack=_require_str(data, "stack"),
            snapshots=tuple(StackSnapshotEntry.from_dict(item) for item in raw_snaps),
        )


@dataclass(frozen=True, slots=True)
class StackForkService:
    """One forked service entry returned by whole-stack fork."""

    service: str
    source_sandbox_id: str
    snapshot_id: str
    forked_sandbox_id: str
    status: str
    host_id: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackForkService:
        return cls(
            service=_require_str(data, "service"),
            source_sandbox_id=_require_str(data, "source_sandbox_id"),
            snapshot_id=_require_str(data, "snapshot_id"),
            forked_sandbox_id=_require_str(data, "forked_sandbox_id"),
            status=_require_str(data, "status"),
            host_id=_optional_str(data, "host_id"),
        )


@dataclass(frozen=True, slots=True)
class StackForkResult:
    """Result of forking a source stack into a new isolated target stack."""

    source_stack: str
    target_stack: str
    services: tuple[StackForkService, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackForkResult:
        raw_services = _require_list(data, "services")
        return cls(
            source_stack=_require_str(data, "source_stack"),
            target_stack=_require_str(data, "target_stack"),
            services=tuple(StackForkService.from_dict(item) for item in raw_services),
        )


@dataclass(frozen=True, slots=True)
class StackDestroyResult:
    """Result of destroying a named stack and its member sandboxes."""

    stack: str
    destroyed_sandbox_ids: tuple[str, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackDestroyResult:
        raw_ids = _require_list(data, "destroyed_sandbox_ids")
        ids = tuple(str(item) for item in raw_ids)
        return cls(stack=_require_str(data, "stack"), destroyed_sandbox_ids=ids)


@dataclass(frozen=True, slots=True)
class RunnerPool:
    """Configuration summary for a GitHub Actions JIT runner pool."""

    pool_name: str
    tenant_id: str
    repo: str
    labels: tuple[str, ...]
    image: str
    max_concurrency: int
    snapshot_id: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> RunnerPool:
        raw_labels = _require_list(data, "labels")
        return cls(
            pool_name=_require_str(data, "pool_name"),
            tenant_id=_require_str(data, "tenant_id"),
            repo=_require_str(data, "repo"),
            labels=tuple(str(item) for item in raw_labels),
            image=_require_str(data, "image"),
            max_concurrency=_require_int(data, "max_concurrency"),
            snapshot_id=_optional_str(data, "snapshot_id"),
        )


@dataclass(frozen=True, slots=True)
class McpTool:
    """Descriptor returned by MCP ``tools/list``."""

    name: str
    description: str
    input_schema: dict[str, Any]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> McpTool:
        raw_schema = _require_mapping(data, "inputSchema")
        return cls(
            name=_require_str(data, "name"),
            description=_require_str(data, "description"),
            input_schema=dict(raw_schema),
        )


def parse_bool_field(data: Mapping[str, Any], key: str) -> bool:
    """Extracts a required boolean field from a wire response object."""
    return _require_bool(data, key)
