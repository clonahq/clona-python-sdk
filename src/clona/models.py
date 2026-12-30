"""Typed immutable response models for the Clona API."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Generic, Literal, TypeVar

from clona.errors import (
    ClonaError,
    InvalidArgumentError,
    TransportError,
    error_from_wire,
)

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


def _require_float(data: Mapping[str, Any], key: str) -> float:
    val = data.get(key)
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        raise TransportError(f"missing or invalid float field: {key}", code="transport")
    return float(val)


def _optional_bool(data: Mapping[str, Any], key: str) -> bool | None:
    val = data.get(key)
    if val is None:
        return None

    if not isinstance(val, bool):
        raise TransportError(f"invalid optional bool field: {key}", code="transport")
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


def parse_object_list(data: Mapping[str, Any], key: str) -> list[Mapping[str, Any]]:
    """Extracts a required list of objects from a wire response object."""
    val = _require_list(data, key)
    if not all(isinstance(item, Mapping) for item in val):
        raise TransportError(f"invalid entry in list field: {key}", code="transport")
    return val


@dataclass(frozen=True, slots=True)
class WireError:
    """Serialized error body embedded in a Clona response envelope."""

    code: str
    message: str
    retryable: bool
    details: Mapping[str, Any] | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> WireError:
        details = data.get("details")
        return cls(
            code=_require_str(data, "code"),
            message=_require_str(data, "message"),
            retryable=bool(data.get("retryable", False)),
            details=details if isinstance(details, Mapping) else None,
        )

    def to_error(self, *, status_code: int | None = None) -> ClonaError:
        """The exception that this error is raised as."""
        return error_from_wire(
            self.code, self.message, retryable=self.retryable, status_code=status_code, details=self.details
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


def _optional_str_tuple(data: Mapping[str, Any], key: str) -> tuple[str, ...]:
    if data.get(key) is None:
        return ()
    val = _require_list(data, key)
    if not all(isinstance(item, str) for item in val):
        raise TransportError(f"invalid entry in string list field: {key}", code="transport")
    return tuple(val)


def check_cpu_features(raw: Any, *, field_name: str = "cpu_features") -> tuple[str, ...]:
    """Checks a list of CPU feature names; the API decides which names an architecture has."""
    is_list = isinstance(raw, Sequence) and not isinstance(raw, (str, bytes, bytearray))
    if not is_list or not all(isinstance(name, str) for name in raw):
        raise InvalidArgumentError(
            f"invalid {field_name} {raw!r}; expected a list of names",
            code="invalid_argument",
        )
    return tuple(raw)


VM_SIZE_ORDER: tuple[str, ...] = (
    "s",
    "m",
    "l",
    "xl",
    "s-hm",
    "m-hm",
    "l-hm",
    "xl-hm",
    "s-hc",
    "m-hc",
    "l-hc",
    "xl-hc",
)

VALID_VM_SIZES = frozenset(VM_SIZE_ORDER)

CanonicalCpuArch = Literal["x86_64", "aarch64"]
CpuArch = Literal["x86_64", "aarch64", "amd64", "arm64"]

CANONICAL_CPU_ARCHES: tuple[CanonicalCpuArch, ...] = ("x86_64", "aarch64")

_CPU_ARCH_ALIASES: dict[str, CanonicalCpuArch] = {
    "x86_64": "x86_64",
    "amd64": "x86_64",
    "aarch64": "aarch64",
    "arm64": "aarch64",
}


def normalize_cpu_arch(arch: str, *, field_name: str = "arch") -> CanonicalCpuArch:
    """Normalizes and validates a CPU architecture token to ``x86_64`` or ``aarch64``."""
    if not isinstance(arch, str):
        raise InvalidArgumentError(
            f"invalid {field_name} {arch!r}; expected one of x86_64, aarch64, amd64, arm64",
            code="invalid_argument",
        )

    cleaned = arch.strip().lower()
    canonical = _CPU_ARCH_ALIASES.get(cleaned)

    if canonical is None:
        raise InvalidArgumentError(
            f"invalid {field_name} {arch!r}; expected one of x86_64, aarch64, amd64, arm64",
            code="invalid_argument",
        )

    return canonical


def internal_host(service: str, stack: str) -> str:
    """The private DNS hostname of ``service`` in ``stack``."""
    return f"{service}.{stack}.internal"


def normalize_vm_size(size: str, *, field_name: str = "size") -> str:
    """Normalizes and validates a canonical VM size token against ``VALID_VM_SIZES``."""
    cleaned = size.strip().lower()
    if cleaned not in VALID_VM_SIZES:
        expected = ", ".join(VM_SIZE_ORDER)
        raise InvalidArgumentError(
            f"invalid {field_name} {size!r}; expected one of {expected}",
            code="invalid_argument",
        )
    return cleaned


@dataclass(frozen=True, slots=True)
class AutoResizePolicy:
    """Auto-resize policy of a sandbox. Auto-resize is not available yet: a sandbox keeps its size, even with ``enabled``."""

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
class StopFailure:
    """A stop that could not save its sandbox, which keeps running. Only ``get_sandbox`` reports it, for
    a limited time.

    ``at_secs`` is the time of the last failure for the code ``save_failed``, and of the first refusal in a row for any
    other code.
    """

    code: str
    at_secs: int

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StopFailure:
        return cls(code=_require_str(data, "code"), at_secs=_require_int(data, "at_secs"))


@dataclass(frozen=True, slots=True)
class Sandbox:
    """Status and placement metadata for a sandbox."""

    sandbox_id: str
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
    auto_stop_ttl_secs: int | None = None
    auto_stop_at_secs: int | None = None
    auto_stop_remaining_secs: int | None = None
    stop_snapshot_id: str | None = None
    arch: str | None = None
    last_stop_failure: StopFailure | None = None
    cpu_features: tuple[str, ...] = ()
    expires_at_secs: int | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Sandbox:
        raw_ar = data.get("auto_resize")
        auto_resize = AutoResizePolicy.from_dict(raw_ar) if isinstance(raw_ar, Mapping) else None
        failure = data.get("last_stop_failure")
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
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
            auto_stop_ttl_secs=_optional_int(data, "auto_stop_ttl_secs"),
            auto_stop_at_secs=_optional_int(data, "auto_stop_at_secs"),
            auto_stop_remaining_secs=_optional_int(data, "auto_stop_remaining_secs"),
            stop_snapshot_id=_optional_str(data, "stop_snapshot_id"),
            arch=_optional_str(data, "arch"),
            last_stop_failure=(
                StopFailure.from_dict(failure) if isinstance(failure, Mapping) else None
            ),
            cpu_features=_optional_str_tuple(data, "cpu_features"),
            expires_at_secs=_optional_int(data, "expires_at_secs"),
        )


@dataclass(frozen=True, slots=True)
class StopResult:
    """Outcome of stopping a sandbox to a resumable snapshot (``POST /v1/sandboxes/{id}/stop``)."""

    sandbox_id: str
    status: str
    stop_snapshot_id: str | None = None
    auto_stop_ttl_secs: int | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StopResult:
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            status=_require_str(data, "status"),
            stop_snapshot_id=_optional_str(data, "stop_snapshot_id"),
            auto_stop_ttl_secs=_optional_int(data, "auto_stop_ttl_secs"),
        )


@dataclass(frozen=True, slots=True)
class ResumeResult:
    """Outcome of resuming a sandbox in place (``POST /v1/sandboxes/{id}/resume``)."""

    sandbox_id: str
    status: str
    paused: bool
    host_id: str | None = None
    stop_snapshot_id: str | None = None
    auto_stop_ttl_secs: int | None = None
    auto_stop_at_secs: int | None = None
    auto_stop_remaining_secs: int | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ResumeResult:
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            status=_require_str(data, "status"),
            paused=_require_bool(data, "paused"),
            host_id=_optional_str(data, "host_id"),
            stop_snapshot_id=_optional_str(data, "stop_snapshot_id"),
            auto_stop_ttl_secs=_optional_int(data, "auto_stop_ttl_secs"),
            auto_stop_at_secs=_optional_int(data, "auto_stop_at_secs"),
            auto_stop_remaining_secs=_optional_int(data, "auto_stop_remaining_secs"),
        )


@dataclass(frozen=True, slots=True)
class ExtendResult:
    """Auto-stop deadline of a sandbox after ``PATCH /v1/sandboxes/{id}``."""

    sandbox_id: str
    status: str
    auto_stop_ttl_secs: int | None = None
    auto_stop_at_secs: int | None = None
    auto_stop_remaining_secs: int | None = None
    expires_at_secs: int | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ExtendResult:
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            status=_require_str(data, "status"),
            auto_stop_ttl_secs=_optional_int(data, "auto_stop_ttl_secs"),
            auto_stop_at_secs=_optional_int(data, "auto_stop_at_secs"),
            auto_stop_remaining_secs=_optional_int(data, "auto_stop_remaining_secs"),
            expires_at_secs=_optional_int(data, "expires_at_secs"),
        )


@dataclass(frozen=True, slots=True)
class ResizeResult:
    """Outcome of a resize request (``POST /v1/sandboxes/{id}/resize``).

    ``status`` is ``applied``, ``deferred`` (the host has no room for the memory now) or ``capped`` (above the
    ``max_size`` of the sandbox's own auto-resize policy). With the last two the sandbox keeps its size.
    """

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
    """Operational or billing lifecycle event (``GET /v1/events``)."""

    event_id: str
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
    """Captured result of executing one command inside a sandbox.

    ``timed_out`` is ``True`` when the command was ended because the ``timeout_secs`` of its ``exec`` passed. A request
    that gets no answer in time raises an error instead.

    ``stdout_truncated`` and ``stderr_truncated`` are ``True`` when that stream passed the size limit and part of it was
    dropped. The string then holds the beginning of the output, a marker line and a later part, which is not always the
    end, so do not parse it as whole. To read all of it, write the output to a file and read it in parts, or copy it out,
    while the sandbox exists. An API that does not send these fields leaves them ``False``, for a cut stream too.
    """

    sandbox_id: str
    exit_code: int
    stdout: str
    stderr: str
    duration_ms: int
    detached: bool = False
    pid: int | None = None
    log_path: str | None = None
    timed_out: bool = False
    stdout_truncated: bool = False
    stderr_truncated: bool = False

    @property
    def has_failed(self) -> bool:
        """Whether the command ended with another exit code than ``0``, or at its time limit."""
        return self.exit_code != 0 or self.timed_out

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ExecResult:
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            exit_code=_require_int(data, "exit_code"),
            stdout=_require_str(data, "stdout"),
            stderr=_require_str(data, "stderr"),
            duration_ms=_require_int(data, "duration_ms"),
            detached=_optional_bool(data, "detached") or False,
            pid=_optional_int(data, "pid"),
            log_path=_optional_str(data, "log_path"),
            timed_out=_optional_bool(data, "timed_out") or False,
            stdout_truncated=_optional_bool(data, "stdout_truncated") or False,
            stderr_truncated=_optional_bool(data, "stderr_truncated") or False,
        )


@dataclass(frozen=True, slots=True)
class SandboxProcess:
    """One live process running inside a sandbox."""

    pid: int
    ppid: int
    user: str
    state: str
    cpu_percent: float
    cpu_time_ms: int
    memory_rss_kib: int
    memory_percent: float
    started_at_secs: int
    command: str

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> SandboxProcess:
        return cls(
            pid=_require_int(data, "pid"),
            ppid=_require_int(data, "ppid"),
            user=_require_str(data, "user"),
            state=_require_str(data, "state"),
            cpu_percent=_require_float(data, "cpu_percent"),
            cpu_time_ms=_require_int(data, "cpu_time_ms"),
            memory_rss_kib=_require_int(data, "memory_rss_kib"),
            memory_percent=_require_float(data, "memory_percent"),
            started_at_secs=_require_int(data, "started_at_secs"),
            command=_require_str(data, "command"),
        )


@dataclass(frozen=True, slots=True)
class ProcessListResult:
    """Live process snapshot for a running sandbox."""

    sandbox_id: str
    total_memory_kib: int
    uptime_secs: int
    processes: tuple[SandboxProcess, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ProcessListResult:
        return cls(
            sandbox_id=_require_str(data, "sandbox_id"),
            total_memory_kib=_require_int(data, "total_memory_kib"),
            uptime_secs=_require_int(data, "uptime_secs"),
            processes=tuple(SandboxProcess.from_dict(item) for item in parse_object_list(data, "processes")),
        )


@dataclass(frozen=True, slots=True)
class Snapshot:
    """Metadata summary for a sandbox snapshot."""

    snapshot_id: str
    source_sandbox_id: str
    created_at_secs: int
    label: str | None = None
    image: str | None = None
    size: str | None = None
    arch: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Snapshot:
        source_sbx = _optional_str(data, "source_sandbox_id") or _require_str(data, "sandbox_id")
        return cls(
            snapshot_id=_require_str(data, "snapshot_id"),
            source_sandbox_id=source_sbx,
            created_at_secs=_require_int(data, "created_at_secs"),
            label=_optional_str(data, "label"),
            image=_optional_str(data, "image"),
            size=_optional_str(data, "size"),
            arch=_optional_str(data, "arch"),
        )


@dataclass(frozen=True, slots=True)
class ForkResult:
    """Result of forking one or more sandboxes from a parent sandbox."""

    parent_sandbox_id: str
    snapshot_id: str
    sandboxes: tuple[Sandbox, ...]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> ForkResult:
        return cls(
            parent_sandbox_id=_require_str(data, "parent_sandbox_id"),
            snapshot_id=_require_str(data, "snapshot_id"),
            sandboxes=tuple(Sandbox.from_dict(item) for item in parse_object_list(data, "sandboxes")),
        )


@dataclass(frozen=True, slots=True)
class Image:
    """Registered guest kernel and rootfs image catalog entry."""

    name: str
    kernel_path: str
    rootfs_path: str
    created_at_secs: int
    digest: str | None = None
    arch: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Image:
        return cls(
            name=_require_str(data, "name"),
            kernel_path=_require_str(data, "kernel_path"),
            rootfs_path=_require_str(data, "rootfs_path"),
            created_at_secs=_require_int(data, "created_at_secs"),
            digest=_optional_str(data, "digest"),
            arch=_optional_str(data, "arch"),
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
        return cls(
            stack=_require_str(data, "stack"),
            services=tuple(StackService.from_dict(item) for item in parse_object_list(data, "services")),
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
        return cls(
            stack=_require_str(data, "stack"),
            snapshots=tuple(StackSnapshotEntry.from_dict(item) for item in parse_object_list(data, "snapshots")),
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

    def service_host(self, service: str) -> str:
        """Returns the private DNS hostname ``<service>.<target_stack>.internal``."""
        return internal_host(service, self.target_stack)

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> StackForkResult:
        return cls(
            source_stack=_require_str(data, "source_stack"),
            target_stack=_require_str(data, "target_stack"),
            services=tuple(StackForkService.from_dict(item) for item in parse_object_list(data, "services")),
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
    repo: str
    labels: tuple[str, ...]
    image: str
    max_concurrency: int
    snapshot_id: str | None = None
    size: str | None = None
    vcpus: int | None = None
    memory_mib: int | None = None
    #: From ``list_runner_pools``: why the pool can start no runner from its snapshot.
    not_starting_reason: str | None = None
    #: From ``list_runner_pools``: how many GitHub jobs wait for a runner of the pool, None when it is not known.
    jobs_waiting: int | None = None
    #: From ``list_runner_pools``: why the oldest of them waits, such as ``slots_full``.
    waiting_reason: str | None = None

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> RunnerPool:
        raw_labels = _require_list(data, "labels")
        return cls(
            pool_name=_require_str(data, "pool_name"),
            repo=_require_str(data, "repo"),
            labels=tuple(str(item) for item in raw_labels),
            image=_require_str(data, "image"),
            max_concurrency=_require_int(data, "max_concurrency"),
            snapshot_id=_optional_str(data, "snapshot_id"),
            size=_optional_str(data, "size"),
            vcpus=_optional_int(data, "vcpus"),
            memory_mib=_optional_int(data, "memory_mib"),
            not_starting_reason=_optional_str(data, "not_starting_reason"),
            jobs_waiting=_optional_int(data, "jobs_waiting"),
            waiting_reason=_optional_str(data, "waiting_reason"),
        )

    @classmethod
    def from_answer(cls, data: Mapping[str, Any]) -> RunnerPool:
        """The pool in the answer of a call that writes one."""
        return cls.from_dict(_require_mapping(data, "pool"))

    @classmethod
    def list_from_dict(cls, data: Mapping[str, Any]) -> list[RunnerPool]:
        reasons = _optional_str_map(data, "not_starting_reasons")
        return [
            cls.from_dict({**item, "not_starting_reason": reasons.get(str(item.get("pool_name")))})
            for item in parse_object_list(data, "pools")
        ]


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
