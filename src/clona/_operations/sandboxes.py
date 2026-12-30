"""Sandboxes: their life, their commands, their copies and their events."""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping, Sequence
from typing import Any

from clona._operations.lifetime import (
    MAX_EXTEND_HOURS,
    set_auto_stop_ttl,
    set_max_lifetime,
)
from clona._operations.operation import Operation
from clona._wire import AnswerForm, Request
from clona.errors import InvalidArgumentError, TransportError
from clona.models import (
    AutoResizePolicy,
    CpuArch,
    ExecResult,
    ExtendResult,
    ForkResult,
    ProcessListResult,
    ResizeResult,
    ResumeResult,
    Sandbox,
    SandboxEvent,
    SandboxProcess,
    Snapshot,
    StopResult,
    check_cpu_features,
    normalize_cpu_arch,
    normalize_vm_size,
    parse_bool_field,
)

ENV_CLONA_STACK = "CLONA_STACK"
ENV_CLONA_SERVICE = "CLONA_SERVICE"
PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
DEFAULT_EXEC_TIMEOUT_SECS = 60
MIN_EXEC_TIMEOUT_SECS = 1
MAX_EXEC_TIMEOUT_SECS = 1_800
EXEC_HTTP_TIMEOUT_GRACE_SECS = 60
MAX_EXEC_LOG_PATH_BYTES = 4_096
MAX_PROCESS_LIST_LIMIT = 512
VALID_PS_SORT_KEYS = frozenset({"pid", "cpu", "mem"})


def sandbox_ref(peer_service: str) -> str:
    """Formats a stack peer interpolation placeholder ``{{sandbox:<peer_service>}}``."""
    return f"{{{{sandbox:{peer_service}}}}}"


def check_guest_file(argument: str, path: str) -> None:
    """Refuses a ``path`` that cannot be a regular file of the sandbox. ``argument`` is the name its caller gave it."""
    if (
        not isinstance(path, str)
        or not path
        or not path.startswith("/")
        or path.endswith("/")
        or len(path.encode("utf-8")) > MAX_EXEC_LOG_PATH_BYTES
        or any(b < 0x20 or b == 0x7F for b in path.encode("utf-8"))
    ):
        raise InvalidArgumentError(
            f"{argument} must be a normalized absolute path inside the sandbox",
            code="invalid_argument",
        )
    if any(seg in ("", ".", "..") for seg in path.split("/")[1:]):
        raise InvalidArgumentError(
            f"{argument} must not contain empty, '.', or '..' path segments",
            code="invalid_argument",
        )
    if path in ("/proc", "/sys", "/dev") or path.startswith(("/proc/", "/sys/", "/dev/")):
        raise InvalidArgumentError(
            f"{argument} must not target /proc, /sys, or /dev",
            code="invalid_argument",
        )


def check_command(command: str, timeout_secs: int | None) -> None:
    if not command or not command.strip():
        raise InvalidArgumentError("command must not be empty", code="invalid_argument")
    if timeout_secs is not None and (
        isinstance(timeout_secs, bool)
        or not isinstance(timeout_secs, int)
        or timeout_secs < MIN_EXEC_TIMEOUT_SECS
        or timeout_secs > MAX_EXEC_TIMEOUT_SECS
    ):
        raise InvalidArgumentError(
            f"timeout_secs must be between {MIN_EXEC_TIMEOUT_SECS} and {MAX_EXEC_TIMEOUT_SECS}",
            code="invalid_argument",
        )


def create_sandbox(
    image: str,
    *,
    arch: CpuArch | None,
    cpu_features: Sequence[str] | None,
    size: str | None,
    auto_resize: AutoResizePolicy | Mapping[str, Any] | None,
    labels: Mapping[str, str] | None,
    name: str | None,
    from_snapshot: str | None,
    stack: str | None,
    service: str | None,
    env: Mapping[str, str] | None,
    env_json: str | None,
    extra_hosts: Mapping[str, str] | None,
    max_lifetime_secs: int | None,
    auto_stop_ttl_secs: int | None,
    no_auto_stop: bool,
) -> Operation[Sandbox]:
    if env is not None and env_json is not None:
        raise InvalidArgumentError(
            "pass either env or env_json, not both",
            code="invalid_argument",
        )

    encoded_env_json = env_json
    if env is not None or stack is not None or service is not None:
        merged_env: dict[str, str] = {}
        if env is not None:
            merged_env.update(env)
        if stack is not None:
            merged_env[ENV_CLONA_STACK] = stack
        if service is not None:
            merged_env[ENV_CLONA_SERVICE] = service
        encoded_env_json = Request.json_text(merged_env, sort_keys=True)

    body: dict[str, Any] = {"image": image}
    if arch is not None:
        body["arch"] = normalize_cpu_arch(arch)
    if cpu_features is not None:
        body["cpu_features"] = list(check_cpu_features(cpu_features))
    if size is not None:
        body["size"] = normalize_vm_size(size)
    if auto_resize is not None:
        if isinstance(auto_resize, AutoResizePolicy):
            ar_dict = auto_resize.to_dict()
        else:
            ar_dict = dict(auto_resize)
        if "max_size" in ar_dict and isinstance(ar_dict["max_size"], str):
            ar_dict["max_size"] = normalize_vm_size(ar_dict["max_size"], field_name="auto_resize.max_size")
        body["auto_resize"] = ar_dict
    if labels:
        body["labels"] = dict(labels)
    if name is not None:
        body["name"] = name
    if from_snapshot is not None:
        body["from_snapshot"] = from_snapshot
    if encoded_env_json is not None:
        body["env_json"] = encoded_env_json
    if extra_hosts:
        body["extra_hosts"] = dict(extra_hosts)
    set_max_lifetime(body, max_lifetime_secs)
    set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)

    return Operation(Request("POST", "/v1/sandboxes", body), Sandbox.from_dict)


def get_sandbox(sandbox_id: str, *, include_placement: bool) -> Operation[Sandbox]:
    path = f"/v1/sandboxes/{Request.segment(sandbox_id)}"
    if include_placement:
        path = f"{path}?include_placement=true"
    return Operation(Request("GET", path), Sandbox.from_dict)


def resize_sandbox(sandbox_id: str, target_size: str, *, reason: str | None) -> Operation[ResizeResult]:
    path = _checked_path(sandbox_id)
    body: dict[str, Any] = {"target_size": normalize_vm_size(target_size, field_name="target_size")}
    if reason is not None:
        body["reason"] = reason
    return Operation(Request("POST", f"{path}/resize", body), ResizeResult.from_dict)


def exec_sandbox(
    sandbox_id: str,
    command: str,
    *,
    timeout_secs: int | None,
    detach: bool,
    log_file: str | None,
    http_timeout_grace_secs: float,
) -> Operation[ExecResult]:
    """The answer to a foreground command is waited for its own time limit, and ``http_timeout_grace_secs`` more."""
    path = _checked_path(sandbox_id)
    if detach:
        check_command(command, None)
        if timeout_secs is not None:
            raise InvalidArgumentError(
                "timeout_secs cannot be combined with detach=True",
                code="invalid_argument",
            )
        if log_file is not None and log_file != "/dev/null":
            check_guest_file("log_file", log_file)
    else:
        if log_file is not None:
            raise InvalidArgumentError(
                "log_file requires detach=True",
                code="invalid_argument",
            )
        check_command(command, timeout_secs)

    body: dict[str, Any] = {"command": command}
    if timeout_secs is not None:
        body["timeout_secs"] = timeout_secs
    if detach:
        body["detach"] = True
    if log_file is not None:
        body["log_path"] = log_file

    min_timeout_secs = 0.0
    if not detach:
        effective = timeout_secs if timeout_secs is not None else DEFAULT_EXEC_TIMEOUT_SECS
        min_timeout_secs = float(effective + http_timeout_grace_secs)

    request = Request("POST", f"{path}/exec", body, min_timeout_secs=min_timeout_secs)
    return Operation(request, ExecResult.from_dict)


def ps(sandbox_id: str, *, sort: str, limit: int | None) -> Operation[ProcessListResult]:
    path = f"{_checked_path(sandbox_id)}/processes"
    sort_key = _normalize_ps_sort(sort)
    if limit is not None and (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or limit < 1
        or limit > MAX_PROCESS_LIST_LIMIT
    ):
        raise InvalidArgumentError(
            f"limit must be between 1 and {MAX_PROCESS_LIST_LIMIT}",
            code="invalid_argument",
        )
    if sort_key == "pid" and limit is not None:
        path = Request.query(path, [("max_entries", str(limit))])

    def read(data: Any) -> ProcessListResult:
        result = ProcessListResult.from_dict(data)
        return dataclasses.replace(result, processes=_sort_and_limit_processes(result.processes, sort_key, limit))

    return Operation(Request("GET", path), read)


def _normalize_ps_sort(sort: str) -> str:
    if not isinstance(sort, str):
        raise InvalidArgumentError(
            f"invalid sort key {sort!r}; expected one of pid, cpu, mem",
            code="invalid_argument",
        )
    cleaned = sort.strip().lower()
    if cleaned not in VALID_PS_SORT_KEYS:
        raise InvalidArgumentError(
            f"invalid sort key {sort!r}; expected one of pid, cpu, mem",
            code="invalid_argument",
        )
    return cleaned


def _sort_and_limit_processes(
    processes: tuple[SandboxProcess, ...],
    sort: str,
    limit: int | None,
) -> tuple[SandboxProcess, ...]:
    if sort == "pid":
        ordered = sorted(processes, key=lambda p: p.pid)
    elif sort == "cpu":
        ordered = sorted(processes, key=lambda p: (-p.cpu_percent, p.pid))
    else:
        ordered = sorted(processes, key=lambda p: (-p.memory_rss_kib, p.pid))
    if limit is not None:
        ordered = ordered[:limit]
    return tuple(ordered)


def screenshot(sandbox_id: str, *, display: str | None) -> Operation[bytes]:
    path = f"{_checked_path(sandbox_id)}/screenshot"
    if display is not None:
        path = Request.query(path, [("display", display)])
    return Operation(Request("GET", path, accept="image/png"), _read_png, AnswerForm.BYTES)


def _read_png(content: bytes) -> bytes:
    if not content.startswith(PNG_MAGIC):
        raise TransportError(
            "screenshot response is not a valid PNG payload",
            code="transport",
        )
    return content


def snapshot_sandbox(sandbox_id: str, *, label: str | None) -> Operation[Snapshot]:
    body: dict[str, Any] = {}
    if label is not None:
        body["label"] = label
    return Operation(Request("POST", f"/v1/sandboxes/{Request.segment(sandbox_id)}/snapshot", body), Snapshot.from_dict)


def restore_sandbox(
    snapshot_id: str,
    *,
    name: str | None,
    size: str | None,
    extra_hosts: Mapping[str, str] | None,
    labels: Mapping[str, str] | None,
    allow_cold_start: bool,
    max_lifetime_secs: int | None,
    auto_stop_ttl_secs: int | None,
    no_auto_stop: bool,
) -> Operation[Sandbox]:
    body: dict[str, Any] = {"snapshot_id": snapshot_id}
    if name is not None:
        body["name"] = name
    if size is not None:
        body["size"] = normalize_vm_size(size)
    if extra_hosts:
        body["extra_hosts"] = dict(extra_hosts)
    if labels:
        body["labels"] = dict(labels)
    if allow_cold_start:
        body["allow_cold_start"] = True
    set_max_lifetime(body, max_lifetime_secs)
    set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
    return Operation(Request("POST", "/v1/sandboxes/restore", body), Sandbox.from_dict)


def fork_sandbox(
    sandbox_id: str,
    *,
    snapshot_id: str | None,
    count: int | None,
    extra_hosts: Mapping[str, str] | None,
    labels: Mapping[str, str] | None,
    max_lifetime_secs: int | None,
    auto_stop_ttl_secs: int | None,
    no_auto_stop: bool,
) -> Operation[ForkResult]:
    body: dict[str, Any] = {}
    if snapshot_id is not None:
        body["snapshot_id"] = snapshot_id
    if count is not None:
        body["count"] = count
    if extra_hosts:
        body["extra_hosts"] = dict(extra_hosts)
    if labels:
        body["labels"] = dict(labels)
    set_max_lifetime(body, max_lifetime_secs)
    set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
    return Operation(Request("POST", f"/v1/sandboxes/{Request.segment(sandbox_id)}/fork", body), ForkResult.from_dict)


def destroy_sandbox(sandbox_id: str) -> Operation[bool]:
    request = Request("DELETE", f"/v1/sandboxes/{Request.segment(sandbox_id)}")
    return Operation(request, lambda data: parse_bool_field(data, "destroyed"))


def stop_sandbox(sandbox_id: str) -> Operation[StopResult]:
    return Operation(Request("POST", f"{_checked_path(sandbox_id)}/stop", {}), StopResult.from_dict)


def resume_sandbox(sandbox_id: str, *, auto_stop_ttl_secs: int | None, no_auto_stop: bool) -> Operation[ResumeResult]:
    path = _checked_path(sandbox_id)
    body: dict[str, Any] = {}
    set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
    return Operation(Request("POST", f"{path}/resume", body), ResumeResult.from_dict)


def extend_sandbox(
    sandbox_id: str,
    *,
    hours: int | None,
    auto_stop_ttl_secs: int | None,
    no_auto_stop: bool,
) -> Operation[ExtendResult]:
    path = _checked_path(sandbox_id)
    if (hours is not None) + (auto_stop_ttl_secs is not None) + bool(no_auto_stop) != 1:
        raise InvalidArgumentError(
            "pass exactly one of hours, auto_stop_ttl_secs or no_auto_stop",
            code="invalid_argument",
        )
    ttl = auto_stop_ttl_secs
    if hours is not None:
        if isinstance(hours, bool) or not isinstance(hours, int) or not 1 <= hours <= MAX_EXTEND_HOURS:
            raise InvalidArgumentError(
                f"hours must be an integer between 1 and {MAX_EXTEND_HOURS}",
                code="invalid_argument",
            )
        ttl = hours * 3_600
    body: dict[str, Any] = {}
    set_auto_stop_ttl(body, ttl, no_auto_stop)
    return Operation(Request("PATCH", path, body), ExtendResult.from_dict)


def list_events(*, sandbox_id: str | None, kind: str | None, limit: int | None) -> Operation[list[SandboxEvent]]:
    params: list[tuple[str, str]] = []
    if sandbox_id is not None:
        params.append(("sandbox_id", sandbox_id))
    if kind is not None:
        params.append(("kind", kind))
    if limit is not None:
        params.append(("limit", str(limit)))
    return Operation.listing(Request("GET", Request.query("/v1/events", params)), "events", SandboxEvent.from_dict)


def _checked_path(sandbox_id: str) -> str:
    """The path of a sandbox, whose id must not be empty."""
    if not sandbox_id or not sandbox_id.strip():
        raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
    return f"/v1/sandboxes/{Request.segment(sandbox_id)}"
