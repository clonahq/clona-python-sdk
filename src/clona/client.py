"""Zero-dependency HTTP client for the Clona REST and MCP APIs."""

from __future__ import annotations

import contextlib
import dataclasses
import http.client
import ipaddress
import json
import os
import re
import secrets
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from clona.errors import (
    ClonaError,
    ConflictError,
    InternalError,
    InvalidArgumentError,
    NotFoundError,
    TimeoutError as ClonaTimeoutError,
    TransportError,
    UnavailableError,
    error_from_wire,
)
from clona.handles import ManagedStackHandle, SandboxHandle, StackHandle
from clona.models import (
    AutoResizePolicy,
    CpuArch,
    Envelope,
    ExecResult,
    ExtendResult,
    ForkResult,
    Image,
    McpTool,
    NetworkPolicyRule,
    ProcessListResult,
    ResizeResult,
    ResumeResult,
    RunnerPool,
    Sandbox,
    SandboxEvent,
    SandboxProcess,
    SecretBindingRule,
    Snapshot,
    StackDestroyResult,
    StackForkResult,
    StackSnapshot,
    StackSummary,
    StopResult,
    WireError,
    check_cpu_features,
    normalize_cpu_arch,
    normalize_vm_size,
    parse_bool_field,
)
from clona.stack_config import (
    ResolvedServiceSpec,
    StackConfig,
    StackServiceInstance,
    StackUpResult,
    load_stack_config,
)

DEFAULT_ENDPOINT = "https://api.clonahq.com"
TRACEPARENT_HEADER = "traceparent"
ENV_CLONA_API_KEY = "CLONA_API_KEY"
ENV_CLONA_ENDPOINT = "CLONA_ENDPOINT"
_ENV_CLONA_TOKEN = "CLONA_TOKEN"
ENV_CLONA_STACK = "CLONA_STACK"
ENV_CLONA_SERVICE = "CLONA_SERVICE"
_BOOT_ID_LABEL = "clona.boot.id"
_MAX_LIST_LIMIT = 500
PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
DEFAULT_EXEC_TIMEOUT_SECS = 60
MIN_EXEC_TIMEOUT_SECS = 1
MAX_EXEC_TIMEOUT_SECS = 1_800
EXEC_HTTP_TIMEOUT_GRACE_SECS = 60
MAX_EXEC_LOG_PATH_BYTES = 4_096
MAX_PROCESS_LIST_LIMIT = 512
VALID_PS_SORT_KEYS = frozenset({"pid", "cpu", "mem"})
MIN_AUTO_STOP_TTL_SECS = 60
MAX_AUTO_STOP_TTL_SECS = 2_592_000
MAX_EXTEND_HOURS = MAX_AUTO_STOP_TTL_SECS // 3_600
# An endpoint every request path can follow: a host, then maybe a port and a path. No user, query or fragment.
_ENDPOINT = re.compile(
    r"https?://(?:\[(?P<ipv6>[0-9a-f:.]+(?:%[\w.-]+)?)\]|(?:[\w-]{1,63}\.)*[\w-]{1,63}\.?)(?::(?P<port>[0-9]{1,5}))?(?:/[!\"$->@-~]*)?",
    re.ASCII | re.IGNORECASE,
)
# The paths whose POST starts sandboxes, and those that name one.
_START_PATH = re.compile(r"/v1/(sandboxes|sandboxes/restore|(sandboxes|stacks)/[^/]+/fork)")
_SANDBOX_PATH = re.compile(r"/v1/sandboxes/(?P<sandbox_id>[^/?]+)")


def _set_auto_stop_ttl(body: dict[str, Any], auto_stop_ttl_secs: int | None, no_auto_stop: bool) -> None:
    """Writes ``auto_stop_ttl_secs`` into ``body``: the TTL, JSON ``null`` for ``no_auto_stop``, nothing for neither."""
    if no_auto_stop:
        if auto_stop_ttl_secs is not None:
            raise InvalidArgumentError(
                "pass either auto_stop_ttl_secs or no_auto_stop, not both",
                code="invalid_argument",
            )
        body["auto_stop_ttl_secs"] = None
        return
    if auto_stop_ttl_secs is None:
        return
    if not isinstance(auto_stop_ttl_secs, int) or not (
        MIN_AUTO_STOP_TTL_SECS <= auto_stop_ttl_secs <= MAX_AUTO_STOP_TTL_SECS
    ):
        raise InvalidArgumentError(
            f"auto_stop_ttl_secs must be an integer between {MIN_AUTO_STOP_TTL_SECS} "
            f"and {MAX_AUTO_STOP_TTL_SECS}",
            code="invalid_argument",
        )
    body["auto_stop_ttl_secs"] = auto_stop_ttl_secs


def _mkdir_owner_only(directory: Path) -> None:
    """Creates any missing directory components with strict owner-only ``0o700`` mode."""
    missing: list[Path] = []
    cur = directory
    while not cur.exists():
        missing.append(cur)
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    for part in reversed(missing):
        try:
            os.mkdir(part, 0o700)
        except FileExistsError:
            pass


def _write_owner_only_file(path: Path, data: bytes) -> None:
    """Writes ``data`` to ``path`` opened atomically with ``0o600`` owner-only permissions."""
    _mkdir_owner_only(path.parent)
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags, 0o600)
    try:
        if hasattr(os, "fchmod"):
            os.fchmod(fd, 0o600)
        handle = os.fdopen(fd, "wb")
    except BaseException:
        os.close(fd)
        raise
    with handle:
        handle.write(data)


def _validate_exec_log_path(log_file: str) -> None:
    if (
        not isinstance(log_file, str)
        or not log_file
        or not log_file.startswith("/")
        or log_file.endswith("/")
        or len(log_file.encode("utf-8")) > MAX_EXEC_LOG_PATH_BYTES
        or any(b < 0x20 or b == 0x7F for b in log_file.encode("utf-8"))
    ):
        raise InvalidArgumentError(
            "log_file must be a normalized absolute path inside the sandbox",
            code="invalid_argument",
        )
    if any(seg in ("", ".", "..") for seg in log_file.split("/")[1:]):
        raise InvalidArgumentError(
            "log_file must not contain empty, '.', or '..' path segments",
            code="invalid_argument",
        )
    if log_file != "/dev/null" and (
        log_file in ("/proc", "/sys", "/dev")
        or log_file.startswith(("/proc/", "/sys/", "/dev/"))
    ):
        raise InvalidArgumentError(
            "log_file must not target /proc, /sys, or /dev (except /dev/null)",
            code="invalid_argument",
        )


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


def _is_endpoint(url: str) -> bool:
    """Whether ``url`` has the form of ``_ENDPOINT``, with a valid address in its brackets and a valid port, if any."""
    parts = _ENDPOINT.fullmatch(url)
    if parts is None:
        return False
    if parts["ipv6"] is not None:
        try:
            ipaddress.IPv6Address(parts["ipv6"])
        except ValueError:
            return False
    port = parts["port"]
    return port is None or 1 <= int(port) <= 65535


def generate_traceparent() -> str:
    """Generates a valid W3C Trace Context ``traceparent`` header value."""
    trace_id = secrets.token_hex(16)
    span_id = secrets.token_hex(8)
    return f"00-{trace_id}-{span_id}-01"


def sandbox_ref(peer_service: str) -> str:
    """Formats a stack peer interpolation placeholder ``{{sandbox:<peer_service>}}``."""
    return f"{{{{sandbox:{peer_service}}}}}"


class _AuthSafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Prevents forwarding ``Authorization`` headers across origins or HTTPS downgrades."""

    def redirect_request(  # type: ignore[override]
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> urllib.request.Request | None:
        has_auth = any(k.lower() == "authorization" for k, _ in req.header_items())
        if has_auth:
            old_p = urllib.parse.urlsplit(req.full_url)
            new_p = urllib.parse.urlsplit(urllib.parse.urljoin(req.full_url, newurl))
            default_ports = {"http": 80, "https": 443}
            old_scheme = old_p.scheme.lower()
            new_scheme = new_p.scheme.lower()
            old_port = old_p.port or default_ports.get(old_scheme)
            new_port = new_p.port or default_ports.get(new_scheme)
            same_origin = (
                old_scheme == new_scheme
                and (old_p.hostname or "").lower() == (new_p.hostname or "").lower()
                and old_port == new_port
            )
            if not same_origin:
                raise TransportError(
                    f"refused cross-origin redirect ({code}) for authenticated request",
                    code="transport",
                    status_code=code,
                )
        return super().redirect_request(req, fp, code, msg, headers, newurl)


class ClonaClient:
    """Synchronous stdlib-only client for the Clona API, keyed by ``CLONA_API_KEY`` and bound to ``DEFAULT_ENDPOINT`` by default."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        endpoint: str | None = None,
        timeout_secs: float = 60.0,
        traceparent: str | None = None,
    ) -> None:
        resolved_endpoint = endpoint
        if resolved_endpoint is None:
            resolved_endpoint = os.environ.get(ENV_CLONA_ENDPOINT) or DEFAULT_ENDPOINT

        cleaned = resolved_endpoint.strip().rstrip("/")
        if not cleaned:
            raise InvalidArgumentError("endpoint must not be empty", code="invalid_argument")
        if not _is_endpoint(cleaned):
            raise InvalidArgumentError(f"endpoint must be a URL such as {DEFAULT_ENDPOINT}", code="invalid_argument")

        if timeout_secs <= 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")

        resolved_key = api_key
        if resolved_key is None:
            resolved_key = os.environ.get(ENV_CLONA_API_KEY) or os.environ.get(_ENV_CLONA_TOKEN, "")

        cleaned_key = resolved_key.strip()
        if "://" in cleaned_key:
            raise InvalidArgumentError("api_key holds a URL: pass the endpoint as endpoint=", code="invalid_argument")

        self._endpoint = cleaned
        self._api_key: str | None = cleaned_key or None
        self._timeout_secs = float(timeout_secs)
        self._traceparent = traceparent
        self._opener = urllib.request.build_opener(_AuthSafeRedirectHandler())

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def api_key(self) -> str | None:
        return self._api_key

    @property
    def timeout_secs(self) -> float:
        return self._timeout_secs

    @property
    def traceparent(self) -> str | None:
        return self._traceparent

    def with_api_key(self, api_key: str | None) -> ClonaClient:
        """Returns a new client instance authenticating with ``api_key`` (none when ``None``)."""
        return ClonaClient(
            api_key if api_key is not None else "",
            endpoint=self._endpoint,
            timeout_secs=self._timeout_secs,
            traceparent=self._traceparent,
        )

    def with_traceparent(self, traceparent: str | None) -> ClonaClient:
        """Returns a new client instance propagating an explicit W3C ``traceparent``."""
        return ClonaClient(
            self._api_key or "",
            endpoint=self._endpoint,
            timeout_secs=self._timeout_secs,
            traceparent=traceparent,
        )

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------

    def healthz(self) -> dict[str, Any]:
        """Probes ``GET /healthz`` on the Clona API."""
        payload = self._raw_json_request("GET", "/healthz", None)
        if not isinstance(payload, dict):
            raise TransportError("unexpected non-object /healthz response", code="transport")
        return payload

    # ------------------------------------------------------------------
    # Sandboxes
    # ------------------------------------------------------------------

    def create_sandbox(
        self,
        image: str,
        *,
        arch: CpuArch | None = None,
        cpu_features: Sequence[str] | None = None,
        size: str | None = None,
        auto_resize: AutoResizePolicy | Mapping[str, Any] | None = None,
        labels: Mapping[str, str] | None = None,
        name: str | None = None,
        from_snapshot: str | None = None,
        stack: str | None = None,
        service: str | None = None,
        env: Mapping[str, str] | None = None,
        env_json: str | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> Sandbox:
        """Creates a new sandbox, optionally joining a named stack with ``{{sandbox:<peer>}}`` env.

        Choose the ``size`` you need: auto-resize is not available yet, and an ``auto_resize`` policy with
        ``enabled=True`` raises ``InvalidArgumentError``. With ``from_snapshot``, the ``size`` must have as many
        vCPUs as the snapshot, else ``ConflictError`` is raised.

        ``arch`` asks for a CPU architecture, and one that no host serves is refused. ``cpu_features`` (such as
        ``["avx512"]``) requires a host that has them: forks and restores of the sandbox keep them, and
        ``UnavailableError`` names those no host has.

        The sandbox stops to a resumable snapshot after ``auto_stop_ttl_secs``
        (``60``..``2_592_000``); ``no_auto_stop=True`` keeps it running until it is stopped or
        destroyed. Without either, a default time may apply: a long job passes
        ``no_auto_stop=True``.
        """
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
            encoded_env_json = json.dumps(merged_env, sort_keys=True)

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
        _set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)

        data = self._envelope_request("POST", "/v1/sandboxes", body)
        return Sandbox.from_dict(data)

    def get_sandbox(self, sandbox_id: str, *, include_placement: bool = False) -> Sandbox:
        """Fetches status and optional host placement for one sandbox."""
        quoted = urllib.parse.quote(sandbox_id, safe="")
        path = f"/v1/sandboxes/{quoted}"
        if include_placement:
            path = f"{path}?include_placement=true"
        data = self._envelope_request("GET", path, None)
        return Sandbox.from_dict(data)

    def list_sandboxes(
        self,
        *,
        limit: int | None = None,
        labels: Mapping[str, str] | None = None,
        arch: CpuArch | None = None,
        live: bool = False,
    ) -> list[Sandbox]:
        """Lists your sandboxes, optionally filtered by ``labels`` and CPU ``arch``.

        The newest come first, 100 of them without a ``limit``. ``live=True`` lists every sandbox that is not
        terminated instead, in the order of their ids, and ``limit`` is then the size of the pages it reads.
        """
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
            path = f"/v1/sandboxes?{urllib.parse.urlencode(page)}" if page else "/v1/sandboxes"
            data = self._envelope_request("GET", path, None)
            raw = data.get("sandboxes")
            if not isinstance(raw, list):
                raise TransportError("missing sandboxes list", code="transport")
            sandboxes.extend(Sandbox.from_dict(item) for item in raw)
            next_after = data.get("next_after")
            if not live or next_after is None:
                return sandboxes
            if not isinstance(next_after, str) or next_after <= after:
                raise TransportError("a page of the live sandboxes does not go past the one before", code="transport")
            after = next_after

    def resize_sandbox(
        self,
        sandbox_id: str,
        target_size: str,
        *,
        reason: str | None = None,
    ) -> ResizeResult:
        """Requests a resize of a running sandbox to ``target_size`` (``s``..``xl``, ``-hm``, or ``-hc``).

        The number of vCPUs cannot change while a sandbox runs: only its memory can, between sizes with as many
        vCPUs, such as ``s-hm`` and ``s``. Another number of vCPUs, or more memory than the sandbox was created
        with, raises ``ConflictError``. Read ``status`` on the result: only ``applied`` changed the size.
        """
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
        quoted = urllib.parse.quote(sandbox_id, safe="")
        body: dict[str, Any] = {"target_size": normalize_vm_size(target_size, field_name="target_size")}
        if reason is not None:
            body["reason"] = reason
        data = self._envelope_request("POST", f"/v1/sandboxes/{quoted}/resize", body)
        return ResizeResult.from_dict(data)

    def exec_sandbox(
        self,
        sandbox_id: str,
        command: str,
        *,
        timeout_secs: int | None = None,
        detach: bool = False,
        log_file: str | None = None,
    ) -> ExecResult:
        """Executes ``command`` inside a running sandbox.

        Foreground runs accept ``timeout_secs`` from ``1`` to ``1800`` (default ``60``).
        Pass ``detach=True`` to start the command in its own session and return immediately
        with ``detached=True`` and ``pid``; ``log_file`` redirects detached stdout/stderr to a
        normalized absolute path inside the sandbox and cannot be set without ``detach=True``.
        """
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
        if not command or not command.strip():
            raise InvalidArgumentError("command must not be empty", code="invalid_argument")
        if detach:
            if timeout_secs is not None:
                raise InvalidArgumentError(
                    "timeout_secs cannot be combined with detach=True",
                    code="invalid_argument",
                )
            if log_file is not None:
                _validate_exec_log_path(log_file)
        else:
            if log_file is not None:
                raise InvalidArgumentError(
                    "log_file requires detach=True",
                    code="invalid_argument",
                )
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

        quoted = urllib.parse.quote(sandbox_id, safe="")
        body: dict[str, Any] = {"command": command}
        if timeout_secs is not None:
            body["timeout_secs"] = timeout_secs
        if detach:
            body["detach"] = True
        if log_file is not None:
            body["log_path"] = log_file

        request_timeout: float | None = None
        if not detach:
            effective = timeout_secs if timeout_secs is not None else DEFAULT_EXEC_TIMEOUT_SECS
            request_timeout = max(self._timeout_secs, float(effective + EXEC_HTTP_TIMEOUT_GRACE_SECS))

        data = self._envelope_request(
            "POST",
            f"/v1/sandboxes/{quoted}/exec",
            body,
            timeout_secs=request_timeout,
        )
        return ExecResult.from_dict(data)

    def ps(
        self,
        sandbox_id: str,
        *,
        sort: str = "pid",
        limit: int | None = None,
    ) -> ProcessListResult:
        """Lists live processes inside a running sandbox.

        ``sort`` accepts ``"pid"``, ``"cpu"``, or ``"mem"``.
        ``limit`` accepts ``1`` to ``512``.
        """
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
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
        quoted = urllib.parse.quote(sandbox_id, safe="")
        path = f"/v1/sandboxes/{quoted}/processes"
        if sort_key == "pid" and limit is not None:
            path = f"{path}?{urllib.parse.urlencode({'max_entries': str(limit)})}"
        data = self._envelope_request("GET", path, None)
        result = ProcessListResult.from_dict(data)
        ordered = _sort_and_limit_processes(result.processes, sort_key, limit)
        return ProcessListResult(
            sandbox_id=result.sandbox_id,
            total_memory_kib=result.total_memory_kib,
            uptime_secs=result.uptime_secs,
            processes=ordered,
        )

    def screenshot(
        self,
        sandbox_id: str,
        *,
        display: str | None = None,
        save_to: str | Path | None = None,
    ) -> bytes:
        """Captures a PNG screenshot from ``sandbox_id`` via ``GET /v1/sandboxes/{id}/screenshot``."""
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
        quoted = urllib.parse.quote(sandbox_id, safe="")
        path = f"/v1/sandboxes/{quoted}/screenshot"
        if display is not None:
            query = urllib.parse.urlencode({"display": display})
            path = f"{path}?{query}"

        raw_bytes = self._raw_binary_request("GET", path, accept="image/png")
        if not raw_bytes.startswith(PNG_MAGIC):
            raise TransportError(
                "screenshot response is not a valid PNG payload",
                code="transport",
            )
        if save_to is not None:
            _write_owner_only_file(Path(save_to), raw_bytes)
        return raw_bytes

    def snapshot_sandbox(self, sandbox_id: str, *, label: str | None = None) -> Snapshot:
        """Captures an immutable snapshot of ``sandbox_id``.

        When it takes longer than the request, this raises ``TimeoutError``. With a ``snapshot_id`` in ``details``
        the snapshot is still being made, and :meth:`get_snapshot` tells when it is complete. Without one it had not
        begun: send the request again.
        """
        quoted = urllib.parse.quote(sandbox_id, safe="")
        body: dict[str, Any] = {}
        if label is not None:
            body["label"] = label
        data = self._envelope_request("POST", f"/v1/sandboxes/{quoted}/snapshot", body)
        return Snapshot.from_dict(data)

    def restore_sandbox(
        self,
        snapshot_id: str,
        *,
        size: str | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        labels: Mapping[str, str] | None = None,
        allow_cold_start: bool = False,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> Sandbox:
        """Restores a new sandbox from ``snapshot_id``.

        Fails closed when ``snapshot_id`` is unavailable on an eligible host unless
        ``allow_cold_start=True`` is explicitly passed; check ``sandbox.boot_mode``
        (``"snapshot"`` vs ``"cold_start"``) and ``sandbox.cold_start_reason``. A snapshot of a
        browser or desktop image has no cold start.
        ``size`` must have as many vCPUs as the snapshot, else ``ConflictError`` is raised, even with
        ``allow_cold_start=True``. Without it, the sandbox has the snapshot's size.
        The restored sandbox takes ``auto_stop_ttl_secs`` or ``no_auto_stop`` (else a default
        time may apply), never the TTL of the sandbox the snapshot came from.
        ``labels`` are the restored sandbox's only labels: it takes none from the snapshot.
        It keeps the network policies, VPC, DNS filter, Security Box settings and disabled output
        history of the source sandbox, and raises ``ConflictError`` when it cannot.
        """
        body: dict[str, Any] = {"snapshot_id": snapshot_id}
        if size is not None:
            body["size"] = normalize_vm_size(size)
        if extra_hosts:
            body["extra_hosts"] = dict(extra_hosts)
        if labels:
            body["labels"] = dict(labels)
        if allow_cold_start:
            body["allow_cold_start"] = True
        _set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
        data = self._envelope_request("POST", "/v1/sandboxes/restore", body)
        return Sandbox.from_dict(data)

    def fork_sandbox(
        self,
        sandbox_id: str,
        *,
        snapshot_id: str | None = None,
        count: int | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        labels: Mapping[str, str] | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ForkResult:
        """Forks one or more independent sandboxes from ``sandbox_id``.

        A fork first makes a snapshot of the sandbox. When that takes longer than the request, this raises
        ``TimeoutError`` as :meth:`snapshot_sandbox` does: pass the ``snapshot_id`` of ``details`` to go on from it.
        A fork of a stack service gets a service name of its own, the ``service`` of its sandbox in the result.
        Each fork takes ``auto_stop_ttl_secs`` or ``no_auto_stop`` (else a default time may apply), never
        the parent's TTL.
        ``labels`` are set on every fork, over those of its source.
        A fork keeps the network rules of its source. The policies that its labels select are added to them
        and never open a destination that the source could not reach.
        """
        quoted = urllib.parse.quote(sandbox_id, safe="")
        body: dict[str, Any] = {}
        if snapshot_id is not None:
            body["snapshot_id"] = snapshot_id
        if count is not None:
            body["count"] = count
        if extra_hosts:
            body["extra_hosts"] = dict(extra_hosts)
        if labels:
            body["labels"] = dict(labels)
        _set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
        data = self._envelope_request("POST", f"/v1/sandboxes/{quoted}/fork", body)
        return ForkResult.from_dict(data)

    def destroy_sandbox(self, sandbox_id: str) -> bool:
        """Destroys ``sandbox_id`` and releases its compute resources."""
        quoted = urllib.parse.quote(sandbox_id, safe="")
        data = self._envelope_request("DELETE", f"/v1/sandboxes/{quoted}", None)
        return parse_bool_field(data, "destroyed")

    def stop_sandbox(self, sandbox_id: str) -> StopResult:
        """Stops ``sandbox_id`` to a snapshot; :meth:`resume_sandbox` restarts it under the same id."""
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
        quoted = urllib.parse.quote(sandbox_id, safe="")
        data = self._envelope_request("POST", f"/v1/sandboxes/{quoted}/stop", {})
        return StopResult.from_dict(data)

    def resume_sandbox(
        self,
        sandbox_id: str,
        *,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ResumeResult:
        """Resumes a stopped or paused ``sandbox_id`` in place.

        Without ``auto_stop_ttl_secs`` or ``no_auto_stop`` the sandbox keeps the auto-stop TTL it was stopped with.
        """
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
        body: dict[str, Any] = {}
        _set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
        quoted = urllib.parse.quote(sandbox_id, safe="")
        data = self._envelope_request("POST", f"/v1/sandboxes/{quoted}/resume", body)
        return ResumeResult.from_dict(data)

    def extend_sandbox(
        self,
        sandbox_id: str,
        *,
        hours: int | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ExtendResult:
        """Sets the auto-stop TTL of ``sandbox_id`` to ``hours`` (1 to 720) or ``auto_stop_ttl_secs`` (60 to 2592000).

        On a running sandbox the deadline moves to that TTL from now, and the TTL is kept for later
        resumes. On a stopped one it is saved and starts at the next resume. ``no_auto_stop=True`` turns
        auto-stop off instead. Exactly one of the three is required.
        """
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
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
        _set_auto_stop_ttl(body, ttl, no_auto_stop)
        quoted = urllib.parse.quote(sandbox_id, safe="")
        data = self._envelope_request("PATCH", f"/v1/sandboxes/{quoted}", body)
        return ExtendResult.from_dict(data)

    def sandbox(
        self,
        image: str,
        *,
        arch: CpuArch | None = None,
        cpu_features: Sequence[str] | None = None,
        size: str | None = None,
        auto_resize: AutoResizePolicy | Mapping[str, Any] | None = None,
        labels: Mapping[str, str] | None = None,
        name: str | None = None,
        from_snapshot: str | None = None,
        stack: str | None = None,
        service: str | None = None,
        env: Mapping[str, str] | None = None,
        env_json: str | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> SandboxHandle:
        """:meth:`create_sandbox` as a context manager that destroys the sandbox when the block ends."""
        sbx = self.create_sandbox(
            image,
            arch=arch,
            cpu_features=cpu_features,
            size=size,
            auto_resize=auto_resize,
            labels=labels,
            name=name,
            from_snapshot=from_snapshot,
            stack=stack,
            service=service,
            env=env,
            env_json=env_json,
            extra_hosts=extra_hosts,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )
        return SandboxHandle(self, sbx)

    # ------------------------------------------------------------------
    # Events & Label-Selector Policies
    # ------------------------------------------------------------------

    def list_events(
        self,
        *,
        sandbox_id: str | None = None,
        kind: str | None = None,
        limit: int | None = None,
    ) -> list[SandboxEvent]:
        """Lists your operational and billing lifecycle events (newest first)."""
        params: list[tuple[str, str]] = []
        if sandbox_id is not None:
            params.append(("sandbox_id", sandbox_id))
        if kind is not None:
            params.append(("kind", kind))
        if limit is not None:
            params.append(("limit", str(limit)))
        path = "/v1/events"
        if params:
            path = f"{path}?{urllib.parse.urlencode(params)}"
        data = self._envelope_request("GET", path, None)
        raw = data.get("events")
        if not isinstance(raw, list):
            raise TransportError("missing events list", code="transport")
        return [SandboxEvent.from_dict(item) for item in raw]

    @staticmethod
    def _rule_selector(rule: str, selector: Mapping[str, str] | None, all_sandboxes: bool) -> dict[str, str]:
        """The labels ``rule`` applies to: none, which is every sandbox, only when ``all_sandboxes`` asks for it."""
        if selector:
            if all_sandboxes:
                raise InvalidArgumentError(
                    "pass either selector or all_sandboxes=True, not both",
                    code="invalid_argument",
                )
            return dict(selector)
        if not all_sandboxes:
            raise InvalidArgumentError(
                f'{rule} needs a selector: pass selector={{"env": "ci"}} for the sandboxes with that label, '
                "or all_sandboxes=True for every sandbox of the project",
                code="invalid_argument",
            )
        return {}

    def create_network_policy(
        self,
        name: str,
        *,
        selector: Mapping[str, str] | None = None,
        all_sandboxes: bool = False,
        egress_allow: Sequence[str] | None = None,
        egress_deny: Sequence[str] | None = None,
        allow_default_egress: bool = True,
    ) -> NetworkPolicyRule:
        """Creates an egress network policy rule for the sandboxes created from then on whose labels match ``selector``.

        With ``all_sandboxes=True``, it applies to every sandbox of the project created from then on. A fork keeps
        the rules of the sandbox it was made from, unless you give it new labels. Without a ``selector`` or
        ``all_sandboxes=True``, ``InvalidArgumentError`` is raised and nothing is sent.
        """
        body: dict[str, Any] = {
            "name": name,
            "selector": self._rule_selector("a network policy", selector, all_sandboxes),
            "egress_allow": list(egress_allow) if egress_allow else [],
            "egress_deny": list(egress_deny) if egress_deny else [],
            "allow_default_egress": allow_default_egress,
        }
        data = self._envelope_request("POST", "/v1/policies/network", body)
        return NetworkPolicyRule.from_dict(data)

    def list_network_policies(self) -> list[NetworkPolicyRule]:
        """Lists all your egress network policy rules."""
        data = self._envelope_request("GET", "/v1/policies/network", None)
        raw = data.get("policies")
        if not isinstance(raw, list):
            raise TransportError("missing policies list", code="transport")
        return [NetworkPolicyRule.from_dict(item) for item in raw]

    def delete_network_policy(self, policy_id: str) -> bool:
        """Deletes an egress network policy rule by ID."""
        quoted = urllib.parse.quote(policy_id, safe="")
        data = self._envelope_request("DELETE", f"/v1/policies/network/{quoted}", None)
        return parse_bool_field(data, "deleted")

    def create_secret_binding(
        self,
        name: str,
        env_key: str,
        secret_value: str,
        *,
        selector: Mapping[str, str] | None = None,
        all_sandboxes: bool = False,
    ) -> SecretBindingRule:
        """Creates an encrypted secret binding, injected at boot into the sandboxes whose labels match ``selector``.

        With ``all_sandboxes=True``, every sandbox of the project receives it the next time it starts, existing
        ones included. Without a ``selector`` or ``all_sandboxes=True``, ``InvalidArgumentError`` is raised and
        nothing is sent.
        """
        body: dict[str, Any] = {
            "name": name,
            "selector": self._rule_selector("a secret binding", selector, all_sandboxes),
            "env_key": env_key,
            "secret_value": secret_value,
        }
        data = self._envelope_request("POST", "/v1/policies/secrets", body)
        return SecretBindingRule.from_dict(data)

    def list_secret_bindings(self) -> list[SecretBindingRule]:
        """Lists your secret binding metadata (never returns secret values)."""
        data = self._envelope_request("GET", "/v1/policies/secrets", None)
        raw = data.get("bindings")
        if not isinstance(raw, list):
            raise TransportError("missing bindings list", code="transport")
        return [SecretBindingRule.from_dict(item) for item in raw]

    def delete_secret_binding(self, binding_id: str) -> bool:
        """Deletes an encrypted secret binding by ID."""
        quoted = urllib.parse.quote(binding_id, safe="")
        data = self._envelope_request("DELETE", f"/v1/policies/secrets/{quoted}", None)
        return parse_bool_field(data, "deleted")

    # ------------------------------------------------------------------
    # Named Stacks
    # ------------------------------------------------------------------

    def list_stacks(self) -> list[StackSummary]:
        """Lists your active named stacks."""
        data = self._envelope_request("GET", "/v1/stacks", None)
        raw = data.get("stacks")
        if not isinstance(raw, list):
            raise TransportError("missing stacks list", code="transport")
        return [StackSummary.from_dict(item) for item in raw]

    def snapshot_stack(
        self, stack: str, *, label: str | None = None, timeout_secs: float | None = None
    ) -> StackSnapshot:
        """Snapshots every active service in ``stack``: all of them, or none is kept.

        The services are saved one after the other. ``timeout_secs`` is how long to wait for all of them, the
        client's own ``timeout_secs`` without it. A request that it cuts raises ``TransportError`` and keeps no
        snapshot, unless the last one was already made: :meth:`list_snapshots` tells.
        """
        if timeout_secs is not None and timeout_secs <= 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")
        quoted = urllib.parse.quote(stack, safe="")
        body: dict[str, Any] = {}
        if label is not None:
            body["label"] = label
        data = self._envelope_request("POST", f"/v1/stacks/{quoted}/snapshot", body, timeout_secs=timeout_secs)
        return StackSnapshot.from_dict(data)

    def fork_stack(
        self,
        source_stack: str,
        target_stack: str,
        *,
        snapshot: StackSnapshot | None = None,
        max_lifetime_secs: int | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
        labels: Mapping[str, str] | None = None,
        timeout_secs: float | None = None,
    ) -> StackForkResult:
        """Forks every service of ``source_stack`` into ``target_stack``: all of them are admitted, or none is.

        Each forked sandbox then starts on its own: :meth:`get_sandbox` tells when it runs or that it failed.

        ``snapshot``, what :meth:`snapshot_stack` returned, is restored instead of a new capture: the fork has the
        services it holds, and its source stack may be gone. ``max_lifetime_secs``, ``auto_stop_ttl_secs`` or
        ``no_auto_stop``, and ``labels`` apply to every forked sandbox.

        Without ``snapshot``, the services are saved one after the other. ``timeout_secs`` is how long to wait for
        the answer, the client's own ``timeout_secs`` without it. A request that it cuts raises ``TransportError``
        and leaves every forked sandbox or none: :meth:`list_sandboxes` tells.
        """
        if timeout_secs is not None and timeout_secs <= 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")
        quoted = urllib.parse.quote(source_stack, safe="")
        body: dict[str, Any] = {"target_stack": target_stack}
        if snapshot is not None:
            body["snapshots"] = [dataclasses.asdict(entry) for entry in snapshot.snapshots]
        if max_lifetime_secs is not None:
            body["max_lifetime_secs"] = max_lifetime_secs
        _set_auto_stop_ttl(body, auto_stop_ttl_secs, no_auto_stop)
        if labels:
            body["labels"] = dict(labels)
        data = self._envelope_request("POST", f"/v1/stacks/{quoted}/fork", body, timeout_secs=timeout_secs)
        return StackForkResult.from_dict(data)

    def destroy_stack(self, stack: str) -> StackDestroyResult:
        """Destroys every active sandbox belonging to ``stack``."""
        quoted = urllib.parse.quote(stack, safe="")
        data = self._envelope_request("DELETE", f"/v1/stacks/{quoted}", None)
        return StackDestroyResult.from_dict(data)

    def forked_stack(
        self,
        source_stack: str,
        target_stack: str,
        *,
        snapshot: StackSnapshot | None = None,
        max_lifetime_secs: int | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
        labels: Mapping[str, str] | None = None,
        timeout_secs: float | None = None,
    ) -> StackHandle:
        """:meth:`fork_stack` as a context manager that destroys the fork when the block ends."""
        forked = self.fork_stack(
            source_stack,
            target_stack,
            snapshot=snapshot,
            max_lifetime_secs=max_lifetime_secs,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
            labels=labels,
            timeout_secs=timeout_secs,
        )
        return StackHandle(self, forked)

    def stack_up(
        self,
        config_path: str | Path | StackConfig = "clona.toml",
        *,
        name: str | None = None,
        timeout_secs: float = 120.0,
        poll_interval_secs: float = 0.5,
        rollback_on_error: bool = True,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> StackUpResult:
        """Boots a declarative ``clona.toml`` stack in topological dependency waves.

        A service name that a sandbox of the stack already holds raises :class:`ConflictError`. With
        ``rollback_on_error``, a boot that fails or is interrupted (``KeyboardInterrupt`` or any other exception
        raised in the calling thread) destroys the sandboxes of this call and no others. They carry the label
        ``clona.boot.id``, which finds the one whose create has no known outcome. The exception has a note with the
        call that lists them when a create has no known outcome or a sandbox could not be destroyed.
        ``auto_stop_ttl_secs`` or ``no_auto_stop`` applies to every sandbox of the stack.
        """
        if timeout_secs <= 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")
        if poll_interval_secs <= 0:
            raise InvalidArgumentError(
                "poll_interval_secs must be positive",
                code="invalid_argument",
            )

        cfg = (
            config_path
            if isinstance(config_path, StackConfig)
            else load_stack_config(config_path)
        )
        plan = cfg.resolve(stack_name=name)
        booted: list[StackServiceInstance] = []
        created: list[str] = []
        boot_id = secrets.token_hex(16)
        stop = threading.Event()
        # The services whose create was sent, and may have made a sandbox that `created` lacks.
        in_flight: set[str] = set()
        rollback_started = threading.Event()
        find_call = f"`list_sandboxes(live=True, labels={{'{_BOOT_ID_LABEL}': '{boot_id}'}})`"
        deadline = time.monotonic() + float(timeout_secs)

        def check_stop(service: str) -> None:
            if stop.is_set():
                raise ClonaError(f"the boot of service {service!r} was stopped", code="internal")

        def roll_back() -> None:
            for sandbox_id in created[::-1]:
                try:
                    self.destroy_sandbox(sandbox_id)
                except NotFoundError:
                    pass
                except Exception:
                    continue
                # Only now: a destroy that failed or was interrupted is left to the next rollback.
                created.remove(sandbox_id)

        def roll_back_in_flight() -> None:
            with contextlib.suppress(Exception):
                for sandbox in self.list_sandboxes(live=True, labels={_BOOT_ID_LABEL: boot_id}):
                    if sandbox.sandbox_id not in created:
                        created.append(sandbox.sandbox_id)
            roll_back()

        def boot_one(spec: ResolvedServiceSpec, admitted: threading.Event) -> StackServiceInstance:
            while not admitted.wait(0.05):
                check_stop(spec.name)
            check_stop(spec.name)
            in_flight.add(spec.name)
            try:
                sbx = self.create_sandbox(
                    spec.image,
                    arch=spec.arch,
                    cpu_features=spec.cpu_features,
                    size=spec.size,
                    labels={_BOOT_ID_LABEL: boot_id},
                    name=spec.name,
                    from_snapshot=spec.snapshot,
                    stack=plan.stack_name,
                    service=spec.name,
                    env=spec.env,
                    extra_hosts=spec.hosts,
                    auto_stop_ttl_secs=auto_stop_ttl_secs,
                    no_auto_stop=no_auto_stop,
                )
            except ClonaError as error:
                is_unknown = isinstance(error, (TransportError, InternalError, UnavailableError, ClonaTimeoutError))
                if not is_unknown or error.details.get("sandbox_created") is False:
                    in_flight.discard(spec.name)
                raise
            created.append(sbx.sandbox_id)
            in_flight.discard(spec.name)
            if rollback_started.is_set():
                # Answered after a second interrupt: the last rollback may have read `created` already.
                with contextlib.suppress(Exception):
                    self.destroy_sandbox(sbx.sandbox_id)
            while sbx.status != "running":
                if sbx.status in {"failed", "terminated"}:
                    raise ClonaError(
                        f"service {spec.name!r} ({sbx.sandbox_id}) entered status {sbx.status!r}",
                        code="internal",
                    )
                if time.monotonic() >= deadline:
                    raise ClonaTimeoutError(
                        f"timed out waiting for service {spec.name!r} ({sbx.sandbox_id}) to reach running",
                        code="timeout",
                        retryable=True,
                    )
                stop.wait(min(poll_interval_secs, max(0.01, deadline - time.monotonic())))
                check_stop(spec.name)
                sbx = self.get_sandbox(sbx.sandbox_id)

            startup_exec: ExecResult | None = None
            if spec.command is not None:
                check_stop(spec.name)
                startup_exec = self.exec_sandbox(sbx.sandbox_id, spec.command)
                if startup_exec.exit_code != 0:
                    raise ClonaError(
                        f"startup command for service {spec.name!r} failed "
                        f"(exit_code={startup_exec.exit_code}): {startup_exec.stderr}",
                        code="startup_failed",
                    )

            return StackServiceInstance(
                service=spec.name,
                sandbox=sbx,
                dns_host=spec.dns_host,
                startup_exec=startup_exec,
            )

        # Every create runs in the pool: an interrupt is raised in the calling thread, where it would drop the
        # answer that names the sandbox to destroy.
        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                try:
                    for wave in plan.waves:
                        # An interrupt inside submit can hide its thread from the pool, which then does not wait
                        # for it: no service is created before the whole wave is submitted.
                        admitted = threading.Event()
                        futures = [pool.submit(boot_one, spec, admitted) for spec in wave]
                        admitted.set()
                        booted.extend(fut.result() for fut in futures)
                except BaseException:
                    stop.set()
                    if rollback_on_error:
                        # A startup command ends with its sandbox, and the pool waits for it.
                        roll_back()
                    raise
        except BaseException as error:
            has_unknown_create = bool(in_flight)
            if has_unknown_create:
                # Before the rollback, which an interrupt can end.
                error.add_note(
                    f"The outcome of a create is unknown: {find_call} finds the sandboxes of this call that "
                    "still run or start later."
                )
            if rollback_on_error:
                rollback_started.set()
                try:
                    roll_back()
                    if has_unknown_create:
                        roll_back_in_flight()
                finally:
                    if created and not has_unknown_create:
                        error.add_note(
                            f"The rollback did not destroy every sandbox: {find_call} finds those that still run."
                        )
            raise

        return StackUpResult(stack=plan.stack_name, services=tuple(booted))

    def stack_from_toml(
        self,
        config_path: str | Path | StackConfig = "clona.toml",
        *,
        name: str | None = None,
        timeout_secs: float = 120.0,
        poll_interval_secs: float = 0.5,
        rollback_on_error: bool = True,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ManagedStackHandle:
        """:meth:`stack_up` as a context manager that destroys the stack when the block ends."""
        result = self.stack_up(
            config_path,
            name=name,
            timeout_secs=timeout_secs,
            poll_interval_secs=poll_interval_secs,
            rollback_on_error=rollback_on_error,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )
        return ManagedStackHandle(self, result)

    # ------------------------------------------------------------------
    # Snapshots
    # ------------------------------------------------------------------

    def list_snapshots(
        self,
        *,
        limit: int | None = None,
        arch: CpuArch | None = None,
    ) -> list[Snapshot]:
        """Lists your snapshots, optionally filtered by CPU ``arch``."""
        params: list[tuple[str, str]] = []
        if limit is not None:
            params.append(("limit", str(limit)))
        if arch is not None:
            params.append(("arch", normalize_cpu_arch(arch)))
        path = "/v1/snapshots"
        if params:
            path = f"{path}?{urllib.parse.urlencode(params)}"
        data = self._envelope_request("GET", path, None)
        raw = data.get("snapshots")
        if not isinstance(raw, list):
            raise TransportError("missing snapshots list", code="transport")
        return [Snapshot.from_dict(item) for item in raw]

    def get_snapshot(self, snapshot_id: str) -> Snapshot:
        """Fetches metadata for one snapshot.

        Raises ``ConflictError`` while the snapshot is still being made, and ``InternalError`` once it failed:
        ``details`` hold its ``save``, and the ``error_code`` and ``snapshot_id`` a refused snapshot has.
        """
        quoted = urllib.parse.quote(snapshot_id, safe="")
        data = self._envelope_request("GET", f"/v1/snapshots/{quoted}", None)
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

    def delete_snapshot(self, snapshot_id: str) -> bool:
        """Deletes one snapshot."""
        quoted = urllib.parse.quote(snapshot_id, safe="")
        data = self._envelope_request("DELETE", f"/v1/snapshots/{quoted}", None)
        return parse_bool_field(data, "deleted")

    # ------------------------------------------------------------------
    # Images
    # ------------------------------------------------------------------

    def list_images(
        self,
        *,
        limit: int | None = None,
        arch: CpuArch | None = None,
    ) -> list[Image]:
        """Lists registered guest images, optionally filtered by CPU ``arch``."""
        params: list[tuple[str, str]] = []
        if limit is not None:
            params.append(("limit", str(limit)))
        if arch is not None:
            params.append(("arch", normalize_cpu_arch(arch)))
        path = "/v1/images"
        if params:
            path = f"{path}?{urllib.parse.urlencode(params)}"
        data = self._envelope_request("GET", path, None)
        raw = data.get("images")
        if not isinstance(raw, list):
            raise TransportError("missing images list", code="transport")
        return [Image.from_dict(item) for item in raw]

    def register_image(
        self,
        name: str,
        kernel_path: str,
        rootfs_path: str,
        *,
        arch: CpuArch | None = None,
        digest: str | None = None,
    ) -> Image:
        """Records a guest image under ``name`` with the paths of its kernel and rootfs. Nothing is uploaded."""
        body: dict[str, Any] = {
            "name": name,
            "kernel_path": kernel_path,
            "rootfs_path": rootfs_path,
        }
        if arch is not None:
            body["arch"] = normalize_cpu_arch(arch)
        if digest is not None:
            body["digest"] = digest
        data = self._envelope_request("POST", "/v1/images", body)
        inner = data.get("image")
        if not isinstance(inner, Mapping):
            raise TransportError("missing image object", code="transport")
        return Image.from_dict(inner)

    # ------------------------------------------------------------------
    # GitHub Actions Runner Pools
    # ------------------------------------------------------------------

    def list_runner_pools(self, *, repo: str | None = None) -> list[RunnerPool]:
        """Lists your GitHub Actions JIT runner pools, with the jobs that wait for a runner of each."""
        path = "/v1/runner-pools"
        if repo is not None:
            query = urllib.parse.urlencode({"repo": repo})
            path = f"{path}?{query}"
        data = self._envelope_request("GET", path, None)
        return RunnerPool.list_from_dict(data)

    def create_runner_pool(
        self,
        pool_name: str,
        repo: str,
        labels: Sequence[str] | str,
        image: str,
        *,
        snapshot_id: str | None = None,
        max_concurrency: int | None = None,
        size: str | None = None,
        extra_hosts: Mapping[str, str] | None = None,
    ) -> RunnerPool:
        """Creates a GitHub Actions JIT runner pool."""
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
        data = self._envelope_request("POST", "/v1/runner-pools", body)
        inner = data.get("pool")
        if not isinstance(inner, Mapping):
            raise TransportError("missing pool object", code="transport")
        return RunnerPool.from_dict(inner)

    def set_runner_pool_warm_snapshot(self, pool_name: str, snapshot_id: str) -> RunnerPool:
        """Pins a warm runner snapshot on an existing runner pool."""
        quoted = urllib.parse.quote(pool_name, safe="")
        data = self._envelope_request(
            "POST",
            f"/v1/runner-pools/{quoted}/warm-snapshot",
            {"snapshot_id": snapshot_id},
        )
        inner = data.get("pool")
        if not isinstance(inner, Mapping):
            raise TransportError("missing pool object", code="transport")
        return RunnerPool.from_dict(inner)

    def clear_runner_pool_warm_snapshot(self, pool_name: str) -> RunnerPool:
        """Takes the warm runner snapshot off a runner pool: its next runners start cold."""
        quoted = urllib.parse.quote(pool_name, safe="")
        data = self._envelope_request("DELETE", f"/v1/runner-pools/{quoted}/warm-snapshot", None)
        inner = data.get("pool")
        if not isinstance(inner, Mapping):
            raise TransportError("missing pool object", code="transport")
        return RunnerPool.from_dict(inner)

    def delete_runner_pool(self, pool_name: str) -> bool:
        """Deletes a GitHub Actions runner pool."""
        quoted = urllib.parse.quote(pool_name, safe="")
        data = self._envelope_request("DELETE", f"/v1/runner-pools/{quoted}", None)
        return parse_bool_field(data, "deleted")

    # ------------------------------------------------------------------
    # MCP JSON-RPC 2.0 (/v1/mcp)
    # ------------------------------------------------------------------

    def mcp_request(
        self,
        method: str,
        params: Mapping[str, Any] | None = None,
        *,
        request_id: int | str = 1,
    ) -> dict[str, Any]:
        """Sends one raw JSON-RPC 2.0 MCP request to ``POST /v1/mcp``."""
        payload: dict[str, Any] = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
        }
        if params is not None:
            payload["params"] = dict(params)
        resp = self._raw_json_request("POST", "/v1/mcp", payload)
        if not isinstance(resp, dict):
            raise TransportError("unexpected non-object MCP response", code="transport")
        return resp

    def mcp_list_tools(self) -> list[McpTool]:
        """Lists MCP tools advertised by ``/v1/mcp``."""
        resp = self.mcp_request("tools/list", {})
        if "error" in resp and isinstance(resp["error"], Mapping):
            err = resp["error"]
            raise ClonaError(
                str(err.get("message", "MCP error")),
                code="mcp_error",
            )
        result = resp.get("result")
        if not isinstance(result, Mapping) or not isinstance(result.get("tools"), list):
            raise TransportError("missing MCP tools list", code="transport")
        return [McpTool.from_dict(item) for item in result["tools"]]

    def mcp_call_tool(
        self,
        name: str,
        arguments: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Invokes one MCP tool on ``/v1/mcp`` and returns its structured result payload."""
        resp = self.mcp_request(
            "tools/call",
            {"name": name, "arguments": dict(arguments) if arguments is not None else {}},
        )
        if "error" in resp and isinstance(resp["error"], Mapping):
            err = resp["error"]
            raise ClonaError(str(err.get("message", "MCP error")), code="mcp_error")
        result = resp.get("result")
        if not isinstance(result, Mapping):
            raise TransportError("missing MCP tool result", code="transport")
        if result.get("isError") is True:
            structured = result.get("structuredContent")
            if isinstance(structured, Mapping):
                err_obj = structured.get("error")
                if isinstance(err_obj, Mapping):
                    wire = WireError.from_dict(err_obj)
                    raise error_from_wire(wire.code, wire.message, retryable=wire.retryable, details=wire.details)
            raise ClonaError(f"MCP tool {name} returned error", code="mcp_tool_error")
        return dict(result)

    # ------------------------------------------------------------------
    # Wire transport & envelope decoding
    # ------------------------------------------------------------------

    def _build_headers(
        self,
        has_body: bool,
        *,
        accept: str = "application/json",
        include_auth: bool = True,
    ) -> dict[str, str]:
        headers: dict[str, str] = {
            "Accept": accept,
            TRACEPARENT_HEADER: self._traceparent or generate_traceparent(),
        }
        if has_body:
            headers["Content-Type"] = "application/json"
        if include_auth and self._api_key is not None:
            headers["Authorization"] = f"Bearer {self._api_key}"
        return headers

    def _read_refusal(self, method: str, path: str, refusal: urllib.error.HTTPError) -> bytes:
        try:
            return refusal.read()
        except (OSError, http.client.HTTPException) as exc:
            raise self._unanswered_error(method, path, exc, status_code=refusal.code) from exc
        finally:
            refusal.close()

    def _unanswered_error(
        self,
        method: str,
        path: str,
        cause: Exception,
        *,
        status_code: int | None = None,
    ) -> TransportError:
        """The error of a request sent and left without its whole answer: the API may have run it."""
        status = "" if status_code is None else f" (HTTP {status_code})"
        return TransportError(
            f"no complete answer from {self._endpoint}{path}{status}: {cause}{self._unanswered_hint(method, path)}",
            code="transport",
            status_code=status_code,
            retryable=True,
        )

    @staticmethod
    def _unanswered_hint(method: str, path: str) -> str:
        """What an unanswered request may have left running, empty when it leaves nothing to look for."""
        if method == "POST" and _START_PATH.fullmatch(path):
            return ". A sandbox may exist: look for it with list_sandboxes()"
        if method == "DELETE" and path.startswith("/v1/stacks/"):
            return ". Sandboxes of the stack may still exist: look for them with list_sandboxes()"
        named = _SANDBOX_PATH.match(path)
        if named is None:
            return ""
        return f". Sandbox {named['sandbox_id']} may still exist: read its status with get_sandbox()"

    def _raw_binary_request(
        self,
        method: str,
        path: str,
        *,
        accept: str = "application/octet-stream",
    ) -> bytes:
        url = f"{self._endpoint}{path}"
        req = urllib.request.Request(
            url,
            data=None,
            headers=self._build_headers(False, accept=accept),
            method=method,
        )
        try:
            with self._opener.open(req, timeout=self._timeout_secs) as resp:
                return bytes(resp.read())
        except urllib.error.HTTPError as exc:
            status_code = int(exc.code)
            raw_bytes = self._read_refusal(method, path, exc)
            self._raise_http_envelope_or_transport(raw_bytes, status_code)
            raise AssertionError("unreachable")  # pragma: no cover
        except urllib.error.URLError as exc:
            raise TransportError(
                f"request to {url} failed: {exc.reason}",
                code="transport",
                retryable=True,
            ) from exc
        except http.client.InvalidURL as exc:
            raise TransportError(
                f"request to {url} failed: {exc}",
                code="transport",
                retryable=True,
            ) from exc
        except (OSError, http.client.HTTPException) as exc:
            raise self._unanswered_error(method, path, exc) from exc

    def _raw_json_request(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None,
        *,
        timeout_secs: float | None = None,
    ) -> Any:
        url = f"{self._endpoint}{path}"
        encoded_body = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            url,
            data=encoded_body,
            headers=self._build_headers(encoded_body is not None, include_auth=(path != "/healthz")),
            method=method,
        )
        effective_timeout = self._timeout_secs if timeout_secs is None else timeout_secs
        try:
            with self._opener.open(req, timeout=effective_timeout) as resp:
                raw_bytes = resp.read()
                status_code = int(resp.status)
        except urllib.error.HTTPError as exc:
            status_code = int(exc.code)
            raw_bytes = self._read_refusal(method, path, exc)
            self._raise_http_envelope_or_transport(raw_bytes, status_code)
        except urllib.error.URLError as exc:
            raise TransportError(
                f"request to {url} failed: {exc.reason}",
                code="transport",
                retryable=True,
            ) from exc
        except http.client.InvalidURL as exc:
            raise TransportError(
                f"request to {url} failed: {exc}",
                code="transport",
                retryable=True,
            ) from exc
        except (OSError, http.client.HTTPException) as exc:
            raise self._unanswered_error(method, path, exc) from exc

        try:
            return json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TransportError(
                f"invalid JSON response (HTTP {status_code})",
                code="transport",
                status_code=status_code,
            ) from exc

    def _raise_http_envelope_or_transport(self, raw_bytes: bytes, status_code: int) -> None:
        try:
            parsed = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise TransportError(
                f"HTTP {status_code} with non-JSON error body",
                code="transport",
                status_code=status_code,
            ) from exc

        if isinstance(parsed, Mapping) and isinstance(parsed.get("error"), Mapping):
            wire = WireError.from_dict(parsed["error"])
            raise error_from_wire(
                wire.code,
                wire.message,
                retryable=wire.retryable,
                status_code=status_code,
                details=wire.details,
            )
        raise TransportError(
            f"HTTP {status_code} error without Clona error envelope",
            code="transport",
            status_code=status_code,
        )

    def _envelope_request(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None,
        *,
        timeout_secs: float | None = None,
    ) -> Mapping[str, Any]:
        raw = self._raw_json_request(method, path, body, timeout_secs=timeout_secs)
        envelope = self._parse_envelope(raw)
        if envelope.status == "error":
            wire = envelope.error or WireError(code="internal", message="unknown error", retryable=False)
            raise error_from_wire(wire.code, wire.message, retryable=wire.retryable, details=wire.details)
        if not isinstance(envelope.data, Mapping):
            raise TransportError("envelope status=ok missing data object", code="transport")
        return envelope.data

    def _parse_envelope(self, raw: Any) -> Envelope[Any]:
        if not isinstance(raw, Mapping):
            raise TransportError("expected JSON envelope object", code="transport")
        version = raw.get("version")
        status = raw.get("status")
        if isinstance(version, bool) or not isinstance(version, int) or not isinstance(status, str):
            raise TransportError("malformed Clona envelope header", code="transport")
        err_raw = raw.get("error")
        wire_err = WireError.from_dict(err_raw) if isinstance(err_raw, Mapping) else None
        return Envelope(version=version, status=status, data=raw.get("data"), error=wire_err)
