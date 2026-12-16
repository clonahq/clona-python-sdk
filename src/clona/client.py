"""Zero-dependency HTTP client for the Clona control-plane REST and MCP APIs."""

from __future__ import annotations

import json
import os
import secrets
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
    InvalidArgumentError,
    NotFoundError,
    TimeoutError as ClonaTimeoutError,
    TransportError,
    error_from_wire,
)
from clona.handles import ManagedStackHandle, SandboxHandle, StackHandle
from clona.models import (
    VALID_VM_SIZES,
    AutoResizePolicy,
    Envelope,
    ExecResult,
    ForkResult,
    Image,
    McpTool,
    NetworkPolicyRule,
    ResizeResult,
    RunnerPool,
    Sandbox,
    SandboxEvent,
    SecretBindingRule,
    Snapshot,
    StackDestroyResult,
    StackForkResult,
    StackSnapshot,
    StackSummary,
    WireError,
    parse_bool_field,
)
from clona.stack_config import (
    ResolvedServiceSpec,
    StackConfig,
    StackServiceInstance,
    StackUpResult,
    load_stack_config,
)

TENANT_HEADER = "x-clona-tenant-id"
TRACEPARENT_HEADER = "traceparent"
ENV_CLONA_STACK = "CLONA_STACK"
ENV_CLONA_SERVICE = "CLONA_SERVICE"
PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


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


def _normalize_vm_size(size: str) -> str:
    cleaned = size.strip().lower()
    if cleaned not in VALID_VM_SIZES:
        raise InvalidArgumentError(
            f"invalid VM size {size!r}; expected one of s, m, l, xl",
            code="invalid_argument",
        )
    return cleaned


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
    """Synchronous stdlib-only client for the Clona control-plane API."""

    def __init__(
        self,
        endpoint: str,
        tenant: str | None = None,
        *,
        token: str | None = None,
        timeout_secs: float = 60.0,
        traceparent: str | None = None,
    ) -> None:
        cleaned = endpoint.strip().rstrip("/")
        if not cleaned:
            raise InvalidArgumentError("endpoint must not be empty", code="invalid_argument")
        if timeout_secs <= 0:
            raise InvalidArgumentError("timeout_secs must be positive", code="invalid_argument")
        resolved_token = token
        if resolved_token is None:
            resolved_token = os.environ.get("CLONA_TOKEN") or os.environ.get("CLONA_API_KEY")
        cleaned_token = resolved_token.strip() if resolved_token is not None else ""
        self._endpoint = cleaned
        self._tenant = tenant
        self._token: str | None = cleaned_token or None
        self._timeout_secs = float(timeout_secs)
        self._traceparent = traceparent
        self._opener = urllib.request.build_opener(_AuthSafeRedirectHandler())

    @property
    def endpoint(self) -> str:
        return self._endpoint

    @property
    def tenant(self) -> str | None:
        return self._tenant

    @property
    def token(self) -> str | None:
        return self._token

    @property
    def timeout_secs(self) -> float:
        return self._timeout_secs

    @property
    def traceparent(self) -> str | None:
        return self._traceparent

    def with_tenant(self, tenant: str) -> ClonaClient:
        """Returns a new client instance scoped to ``tenant``."""
        return ClonaClient(
            self._endpoint,
            tenant=tenant,
            token=self._token or "",
            timeout_secs=self._timeout_secs,
            traceparent=self._traceparent,
        )

    def with_token(self, token: str | None) -> ClonaClient:
        """Returns a new client instance authenticating with ``token``."""
        return ClonaClient(
            self._endpoint,
            tenant=self._tenant,
            token=token if token is not None else "",
            timeout_secs=self._timeout_secs,
            traceparent=self._traceparent,
        )

    def with_traceparent(self, traceparent: str | None) -> ClonaClient:
        """Returns a new client instance propagating an explicit W3C ``traceparent``."""
        return ClonaClient(
            self._endpoint,
            tenant=self._tenant,
            token=self._token or "",
            timeout_secs=self._timeout_secs,
            traceparent=traceparent,
        )

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------

    def healthz(self) -> dict[str, Any]:
        """Probes ``GET /healthz`` on the control plane."""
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
        vcpus: int | None = None,
        memory_mib: int | None = None,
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
    ) -> Sandbox:
        """Creates a new sandbox, optionally joining a named stack with ``{{sandbox:<peer>}}`` env."""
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
        if vcpus is not None:
            body["vcpus"] = vcpus
        if memory_mib is not None:
            body["memory_mib"] = memory_mib
        if size is not None:
            body["size"] = _normalize_vm_size(size)
        if auto_resize is not None:
            if isinstance(auto_resize, AutoResizePolicy):
                body["auto_resize"] = auto_resize.to_dict()
            else:
                ar_dict = dict(auto_resize)
                if "max_size" in ar_dict and isinstance(ar_dict["max_size"], str):
                    ar_dict["max_size"] = _normalize_vm_size(ar_dict["max_size"])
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
    ) -> list[Sandbox]:
        """Lists sandboxes in the current tenant, optionally filtered by ``labels``."""
        params: list[tuple[str, str]] = []
        if limit is not None:
            params.append(("limit", str(limit)))
        if labels:
            for key, value in labels.items():
                params.append(("label", f"{key}={value}"))
        path = "/v1/sandboxes"
        if params:
            path = f"{path}?{urllib.parse.urlencode(params)}"
        data = self._envelope_request("GET", path, None)
        raw = data.get("sandboxes")
        if not isinstance(raw, list):
            raise TransportError("missing sandboxes list", code="transport")
        return [Sandbox.from_dict(item) for item in raw]

    def resize_sandbox(
        self,
        sandbox_id: str,
        target_size: str,
        *,
        reason: str | None = None,
    ) -> ResizeResult:
        """Requests a live vertical resize to ``target_size`` (``s``, ``m``, ``l``, or ``xl``)."""
        if not sandbox_id or not sandbox_id.strip():
            raise InvalidArgumentError("sandbox_id must not be empty", code="invalid_argument")
        quoted = urllib.parse.quote(sandbox_id, safe="")
        body: dict[str, Any] = {"target_size": _normalize_vm_size(target_size)}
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
    ) -> ExecResult:
        """Executes ``command`` inside a running sandbox."""
        quoted = urllib.parse.quote(sandbox_id, safe="")
        body: dict[str, Any] = {"command": command}
        if timeout_secs is not None:
            body["timeout_secs"] = timeout_secs
        data = self._envelope_request("POST", f"/v1/sandboxes/{quoted}/exec", body)
        return ExecResult.from_dict(data)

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
        """Captures an immutable snapshot of ``sandbox_id``."""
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
        vcpus: int | None = None,
        memory_mib: int | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        allow_cold_start: bool = False,
    ) -> Sandbox:
        """Restores a new sandbox from ``snapshot_id``.

        Fails closed when ``snapshot_id`` is unavailable on an eligible host unless
        ``allow_cold_start=True`` is explicitly passed; check ``sandbox.boot_mode``
        (``"snapshot"`` vs ``"cold_start"``) and ``sandbox.cold_start_reason``.
        """
        body: dict[str, Any] = {"snapshot_id": snapshot_id}
        if vcpus is not None:
            body["vcpus"] = vcpus
        if memory_mib is not None:
            body["memory_mib"] = memory_mib
        if extra_hosts:
            body["extra_hosts"] = dict(extra_hosts)
        if allow_cold_start:
            body["allow_cold_start"] = True
        data = self._envelope_request("POST", "/v1/sandboxes/restore", body)
        return Sandbox.from_dict(data)

    def fork_sandbox(
        self,
        sandbox_id: str,
        *,
        count: int | None = None,
        extra_hosts: Mapping[str, str] | None = None,
    ) -> ForkResult:
        """Forks one or more independent sandboxes from ``sandbox_id``."""
        quoted = urllib.parse.quote(sandbox_id, safe="")
        body: dict[str, Any] = {}
        if count is not None:
            body["count"] = count
        if extra_hosts:
            body["extra_hosts"] = dict(extra_hosts)
        data = self._envelope_request("POST", f"/v1/sandboxes/{quoted}/fork", body)
        return ForkResult.from_dict(data)

    def destroy_sandbox(self, sandbox_id: str) -> bool:
        """Destroys ``sandbox_id`` and releases its compute resources."""
        quoted = urllib.parse.quote(sandbox_id, safe="")
        data = self._envelope_request("DELETE", f"/v1/sandboxes/{quoted}", None)
        return parse_bool_field(data, "destroyed")

    def sandbox(
        self,
        image: str,
        *,
        vcpus: int | None = None,
        memory_mib: int | None = None,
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
    ) -> SandboxHandle:
        """Creates a sandbox wrapped in a leak-free RAII context manager."""
        sbx = self.create_sandbox(
            image,
            vcpus=vcpus,
            memory_mib=memory_mib,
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
        """Lists tenant-scoped operational and billing lifecycle events (newest first)."""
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

    def create_network_policy(
        self,
        name: str,
        *,
        selector: Mapping[str, str] | None = None,
        egress_allow: Sequence[str] | None = None,
        egress_deny: Sequence[str] | None = None,
        allow_default_egress: bool = True,
    ) -> NetworkPolicyRule:
        """Creates a tenant-scoped label-selector egress network policy rule."""
        body: dict[str, Any] = {
            "name": name,
            "selector": dict(selector) if selector else {},
            "egress_allow": list(egress_allow) if egress_allow else [],
            "egress_deny": list(egress_deny) if egress_deny else [],
            "allow_default_egress": allow_default_egress,
        }
        data = self._envelope_request("POST", "/v1/policies/network", body)
        return NetworkPolicyRule.from_dict(data)

    def list_network_policies(self) -> list[NetworkPolicyRule]:
        """Lists all egress network policy rules owned by the current tenant."""
        data = self._envelope_request("GET", "/v1/policies/network", None)
        raw = data.get("policies")
        if not isinstance(raw, list):
            raise TransportError("missing policies list", code="transport")
        return [NetworkPolicyRule.from_dict(item) for item in raw]

    def delete_network_policy(self, policy_id: str) -> bool:
        """Deletes a tenant-scoped egress network policy rule by ID."""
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
    ) -> SecretBindingRule:
        """Creates an encrypted label-selector secret binding injected into matching VMs at boot."""
        body: dict[str, Any] = {
            "name": name,
            "selector": dict(selector) if selector else {},
            "env_key": env_key,
            "secret_value": secret_value,
        }
        data = self._envelope_request("POST", "/v1/policies/secrets", body)
        return SecretBindingRule.from_dict(data)

    def list_secret_bindings(self) -> list[SecretBindingRule]:
        """Lists secret binding metadata for the current tenant (never returns secret values)."""
        data = self._envelope_request("GET", "/v1/policies/secrets", None)
        raw = data.get("bindings")
        if not isinstance(raw, list):
            raise TransportError("missing bindings list", code="transport")
        return [SecretBindingRule.from_dict(item) for item in raw]

    def delete_secret_binding(self, binding_id: str) -> bool:
        """Deletes a tenant-scoped encrypted secret binding by ID."""
        quoted = urllib.parse.quote(binding_id, safe="")
        data = self._envelope_request("DELETE", f"/v1/policies/secrets/{quoted}", None)
        return parse_bool_field(data, "deleted")

    # ------------------------------------------------------------------
    # Named Stacks
    # ------------------------------------------------------------------

    def list_stacks(self) -> list[StackSummary]:
        """Lists active named stacks in the current tenant."""
        data = self._envelope_request("GET", "/v1/stacks", None)
        raw = data.get("stacks")
        if not isinstance(raw, list):
            raise TransportError("missing stacks list", code="transport")
        return [StackSummary.from_dict(item) for item in raw]

    def snapshot_stack(self, stack: str, *, label: str | None = None) -> StackSnapshot:
        """Snapshots every active service in ``stack``."""
        quoted = urllib.parse.quote(stack, safe="")
        body: dict[str, Any] = {}
        if label is not None:
            body["label"] = label
        data = self._envelope_request("POST", f"/v1/stacks/{quoted}/snapshot", body)
        return StackSnapshot.from_dict(data)

    def fork_stack(self, source_stack: str, target_stack: str) -> StackForkResult:
        """Snapshots and forks every active service in ``source_stack`` into ``target_stack``."""
        quoted = urllib.parse.quote(source_stack, safe="")
        data = self._envelope_request(
            "POST",
            f"/v1/stacks/{quoted}/fork",
            {"target_stack": target_stack},
        )
        return StackForkResult.from_dict(data)

    def destroy_stack(self, stack: str) -> StackDestroyResult:
        """Destroys every active sandbox belonging to ``stack``."""
        quoted = urllib.parse.quote(stack, safe="")
        data = self._envelope_request("DELETE", f"/v1/stacks/{quoted}", None)
        return StackDestroyResult.from_dict(data)

    def forked_stack(self, source_stack: str, target_stack: str) -> StackHandle:
        """Forks ``source_stack`` into ``target_stack`` wrapped in a leak-free context manager."""
        forked = self.fork_stack(source_stack, target_stack)
        return StackHandle(self, forked)

    def stack_up(
        self,
        config_path: str | Path | StackConfig = "clona.toml",
        *,
        name: str | None = None,
        timeout_secs: float = 120.0,
        poll_interval_secs: float = 0.5,
        rollback_on_error: bool = True,
    ) -> StackUpResult:
        """Boots a declarative ``clona.toml`` stack in topological dependency waves."""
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
        deadline = time.monotonic() + float(timeout_secs)

        def boot_one(spec: ResolvedServiceSpec) -> StackServiceInstance:
            sbx = self.create_sandbox(
                spec.image,
                vcpus=spec.vcpus,
                memory_mib=spec.memory_mib,
                name=spec.name,
                from_snapshot=spec.snapshot,
                stack=plan.stack_name,
                service=spec.name,
                env=spec.env,
                extra_hosts=spec.hosts,
            )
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
                time.sleep(min(poll_interval_secs, max(0.01, deadline - time.monotonic())))
                sbx = self.get_sandbox(sbx.sandbox_id)

            startup_exec: ExecResult | None = None
            if spec.command is not None:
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

        try:
            for wave in plan.waves:
                if len(wave) == 1:
                    booted.append(boot_one(wave[0]))
                else:
                    with ThreadPoolExecutor(max_workers=min(8, len(wave))) as pool:
                        futures = [pool.submit(boot_one, spec) for spec in wave]
                        for fut in futures:
                            booted.append(fut.result())
        except Exception:
            if rollback_on_error:
                try:
                    self.destroy_stack(plan.stack_name)
                except (NotFoundError, Exception):
                    pass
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
    ) -> ManagedStackHandle:
        """Boots a declarative ``clona.toml`` stack wrapped in a leak-free RAII context manager."""
        result = self.stack_up(
            config_path,
            name=name,
            timeout_secs=timeout_secs,
            poll_interval_secs=poll_interval_secs,
            rollback_on_error=rollback_on_error,
        )
        return ManagedStackHandle(self, result)

    # ------------------------------------------------------------------
    # Snapshots
    # ------------------------------------------------------------------

    def list_snapshots(self, *, limit: int | None = None) -> list[Snapshot]:
        """Lists snapshots owned by the current tenant."""
        path = "/v1/snapshots"
        if limit is not None:
            path = f"{path}?limit={limit}"
        data = self._envelope_request("GET", path, None)
        raw = data.get("snapshots")
        if not isinstance(raw, list):
            raise TransportError("missing snapshots list", code="transport")
        return [Snapshot.from_dict(item) for item in raw]

    def get_snapshot(self, snapshot_id: str) -> Snapshot:
        """Fetches metadata for one snapshot."""
        quoted = urllib.parse.quote(snapshot_id, safe="")
        data = self._envelope_request("GET", f"/v1/snapshots/{quoted}", None)
        inner = data.get("snapshot")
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

    def list_images(self, *, limit: int | None = None) -> list[Image]:
        """Lists registered guest images."""
        path = "/v1/images"
        if limit is not None:
            path = f"{path}?limit={limit}"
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
        digest: str | None = None,
    ) -> Image:
        """Registers a guest kernel + rootfs image in the catalog."""
        body: dict[str, Any] = {
            "name": name,
            "kernel_path": kernel_path,
            "rootfs_path": rootfs_path,
        }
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
        """Lists GitHub Actions JIT runner pools in the current tenant."""
        path = "/v1/runner-pools"
        if repo is not None:
            query = urllib.parse.urlencode({"repo": repo})
            path = f"{path}?{query}"
        data = self._envelope_request("GET", path, None)
        raw = data.get("pools")
        if not isinstance(raw, list):
            raise TransportError("missing pools list", code="transport")
        return [RunnerPool.from_dict(item) for item in raw]

    def create_runner_pool(
        self,
        pool_name: str,
        repo: str,
        labels: Sequence[str] | str,
        image: str,
        *,
        snapshot_id: str | None = None,
        max_concurrency: int | None = None,
        vcpus: int | None = None,
        memory_mib: int | None = None,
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
        if vcpus is not None:
            body["vcpus"] = vcpus
        if memory_mib is not None:
            body["memory_mib"] = memory_mib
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
                    raise error_from_wire(wire.code, wire.message, retryable=wire.retryable)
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
        if include_auth and self._token is not None:
            headers["Authorization"] = f"Bearer {self._token}"
        if self._tenant is not None:
            headers[TENANT_HEADER] = self._tenant
        return headers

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
            try:
                status_code = int(exc.code)
                raw_bytes = exc.read()
            finally:
                exc.close()
            self._raise_http_envelope_or_transport(raw_bytes, status_code)
            raise AssertionError("unreachable")  # pragma: no cover
        except urllib.error.URLError as exc:
            raise TransportError(
                f"request to {url} failed: {exc.reason}",
                code="transport",
                retryable=True,
            ) from exc
        except OSError as exc:
            raise TransportError(
                f"socket error talking to {url}: {exc}",
                code="transport",
                retryable=True,
            ) from exc

    def _raw_json_request(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None,
    ) -> Any:
        url = f"{self._endpoint}{path}"
        encoded_body = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(
            url,
            data=encoded_body,
            headers=self._build_headers(encoded_body is not None, include_auth=(path != "/healthz")),
            method=method,
        )
        try:
            with self._opener.open(req, timeout=self._timeout_secs) as resp:
                raw_bytes = resp.read()
                status_code = int(resp.status)
        except urllib.error.HTTPError as exc:
            try:
                status_code = int(exc.code)
                raw_bytes = exc.read()
            finally:
                exc.close()
            self._raise_http_envelope_or_transport(raw_bytes, status_code)
        except urllib.error.URLError as exc:
            raise TransportError(
                f"request to {url} failed: {exc.reason}",
                code="transport",
                retryable=True,
            ) from exc
        except OSError as exc:
            raise TransportError(
                f"socket error talking to {url}: {exc}",
                code="transport",
                retryable=True,
            ) from exc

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
    ) -> Mapping[str, Any]:
        raw = self._raw_json_request(method, path, body)
        envelope = self._parse_envelope(raw)
        if envelope.status == "error":
            wire = envelope.error or WireError(code="internal", message="unknown error", retryable=False)
            raise error_from_wire(wire.code, wire.message, retryable=wire.retryable)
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
