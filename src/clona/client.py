"""Zero-dependency HTTP client for the Clona REST and MCP APIs."""

from __future__ import annotations

import dataclasses
import inspect
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from typing import Any, TypeVar

from clona._local_files import write_owner_only_file
from clona._operations import (
    health,
    images,
    mcp,
    policies,
    runner_pools,
    sandboxes,
    snapshots,
    stacks,
)
from clona._operations.operation import Operation
from clona._operations.sandboxes import EXEC_HTTP_TIMEOUT_GRACE_SECS
from clona._settings import Settings
from clona._steps.boot_stack import StackBoot
from clona._steps.copy_file import copy_content, copy_file
from clona._steps.list_sandboxes import list_sandboxes
from clona._steps.read_file import download_file, read_file
from clona._steps.run_command import run_command
from clona._steps.step import Call, Finish, Pause, Step, Steps, Together
from clona._transport import UrllibTransport
from clona._wire import AnswerForm, Request, answers_until
from clona.handles import ManagedStackHandle, SandboxHandle, StackHandle
from clona.models import (
    AutoResizePolicy,
    CpuArch,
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
    SecretBindingRule,
    Snapshot,
    StackDestroyResult,
    StackForkResult,
    StackSnapshot,
    StackSummary,
    StopResult,
)
from clona.stack_config import StackConfig, StackUpResult

# isort: split
# Names that programs import from this module, which does not use them.
from clona._operations.lifetime import (  # noqa: F401
    MAX_AUTO_STOP_TTL_SECS,
    MAX_EXTEND_HOURS,
    MIN_AUTO_STOP_TTL_SECS,
)
from clona._operations.sandboxes import (  # noqa: F401
    DEFAULT_EXEC_TIMEOUT_SECS,
    ENV_CLONA_SERVICE,
    ENV_CLONA_STACK,
    MAX_EXEC_LOG_PATH_BYTES,
    MAX_EXEC_TIMEOUT_SECS,
    MAX_PROCESS_LIST_LIMIT,
    MIN_EXEC_TIMEOUT_SECS,
    PNG_MAGIC,
    VALID_PS_SORT_KEYS,
    sandbox_ref,
)
from clona._settings import (  # noqa: F401
    DEFAULT_ENDPOINT,
    ENV_CLONA_API_KEY,
    ENV_CLONA_ENDPOINT,
)
from clona._wire import (  # noqa: F401
    TRACEPARENT_HEADER,
    generate_traceparent,
)
from clona.errors import (  # noqa: F401
    ClonaError,
    ConflictError,
    InternalError,
    InvalidArgumentError,
    NotFoundError,
    TransportError,
    UnavailableError,
    error_from_wire,
)
from clona.errors import TimeoutError as ClonaTimeoutError  # noqa: F401
from clona.models import (  # noqa: F401
    Envelope,
    SandboxProcess,
    WireError,
    check_cpu_features,
    normalize_cpu_arch,
    normalize_vm_size,
    parse_bool_field,
)
from clona.stack_config import (  # noqa: F401
    ResolvedServiceSpec,
    StackServiceInstance,
    load_stack_config,
)

T = TypeVar("T")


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
        self._apply_settings(Settings.from_arguments(api_key, endpoint, timeout_secs, traceparent))

    def _apply_settings(self, settings: Settings) -> None:
        self._settings = settings
        self._transport = UrllibTransport(self._settings)
        self._timeout_secs = self._settings.timeout_secs
        # The opener whose ``open`` a test replaces.
        self._opener = self._transport.opener

    @property
    def endpoint(self) -> str:
        return self._settings.endpoint

    @property
    def api_key(self) -> str | None:
        return self._settings.api_key

    @property
    def key_source(self) -> str | None:
        """Where the API key was found: ``api_key`` for the argument, else the name of the variable. None without a key."""
        return self._settings.key_source

    @property
    def timeout_secs(self) -> float:
        return self._timeout_secs

    @property
    def traceparent(self) -> str | None:
        return self._settings.traceparent

    def with_api_key(self, api_key: str | None) -> ClonaClient:
        """Returns a new client instance authenticating with ``api_key`` (none when ``None``)."""
        return ClonaClient(
            api_key if api_key is not None else "",
            endpoint=self.endpoint,
            timeout_secs=self.timeout_secs,
            traceparent=self.traceparent,
        )

    def with_traceparent(self, traceparent: str | None) -> ClonaClient:
        """Returns a new client instance propagating an explicit W3C ``traceparent``."""
        # Not through the constructor, which would read the environment again and forget where the key was found.
        client = ClonaClient.__new__(ClonaClient)
        client._apply_settings(dataclasses.replace(self._settings, traceparent=traceparent))
        return client

    # ------------------------------------------------------------------
    # Health
    # ------------------------------------------------------------------

    def healthz(self) -> dict[str, Any]:
        """Probes ``GET /healthz`` on the Clona API."""
        return self._call(health.healthz())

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
        max_lifetime_secs: int | None = None,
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

        The sandbox is destroyed ``max_lifetime_secs`` (``60``..``2_592_000``) after its creation, whatever it runs.
        Without it, the default of the account applies, if it has one.
        """
        return self._call(
            sandboxes.create_sandbox(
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
                max_lifetime_secs=max_lifetime_secs,
                auto_stop_ttl_secs=auto_stop_ttl_secs,
                no_auto_stop=no_auto_stop,
            )
        )

    def get_sandbox(self, sandbox_id: str, *, include_placement: bool = False) -> Sandbox:
        """Fetches status and optional host placement for one sandbox."""
        return self._call(sandboxes.get_sandbox(sandbox_id, include_placement=include_placement))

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
        return self._play(list_sandboxes(limit=limit, labels=labels, arch=arch, live=live))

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
        return self._call(sandboxes.resize_sandbox(sandbox_id, target_size, reason=reason))

    def exec_sandbox(
        self,
        sandbox_id: str,
        command: str,
        *,
        timeout_secs: int | None = None,
        detach: bool = False,
        log_file: str | None = None,
        check: bool = False,
    ) -> ExecResult:
        """Executes ``command`` inside a running sandbox.

        Foreground runs accept ``timeout_secs`` from ``1`` to ``1800`` (default ``60``).
        Pass ``detach=True`` to start the command in its own session and return immediately
        with ``detached=True`` and ``pid``; ``log_file`` redirects detached stdout/stderr to a
        normalized absolute path inside the sandbox and cannot be set without ``detach=True``.

        ``check=True`` raises ``CommandFailedError`` when the command ends with another exit code than ``0`` or at its
        time limit. It cannot be combined with ``detach=True``, which does not wait for the end.

        When the sandbox was destroyed at the end of its maximum lifetime, the ``ConflictError`` has the code
        ``max_lifetime_exceeded``. This code is the SDK's own, which the API does not send.
        """
        if check and detach:
            raise InvalidArgumentError("check cannot be combined with detach=True", code="invalid_argument")

        operation = sandboxes.exec_sandbox(
            sandbox_id,
            command,
            timeout_secs=timeout_secs,
            detach=detach,
            log_file=log_file,
            http_timeout_grace_secs=EXEC_HTTP_TIMEOUT_GRACE_SECS,
        )
        return self._play(run_command(self, sandbox_id, operation, check=check))

    def upload_file(
        self, sandbox_id: str, local_path: str | Path, remote_path: str, *, timeout_secs: float | None = None
    ) -> None:
        """Copies the file ``local_path`` into a running sandbox as ``remote_path``, with its permission bits.

        ``remote_path`` is the absolute path of the file itself. Its missing folders are made, and a file that is there is
        replaced once the whole copy has arrived. A file over 64 MiB raises ``InvalidArgumentError``: send it in parts.

        The copy goes through commands, so the image needs ``base64`` and ``sha256sum``. A command that fails for a reason
        that can pass is sent again, twice at most. ``ClonaError`` with the code ``upload_failed`` is raised when the
        sandbox could not write the file. After any error, ``remote_path`` holds what was there or the whole new file,
        never a part of it, and the file can be sent again.

        ``timeout_secs`` is how long the whole copy may take: ``None`` sets no limit for it. When the time is over,
        ``clona.errors.TimeoutError`` is raised, with the code ``timeout``, after 10 seconds at most for the removal of
        the temporary files. A note on the error names those that may be left.
        """
        self._play(copy_file(self, sandbox_id, local_path, remote_path, timeout_secs=timeout_secs))

    def write_file(
        self, sandbox_id: str, path: str, content: str | bytes, *, mode: int = 0o644, timeout_secs: float | None = None
    ) -> None:
        """Writes ``content`` to the file ``path`` of a running sandbox, with the permission bits ``mode``.

        A text is written as UTF-8. The rest is as :meth:`upload_file` does: the missing folders, the file that is
        replaced, the 64 MiB, what the image needs, ``timeout_secs`` and the errors.
        """
        self._play(copy_content(self, sandbox_id, path, content, mode, timeout_secs=timeout_secs))

    def read_file(self, sandbox_id: str, path: str, *, timeout_secs: float | None = None) -> bytes:
        """The content of the file ``path`` of a running sandbox, of at most 8 MiB.

        A larger file raises ``InvalidArgumentError``: read it in parts. The API answers a command with about 4 KB, so
        that 1 MiB takes about 470 of them.

        The image needs ``base64``, ``sha256sum`` and ``stat``, and ``/tmp`` a little over twice the size of the file.
        ``ClonaError`` with the code ``download_failed`` is raised when the sandbox could not read the file.
        ``timeout_secs`` is how long the whole read may take, as for :meth:`upload_file`.
        """
        return self._play(read_file(self, sandbox_id, path, timeout_secs=timeout_secs)).content

    def download_file(
        self, sandbox_id: str, remote_path: str, local_path: str | Path, *, timeout_secs: float | None = None
    ) -> None:
        """Copies the file ``remote_path`` of a running sandbox to ``local_path``, with its permission bits.

        ``local_path`` is the path of the file itself. Its missing folders are made, and a file that is there is replaced
        once the whole copy has arrived. The limits, ``timeout_secs`` and the errors are those of :meth:`read_file`.
        """
        self._play(download_file(self, sandbox_id, remote_path, local_path, timeout_secs=timeout_secs))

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
        return self._call(sandboxes.ps(sandbox_id, sort=sort, limit=limit))

    def screenshot(
        self,
        sandbox_id: str,
        *,
        display: str | None = None,
        save_to: str | Path | None = None,
    ) -> bytes:
        """Captures a PNG screenshot from ``sandbox_id`` via ``GET /v1/sandboxes/{id}/screenshot``."""
        content = self._call(sandboxes.screenshot(sandbox_id, display=display))
        if save_to is not None:
            write_owner_only_file(Path(save_to), content)
        return content

    def snapshot_sandbox(self, sandbox_id: str, *, label: str | None = None) -> Snapshot:
        """Captures an immutable snapshot of ``sandbox_id``.

        When it takes longer than the request, this raises ``TimeoutError``. With a ``snapshot_id`` in ``details``
        the snapshot is still being made, and :meth:`get_snapshot` tells when it is complete. Without one it had not
        begun: send the request again.
        """
        return self._call(sandboxes.snapshot_sandbox(sandbox_id, label=label))

    def restore_sandbox(
        self,
        snapshot_id: str,
        *,
        name: str | None = None,
        size: str | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        labels: Mapping[str, str] | None = None,
        allow_cold_start: bool = False,
        max_lifetime_secs: int | None = None,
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
        time may apply), never the TTL of the sandbox the snapshot came from. ``max_lifetime_secs`` is that of
        :meth:`create_sandbox`, and is not taken from that sandbox either.
        ``labels`` are the restored sandbox's only labels: it takes none from the snapshot.
        It keeps the network policies, VPC, DNS filter, Security Box settings and disabled output
        history of the source sandbox, and raises ``ConflictError`` when it cannot.
        """
        return self._call(
            sandboxes.restore_sandbox(
                snapshot_id,
                name=name,
                size=size,
                extra_hosts=extra_hosts,
                labels=labels,
                allow_cold_start=allow_cold_start,
                max_lifetime_secs=max_lifetime_secs,
                auto_stop_ttl_secs=auto_stop_ttl_secs,
                no_auto_stop=no_auto_stop,
            )
        )

    def fork_sandbox(
        self,
        sandbox_id: str,
        *,
        snapshot_id: str | None = None,
        count: int | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        labels: Mapping[str, str] | None = None,
        max_lifetime_secs: int | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ForkResult:
        """Forks one or more independent sandboxes from ``sandbox_id``.

        A fork first makes a snapshot of the sandbox. When that takes longer than the request, this raises
        ``TimeoutError`` as :meth:`snapshot_sandbox` does: pass the ``snapshot_id`` of ``details`` to go on from it.
        A fork of a stack service gets a service name of its own, the ``service`` of its sandbox in the result.
        Each fork takes ``auto_stop_ttl_secs`` or ``no_auto_stop`` (else a default time may apply), never
        the parent's TTL. Each is destroyed ``max_lifetime_secs`` (``60``..``2_592_000``) after its creation, whatever
        it runs; without it, the default of the account applies, if it has one.
        ``labels`` are set on every fork, over those of its source.
        A fork keeps the network rules of its source. The policies that its labels select are added to them
        and never open a destination that the source could not reach.
        """
        return self._call(
            sandboxes.fork_sandbox(
                sandbox_id,
                snapshot_id=snapshot_id,
                count=count,
                extra_hosts=extra_hosts,
                labels=labels,
                max_lifetime_secs=max_lifetime_secs,
                auto_stop_ttl_secs=auto_stop_ttl_secs,
                no_auto_stop=no_auto_stop,
            )
        )

    def destroy_sandbox(self, sandbox_id: str) -> bool:
        """Destroys ``sandbox_id`` and releases its compute resources."""
        return self._call(sandboxes.destroy_sandbox(sandbox_id))

    def stop_sandbox(self, sandbox_id: str) -> StopResult:
        """Stops ``sandbox_id`` to a snapshot; :meth:`resume_sandbox` restarts it under the same id."""
        return self._call(sandboxes.stop_sandbox(sandbox_id))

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
        return self._call(
            sandboxes.resume_sandbox(sandbox_id, auto_stop_ttl_secs=auto_stop_ttl_secs, no_auto_stop=no_auto_stop)
        )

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
        return self._call(
            sandboxes.extend_sandbox(
                sandbox_id,
                hours=hours,
                auto_stop_ttl_secs=auto_stop_ttl_secs,
                no_auto_stop=no_auto_stop,
            )
        )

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
        max_lifetime_secs: int | None = None,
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
            max_lifetime_secs=max_lifetime_secs,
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
        return self._call(sandboxes.list_events(sandbox_id=sandbox_id, kind=kind, limit=limit))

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
        return self._call(
            policies.create_network_policy(
                name,
                selector=selector,
                all_sandboxes=all_sandboxes,
                egress_allow=egress_allow,
                egress_deny=egress_deny,
                allow_default_egress=allow_default_egress,
            )
        )

    def list_network_policies(self) -> list[NetworkPolicyRule]:
        """Lists all your egress network policy rules."""
        return self._call(policies.list_network_policies())

    def delete_network_policy(self, policy_id: str) -> bool:
        """Deletes an egress network policy rule by ID."""
        return self._call(policies.delete_network_policy(policy_id))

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
        return self._call(
            policies.create_secret_binding(name, env_key, secret_value, selector=selector, all_sandboxes=all_sandboxes)
        )

    def list_secret_bindings(self) -> list[SecretBindingRule]:
        """Lists your secret binding metadata (never returns secret values)."""
        return self._call(policies.list_secret_bindings())

    def delete_secret_binding(self, binding_id: str) -> bool:
        """Deletes an encrypted secret binding by ID."""
        return self._call(policies.delete_secret_binding(binding_id))

    # ------------------------------------------------------------------
    # Named Stacks
    # ------------------------------------------------------------------

    def list_stacks(self) -> list[StackSummary]:
        """Lists your active named stacks."""
        return self._call(stacks.list_stacks())

    def snapshot_stack(
        self, stack: str, *, label: str | None = None, timeout_secs: float | None = None
    ) -> StackSnapshot:
        """Snapshots every active service in ``stack``: all of them, or none is kept.

        The services are saved one after the other. ``timeout_secs`` is how long to wait for all of them, the
        client's own ``timeout_secs`` without it. A request that it cuts raises ``TransportError`` and keeps no
        snapshot, unless the last one was already made: :meth:`list_snapshots` tells.
        """
        return self._call(stacks.snapshot_stack(stack, label=label, timeout_secs=timeout_secs))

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
        return self._call(
            stacks.fork_stack(
                source_stack,
                target_stack,
                snapshot=snapshot,
                max_lifetime_secs=max_lifetime_secs,
                auto_stop_ttl_secs=auto_stop_ttl_secs,
                no_auto_stop=no_auto_stop,
                labels=labels,
                timeout_secs=timeout_secs,
            )
        )

    def destroy_stack(self, stack: str) -> StackDestroyResult:
        """Destroys every active sandbox belonging to ``stack``."""
        return self._call(stacks.destroy_stack(stack))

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
        boot = StackBoot.from_config(
            self,
            config_path,
            threading.Event(),
            name=name,
            timeout_secs=timeout_secs,
            poll_interval_secs=poll_interval_secs,
            rollback_on_error=rollback_on_error,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )
        return self._play(boot.steps())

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
        return self._call(snapshots.list_snapshots(limit=limit, arch=arch))

    def get_snapshot(self, snapshot_id: str) -> Snapshot:
        """Fetches metadata for one snapshot.

        Raises ``ConflictError`` while the snapshot is still being made, and ``InternalError`` once it failed:
        ``details`` hold its ``save``, and the ``error_code`` and ``snapshot_id`` a refused snapshot has.
        """
        return self._call(snapshots.get_snapshot(snapshot_id))

    def delete_snapshot(self, snapshot_id: str) -> bool:
        """Deletes one snapshot."""
        return self._call(snapshots.delete_snapshot(snapshot_id))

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
        return self._call(images.list_images(limit=limit, arch=arch))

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
        return self._call(images.register_image(name, kernel_path, rootfs_path, arch=arch, digest=digest))

    # ------------------------------------------------------------------
    # GitHub Actions Runner Pools
    # ------------------------------------------------------------------

    def list_runner_pools(self, *, repo: str | None = None) -> list[RunnerPool]:
        """Lists your GitHub Actions JIT runner pools, with the jobs that wait for a runner of each."""
        return self._call(runner_pools.list_runner_pools(repo=repo))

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
        return self._call(
            runner_pools.create_runner_pool(
                pool_name,
                repo,
                labels,
                image,
                snapshot_id=snapshot_id,
                max_concurrency=max_concurrency,
                size=size,
                extra_hosts=extra_hosts,
            )
        )

    def set_runner_pool_warm_snapshot(self, pool_name: str, snapshot_id: str) -> RunnerPool:
        """Pins a warm runner snapshot on an existing runner pool."""
        return self._call(runner_pools.set_runner_pool_warm_snapshot(pool_name, snapshot_id))

    def clear_runner_pool_warm_snapshot(self, pool_name: str) -> RunnerPool:
        """Takes the warm runner snapshot off a runner pool: its next runners start cold."""
        return self._call(runner_pools.clear_runner_pool_warm_snapshot(pool_name))

    def delete_runner_pool(self, pool_name: str) -> bool:
        """Deletes a GitHub Actions runner pool."""
        return self._call(runner_pools.delete_runner_pool(pool_name))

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
        return self._call(mcp.mcp_request(method, params, request_id=request_id))

    def mcp_list_tools(self) -> list[McpTool]:
        """Lists MCP tools advertised by ``/v1/mcp``."""
        return mcp.read_tools(self.mcp_request("tools/list", {}))

    def mcp_call_tool(
        self,
        name: str,
        arguments: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Invokes one MCP tool on ``/v1/mcp`` and returns its structured result payload."""
        params = {"name": name, "arguments": dict(arguments) if arguments is not None else {}}
        return mcp.read_tool_result(name, self.mcp_request("tools/call", params))

    # ------------------------------------------------------------------
    # Sending and waiting
    # ------------------------------------------------------------------

    def _check_api_key(self) -> None:
        self._settings.check_api_key()

    def _call(self, operation: Operation[T]) -> T:
        """Sends one request and reads its answer."""
        request = operation.request
        if operation.form is AnswerForm.DATA:
            timeout_secs = request.effective_timeout_secs(self._timeout_secs)
            data = self._envelope_request(request.method, request.path, request.body, timeout_secs=timeout_secs)
            return operation.read(data)
        return operation.read(self._transport.send(request).read(operation.form))

    def _envelope_request(
        self,
        method: str,
        path: str,
        body: Mapping[str, Any] | None,
        *,
        timeout_secs: float | None = None,
    ) -> Mapping[str, Any]:
        """The ``data`` that a request is answered with. Tests replace this method, so its arguments are no ``Request``."""
        request = Request(method, path, body, timeout_secs=timeout_secs)
        data: Mapping[str, Any] = self._transport.send(request).read(AnswerForm.DATA)
        return data

    def _play(self, steps: Steps[T]) -> T:
        """Plays ``steps`` in this thread and returns their result."""
        advance: Callable[[], Step] = partial(next, steps)
        while True:
            try:
                # An answer is sent back from inside this block, so that an interrupt between two steps is thrown into them.
                while True:
                    advance = partial(steps.send, self._run_step(advance()))
            except BaseException as error:
                if inspect.getgeneratorstate(steps) != inspect.GEN_CLOSED:
                    advance = partial(steps.throw, error)
                    continue
                # It may hold an error, whose traceback holds this frame.
                del advance
                if isinstance(error, StopIteration):
                    return error.value
                raise

    def _run_step(self, step: Step) -> Any:
        match step:
            case Operation():
                return self._call(step)
            case Call():
                with answers_until(step.deadline):
                    return step.run()
            case Pause():
                if step.until is None:
                    time.sleep(step.secs)
                else:
                    step.until.wait(step.secs)
                return None
            case Together():
                return self._play_together(step)
            case Finish():
                return self._play(step.steps)

    def _play_together(self, step: Together) -> list[Any]:
        """Plays each branch in a thread: an interrupt is raised in this one, where it would drop an answer."""
        # An interrupt inside submit can hide its thread from the pool, which then does not wait for it: no branch begins
        # before all are submitted.
        admitted = threading.Event()
        dropped = threading.Event()

        def play_branch(branch: Steps[Any]) -> Any:
            while not admitted.wait(0.05):
                if dropped.is_set():
                    return None
            if dropped.is_set():
                return None
            return self._play(branch)

        with ThreadPoolExecutor(step.limit) as pool:
            try:
                answers = [pool.submit(play_branch, branch) for branch in step.branches]
                admitted.set()
                results = []
                while answers:
                    # Taken out first: a future holds its error, whose traceback holds this frame.
                    results.append(answers.pop(0).result())
                return results
            except BaseException:
                dropped.set()
                if step.on_error is not None:
                    self._play(step.on_error())
                raise
