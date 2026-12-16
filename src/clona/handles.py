"""Leak-free RAII context-manager handles for ephemeral sandboxes and forked stacks."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING

from clona.errors import NotFoundError
from clona.models import (
    ExecResult,
    ForkResult,
    ResizeResult,
    Sandbox,
    Snapshot,
    StackDestroyResult,
    StackForkResult,
    StackForkService,
    StackSnapshot,
)

if TYPE_CHECKING:
    from clona.client import ClonaClient
    from clona.stack_config import StackServiceInstance, StackUpResult


class SandboxHandle:
    """Context manager that owns one sandbox and destroys it unconditionally on exit."""

    def __init__(self, client: ClonaClient, sandbox: Sandbox) -> None:
        self._client = client
        self._sandbox = sandbox
        self._destroyed = False

    @property
    def sandbox(self) -> Sandbox:
        return self._sandbox

    @property
    def sandbox_id(self) -> str:
        return self._sandbox.sandbox_id

    @property
    def status(self) -> str:
        return self._sandbox.status

    def refresh(self, *, include_placement: bool = False) -> Sandbox:
        """Reloads sandbox status from the control plane."""
        self._sandbox = self._client.get_sandbox(
            self._sandbox.sandbox_id,
            include_placement=include_placement,
        )
        return self._sandbox

    def exec(self, command: str, *, timeout_secs: int | None = None) -> ExecResult:
        """Executes ``command`` inside this sandbox."""
        return self._client.exec_sandbox(
            self._sandbox.sandbox_id,
            command,
            timeout_secs=timeout_secs,
        )

    def screenshot(
        self,
        *,
        display: str | None = None,
        save_to: str | Path | None = None,
    ) -> bytes:
        """Captures a PNG screenshot of this sandbox."""
        return self._client.screenshot(
            self._sandbox.sandbox_id,
            display=display,
            save_to=save_to,
        )

    def resize(
        self,
        target_size: str,
        *,
        reason: str | None = None,
    ) -> ResizeResult:
        """Requests a live vertical resize of this sandbox to ``target_size``."""
        return self._client.resize_sandbox(
            self._sandbox.sandbox_id,
            target_size,
            reason=reason,
        )

    def snapshot(self, *, label: str | None = None) -> Snapshot:
        """Captures a durable snapshot of this sandbox."""
        return self._client.snapshot_sandbox(self._sandbox.sandbox_id, label=label)

    def fork(
        self,
        *,
        count: int | None = None,
        extra_hosts: Mapping[str, str] | None = None,
    ) -> ForkResult:
        """Forks one or more independent sandboxes from this sandbox."""
        return self._client.fork_sandbox(
            self._sandbox.sandbox_id,
            count=count,
            extra_hosts=extra_hosts,
        )

    def destroy(self) -> bool:
        """Destroys this sandbox idempotently."""
        if self._destroyed:
            return True
        self._destroyed = True
        try:
            return self._client.destroy_sandbox(self._sandbox.sandbox_id)
        except NotFoundError:
            return True

    def __enter__(self) -> SandboxHandle:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        try:
            self.destroy()
        except Exception:
            if exc_type is None:
                raise


class ManagedStackHandle:
    """Context manager that owns a declarative stack booted from ``clona.toml``."""

    def __init__(self, client: ClonaClient, result: StackUpResult) -> None:
        self._client = client
        self._result = result
        self._destroyed = False

    @property
    def stack(self) -> str:
        return self._result.stack

    @property
    def result(self) -> StackUpResult:
        return self._result

    @property
    def services(self) -> tuple[StackServiceInstance, ...]:
        return self._result.services

    def service_host(self, service: str) -> str:
        """Returns the private internal DNS hostname ``<service>.<stack>.internal``."""
        return self._result.service_host(service)

    def sandbox(self, service: str) -> Sandbox:
        """Returns the booted :class:`Sandbox` for ``service``."""
        return self._result.get_service(service).sandbox

    def exec(
        self,
        service: str,
        command: str,
        *,
        timeout_secs: int | None = None,
    ) -> ExecResult:
        """Executes ``command`` inside ``service``."""
        sbx = self.sandbox(service)
        return self._client.exec_sandbox(sbx.sandbox_id, command, timeout_secs=timeout_secs)

    def screenshot(
        self,
        service: str,
        *,
        display: str | None = None,
        save_to: str | Path | None = None,
    ) -> bytes:
        """Captures a PNG screenshot from ``service`` in this stack."""
        sbx = self.sandbox(service)
        return self._client.screenshot(sbx.sandbox_id, display=display, save_to=save_to)

    def snapshot(self, *, label: str | None = None) -> StackSnapshot:
        """Snapshots every active service in this stack."""
        return self._client.snapshot_stack(self.stack, label=label)

    def fork(self, target_stack: str) -> StackForkResult:
        """Forks this stack into another isolated stack."""
        return self._client.fork_stack(self.stack, target_stack)

    def destroy(self) -> StackDestroyResult | None:
        """Destroys this stack idempotently."""
        if self._destroyed:
            return None
        self._destroyed = True
        try:
            return self._client.destroy_stack(self.stack)
        except NotFoundError:
            return None

    def __enter__(self) -> ManagedStackHandle:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        try:
            self.destroy()
        except Exception:
            if exc_type is None:
                raise


class StackHandle:
    """Context manager that owns a forked stack and destroys it unconditionally on exit."""

    def __init__(self, client: ClonaClient, fork_result: StackForkResult) -> None:
        self._client = client
        self._fork_result = fork_result
        self._destroyed = False

    @property
    def stack(self) -> str:
        return self._fork_result.target_stack

    @property
    def source_stack(self) -> str:
        return self._fork_result.source_stack

    @property
    def fork_result(self) -> StackForkResult:
        return self._fork_result

    @property
    def services(self) -> tuple[StackForkService, ...]:
        return self._fork_result.services

    def service_host(self, service: str) -> str:
        """Returns the private internal DNS hostname ``<service>.<stack>.internal``."""
        return f"{service}.{self.stack}.internal"

    def snapshot(self, *, label: str | None = None) -> StackSnapshot:
        """Snapshots every active service in this stack."""
        return self._client.snapshot_stack(self.stack, label=label)

    def fork(self, target_stack: str) -> StackForkResult:
        """Forks this stack into another isolated stack."""
        return self._client.fork_stack(self.stack, target_stack)

    def destroy(self) -> StackDestroyResult | None:
        """Destroys this stack idempotently."""
        if self._destroyed:
            return None
        self._destroyed = True
        try:
            return self._client.destroy_stack(self.stack)
        except NotFoundError:
            return None

    def __enter__(self) -> StackHandle:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        try:
            self.destroy()
        except Exception:
            if exc_type is None:
                raise
