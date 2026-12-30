"""Context managers that destroy a sandbox or a stack when their block ends."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING

from clona.errors import NotFoundError
from clona.models import (
    ExecResult,
    ExtendResult,
    ForkResult,
    ProcessListResult,
    ResizeResult,
    ResumeResult,
    Sandbox,
    Snapshot,
    StackDestroyResult,
    StackForkResult,
    StackForkService,
    StackSnapshot,
    StopResult,
)

if TYPE_CHECKING:
    from clona.client import ClonaClient
    from clona.stack_config import StackServiceInstance, StackUpResult


class SandboxHandle:
    """Context manager that destroys its sandbox when the block ends, even on an exception.

    A destroy that fails raises its error, unless the block already raised one.
    """

    def __init__(self, client: ClonaClient, sandbox: Sandbox) -> None:
        self._client = client
        self._sandbox = sandbox
        self._destroyed = False

    @property
    def client(self) -> ClonaClient:
        """The client that this sandbox is used with, for the calls that it does not have."""
        return self._client

    @property
    def sandbox(self) -> Sandbox:
        return self._sandbox

    @property
    def sandbox_id(self) -> str:
        return self._sandbox.sandbox_id

    @property
    def status(self) -> str:
        return self._sandbox.status

    @property
    def arch(self) -> str | None:
        return self._sandbox.arch

    @property
    def cpu_features(self) -> tuple[str, ...]:
        return self._sandbox.cpu_features

    def refresh(self, *, include_placement: bool = False) -> Sandbox:
        """Reloads sandbox status from the Clona API."""
        self._sandbox = self._client.get_sandbox(
            self._sandbox.sandbox_id,
            include_placement=include_placement,
        )
        return self._sandbox

    def exec(
        self,
        command: str,
        *,
        timeout_secs: int | None = None,
        detach: bool = False,
        log_file: str | None = None,
        check: bool = False,
    ) -> ExecResult:
        """Executes ``command`` inside this sandbox; see :meth:`ClonaClient.exec_sandbox`.

        ``check=True`` raises ``CommandFailedError`` unless the command succeeds.
        """
        return self._client.exec_sandbox(
            self._sandbox.sandbox_id,
            command,
            timeout_secs=timeout_secs,
            detach=detach,
            log_file=log_file,
            check=check,
        )

    def upload(self, local_path: str | Path, remote_path: str, *, timeout_secs: float | None = None) -> None:
        """Copies the file ``local_path`` into this sandbox as ``remote_path``: see :meth:`ClonaClient.upload_file`."""
        self._client.upload_file(self._sandbox.sandbox_id, local_path, remote_path, timeout_secs=timeout_secs)

    def download(self, remote_path: str, local_path: str | Path, *, timeout_secs: float | None = None) -> None:
        """Copies the file ``remote_path`` of this sandbox to ``local_path``: see :meth:`ClonaClient.download_file`."""
        self._client.download_file(self._sandbox.sandbox_id, remote_path, local_path, timeout_secs=timeout_secs)

    def write_file(
        self, path: str, content: str | bytes, *, mode: int = 0o644, timeout_secs: float | None = None
    ) -> None:
        """Writes ``content`` to the file ``path`` of this sandbox: see :meth:`ClonaClient.write_file`."""
        self._client.write_file(self._sandbox.sandbox_id, path, content, mode=mode, timeout_secs=timeout_secs)

    def read_file(self, path: str, *, timeout_secs: float | None = None) -> bytes:
        """The content of the file ``path`` of this sandbox: see :meth:`ClonaClient.read_file`."""
        return self._client.read_file(self._sandbox.sandbox_id, path, timeout_secs=timeout_secs)

    def ps(
        self,
        *,
        sort: str = "pid",
        limit: int | None = None,
    ) -> ProcessListResult:
        """Lists live processes inside this sandbox."""
        return self._client.ps(
            self._sandbox.sandbox_id,
            sort=sort,
            limit=limit,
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
        """Requests a resize of this sandbox to ``target_size``, as ``ClonaClient.resize_sandbox`` does."""
        return self._client.resize_sandbox(
            self._sandbox.sandbox_id,
            target_size,
            reason=reason,
        )

    def snapshot(self, *, label: str | None = None) -> Snapshot:
        """Captures a snapshot of this sandbox."""
        return self._client.snapshot_sandbox(self._sandbox.sandbox_id, label=label)

    def fork(
        self,
        *,
        snapshot_id: str | None = None,
        count: int | None = None,
        extra_hosts: Mapping[str, str] | None = None,
        labels: Mapping[str, str] | None = None,
        max_lifetime_secs: int | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ForkResult:
        """Forks one or more independent sandboxes from this sandbox; see :meth:`ClonaClient.fork_sandbox`."""
        return self._client.fork_sandbox(
            self._sandbox.sandbox_id,
            snapshot_id=snapshot_id,
            count=count,
            extra_hosts=extra_hosts,
            labels=labels,
            max_lifetime_secs=max_lifetime_secs,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )

    def stop(self) -> StopResult:
        """Stops this sandbox to a snapshot; :meth:`resume` restarts it under the same id."""
        return self._client.stop_sandbox(self._sandbox.sandbox_id)

    def resume(
        self,
        *,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ResumeResult:
        """Resumes this sandbox in place, keeping its auto-stop TTL unless one is given."""
        return self._client.resume_sandbox(
            self._sandbox.sandbox_id,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )

    def extend(
        self,
        *,
        hours: int | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ExtendResult:
        """Sets this sandbox's auto-stop TTL to ``hours`` or ``auto_stop_ttl_secs``, or turns auto-stop off.

        The TTL counts from now on a running sandbox, from the next resume on a stopped one.
        """
        return self._client.extend_sandbox(
            self._sandbox.sandbox_id,
            hours=hours,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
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
        _end_block(self.destroy, f"Sandbox {self.sandbox_id}", "destroy_sandbox", exc_val)


class ManagedStackHandle:
    """Context manager that destroys a stack booted from ``clona.toml`` when the block ends, even on an exception.

    A destroy that fails raises its error, unless the block already raised one.
    """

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
        detach: bool = False,
        log_file: str | None = None,
        check: bool = False,
    ) -> ExecResult:
        """Executes ``command`` inside ``service``; ``check=True`` raises ``CommandFailedError`` unless it succeeds."""
        sbx = self.sandbox(service)
        return self._client.exec_sandbox(
            sbx.sandbox_id,
            command,
            timeout_secs=timeout_secs,
            detach=detach,
            log_file=log_file,
            check=check,
        )

    def ps(
        self,
        service: str,
        *,
        sort: str = "pid",
        limit: int | None = None,
    ) -> ProcessListResult:
        """Lists live processes inside ``service``."""
        sbx = self.sandbox(service)
        return self._client.ps(sbx.sandbox_id, sort=sort, limit=limit)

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
        _end_block(self.destroy, f"Stack {self.stack}", "destroy_stack", exc_val)


class StackHandle:
    """Context manager that destroys a forked stack when the block ends, even on an exception.

    A destroy that fails raises its error, unless the block already raised one.
    """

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
        return self._fork_result.service_host(service)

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
        _end_block(self.destroy, f"Stack {self.stack}", "destroy_stack", exc_val)


def leftover_note(what: str, method: str, error: Exception) -> str:
    """Says that ``error`` left ``what``, which ``method`` of the client destroys."""
    return f"{what} was not destroyed ({error}): destroy it with `{method}()`."


def _end_block(destroy: Callable[[], object], what: str, method: str, block_error: BaseException | None) -> None:
    """Ends a block with ``destroy``. An error that leaves ``what`` says so in a note.

    ``block_error``, which ended the block, is raised in place of that error, and gets its note.
    """
    try:
        destroy()
    except Exception as error:
        note = leftover_note(what, method, error)
        if block_error is None:
            error.add_note(note)
            raise
        block_error.add_note(note)
