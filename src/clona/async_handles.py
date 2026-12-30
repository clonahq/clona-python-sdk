"""Asynchronous context managers that destroy a sandbox or a stack when their block ends."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine, Generator, Mapping
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from clona._tasks import add_notes, finish
from clona.errors import NotFoundError
from clona.handles import leftover_note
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
    from clona.async_client import AsyncClonaClient
    from clona.stack_config import StackServiceInstance, StackUpResult


class AsyncSandboxHandle:
    """Context manager that destroys its sandbox when the block ends, even on an exception.

    A destroy that fails raises its error, unless the block already raised one.
    """

    def __init__(self, client: AsyncClonaClient, sandbox: Sandbox, *, owns_client: bool = False) -> None:
        self._client = client
        self._sandbox = sandbox
        self._owns_client = owns_client
        self._destroyed = False

    @property
    def client(self) -> AsyncClonaClient:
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

    async def refresh(self, *, include_placement: bool = False) -> Sandbox:
        """Reloads sandbox status from the Clona API."""
        self._sandbox = await self._client.get_sandbox(
            self._sandbox.sandbox_id,
            include_placement=include_placement,
        )
        return self._sandbox

    async def exec(
        self,
        command: str,
        *,
        timeout_secs: int | None = None,
        detach: bool = False,
        log_file: str | None = None,
        check: bool = False,
    ) -> ExecResult:
        """Executes ``command`` inside this sandbox; see :meth:`AsyncClonaClient.exec_sandbox`.

        ``check=True`` raises ``CommandFailedError`` unless the command succeeds.
        """
        return await self._client.exec_sandbox(
            self._sandbox.sandbox_id,
            command,
            timeout_secs=timeout_secs,
            detach=detach,
            log_file=log_file,
            check=check,
        )

    async def upload(self, local_path: str | Path, remote_path: str, *, timeout_secs: float | None = None) -> None:
        """Copies the file ``local_path`` into this sandbox as ``remote_path``: see :meth:`AsyncClonaClient.upload_file`."""
        await self._client.upload_file(self._sandbox.sandbox_id, local_path, remote_path, timeout_secs=timeout_secs)

    async def download(self, remote_path: str, local_path: str | Path, *, timeout_secs: float | None = None) -> None:
        """Copies the file ``remote_path`` of this sandbox to ``local_path``: see :meth:`AsyncClonaClient.download_file`."""
        await self._client.download_file(self._sandbox.sandbox_id, remote_path, local_path, timeout_secs=timeout_secs)

    async def write_file(
        self, path: str, content: str | bytes, *, mode: int = 0o644, timeout_secs: float | None = None
    ) -> None:
        """Writes ``content`` to the file ``path`` of this sandbox: see :meth:`AsyncClonaClient.write_file`."""
        await self._client.write_file(self._sandbox.sandbox_id, path, content, mode=mode, timeout_secs=timeout_secs)

    async def read_file(self, path: str, *, timeout_secs: float | None = None) -> bytes:
        """The content of the file ``path`` of this sandbox: see :meth:`AsyncClonaClient.read_file`."""
        return await self._client.read_file(self._sandbox.sandbox_id, path, timeout_secs=timeout_secs)

    async def ps(
        self,
        *,
        sort: str = "pid",
        limit: int | None = None,
    ) -> ProcessListResult:
        """Lists live processes inside this sandbox."""
        return await self._client.ps(
            self._sandbox.sandbox_id,
            sort=sort,
            limit=limit,
        )

    async def screenshot(
        self,
        *,
        display: str | None = None,
        save_to: str | Path | None = None,
    ) -> bytes:
        """Captures a PNG screenshot of this sandbox."""
        return await self._client.screenshot(
            self._sandbox.sandbox_id,
            display=display,
            save_to=save_to,
        )

    async def resize(
        self,
        target_size: str,
        *,
        reason: str | None = None,
    ) -> ResizeResult:
        """Requests a resize of this sandbox to ``target_size``, as ``AsyncClonaClient.resize_sandbox`` does."""
        return await self._client.resize_sandbox(
            self._sandbox.sandbox_id,
            target_size,
            reason=reason,
        )

    async def snapshot(self, *, label: str | None = None) -> Snapshot:
        """Captures a snapshot of this sandbox."""
        return await self._client.snapshot_sandbox(self._sandbox.sandbox_id, label=label)

    async def fork(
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
        """Forks one or more independent sandboxes from this sandbox; see :meth:`AsyncClonaClient.fork_sandbox`."""
        return await self._client.fork_sandbox(
            self._sandbox.sandbox_id,
            snapshot_id=snapshot_id,
            count=count,
            extra_hosts=extra_hosts,
            labels=labels,
            max_lifetime_secs=max_lifetime_secs,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )

    async def stop(self) -> StopResult:
        """Stops this sandbox to a snapshot; :meth:`resume` restarts it under the same id."""
        return await self._client.stop_sandbox(self._sandbox.sandbox_id)

    async def resume(
        self,
        *,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ResumeResult:
        """Resumes this sandbox in place, keeping its auto-stop TTL unless one is given."""
        return await self._client.resume_sandbox(
            self._sandbox.sandbox_id,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )

    async def extend(
        self,
        *,
        hours: int | None = None,
        auto_stop_ttl_secs: int | None = None,
        no_auto_stop: bool = False,
    ) -> ExtendResult:
        """Sets this sandbox's auto-stop TTL to ``hours`` or ``auto_stop_ttl_secs``, or turns auto-stop off.

        The TTL counts from now on a running sandbox, from the next resume on a stopped one.
        """
        return await self._client.extend_sandbox(
            self._sandbox.sandbox_id,
            hours=hours,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )

    async def destroy(self) -> bool:
        """Destroys this sandbox idempotently."""
        if self._destroyed:
            return True
        self._destroyed = True
        try:
            return await self._client.destroy_sandbox(self._sandbox.sandbox_id)
        except NotFoundError:
            return True
        except asyncio.CancelledError:
            # The request may not have left: the end of the block sends it again.
            self._destroyed = False
            raise

    async def __aenter__(self) -> AsyncSandboxHandle:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        owned_client = self._client if self._owns_client else None
        await _end_block(self.destroy(), f"Sandbox {self.sandbox_id}", "destroy_sandbox", exc_val, owned_client)


class AsyncManagedStackHandle:
    """Context manager that destroys a stack booted from ``clona.toml`` when the block ends, even on an exception.

    A destroy that fails raises its error, unless the block already raised one.
    """

    def __init__(self, client: AsyncClonaClient, result: StackUpResult) -> None:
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

    async def exec(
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
        return await self._client.exec_sandbox(
            sbx.sandbox_id,
            command,
            timeout_secs=timeout_secs,
            detach=detach,
            log_file=log_file,
            check=check,
        )

    async def ps(
        self,
        service: str,
        *,
        sort: str = "pid",
        limit: int | None = None,
    ) -> ProcessListResult:
        """Lists live processes inside ``service``."""
        sbx = self.sandbox(service)
        return await self._client.ps(sbx.sandbox_id, sort=sort, limit=limit)

    async def screenshot(
        self,
        service: str,
        *,
        display: str | None = None,
        save_to: str | Path | None = None,
    ) -> bytes:
        """Captures a PNG screenshot from ``service`` in this stack."""
        sbx = self.sandbox(service)
        return await self._client.screenshot(sbx.sandbox_id, display=display, save_to=save_to)

    async def snapshot(self, *, label: str | None = None) -> StackSnapshot:
        """Snapshots every active service in this stack."""
        return await self._client.snapshot_stack(self.stack, label=label)

    async def fork(self, target_stack: str) -> StackForkResult:
        """Forks this stack into another isolated stack."""
        return await self._client.fork_stack(self.stack, target_stack)

    async def destroy(self) -> StackDestroyResult | None:
        """Destroys this stack idempotently."""
        if self._destroyed:
            return None
        self._destroyed = True
        try:
            return await self._client.destroy_stack(self.stack)
        except NotFoundError:
            return None
        except asyncio.CancelledError:
            # The request may not have left: the end of the block sends it again.
            self._destroyed = False
            raise

    async def __aenter__(self) -> AsyncManagedStackHandle:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await _end_block(self.destroy(), f"Stack {self.stack}", "destroy_stack", exc_val)


class AsyncStackHandle:
    """Context manager that destroys a forked stack when the block ends, even on an exception.

    A destroy that fails raises its error, unless the block already raised one.
    """

    def __init__(self, client: AsyncClonaClient, fork_result: StackForkResult) -> None:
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

    async def snapshot(self, *, label: str | None = None) -> StackSnapshot:
        """Snapshots every active service in this stack."""
        return await self._client.snapshot_stack(self.stack, label=label)

    async def fork(self, target_stack: str) -> StackForkResult:
        """Forks this stack into another isolated stack."""
        return await self._client.fork_stack(self.stack, target_stack)

    async def destroy(self) -> StackDestroyResult | None:
        """Destroys this stack idempotently."""
        if self._destroyed:
            return None
        self._destroyed = True
        try:
            return await self._client.destroy_stack(self.stack)
        except NotFoundError:
            return None
        except asyncio.CancelledError:
            # The request may not have left: the end of the block sends it again.
            self._destroyed = False
            raise

    async def __aenter__(self) -> AsyncStackHandle:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await _end_block(self.destroy(), f"Stack {self.stack}", "destroy_stack", exc_val)


async def _end_block(
    destruction: Coroutine[Any, Any, object],
    what: str,
    method: str,
    block_error: BaseException | None,
    owned_client: AsyncClonaClient | None = None,
) -> None:
    """Ends a block with ``destruction``, whatever is cancelled meanwhile. An error that leaves ``what`` says so in a note.

    ``block_error``, which ended the block, is raised in place of that error, and gets its note. ``owned_client`` is closed
    after the destruction.
    """

    async def destroy_or_note() -> None:
        try:
            await destruction
        except Exception as error:
            error.add_note(leftover_note(what, method, error))
            raise
        finally:
            if owned_client is not None:
                await owned_client.aclose()

    try:
        await finish(destroy_or_note(), block_error)
    except Exception as error:
        if block_error is None:
            raise
        add_notes(block_error, error)


HandleT = TypeVar("HandleT", AsyncSandboxHandle, AsyncManagedStackHandle, AsyncStackHandle)


class AsyncHandleContext(Generic[HandleT]):
    """A sandbox or a stack that starts once it is entered with ``async with``, or awaited, which gives its handle."""

    def __init__(self, opened: Coroutine[Any, Any, HandleT]) -> None:
        self._opened = opened
        self._handle: HandleT | None = None

    def __await__(self) -> Generator[Any, None, HandleT]:
        return self._opened.__await__()

    async def __aenter__(self) -> HandleT:
        self._handle = await self._opened
        return self._handle

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        if self._handle is not None:
            await self._handle.__aexit__(exc_type, exc_val, exc_tb)
