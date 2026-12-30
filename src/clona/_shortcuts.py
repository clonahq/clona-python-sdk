"""The calls that need nothing but an API key: one command, and a sandbox for a block, each for threads and for asyncio."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from clona._steps.start_sandbox import DEFAULT_IMAGE, run_in_new_sandbox, start_sandbox
from clona._steps.step import Steps
from clona._tasks import finish
from clona.async_client import AsyncClonaClient
from clona.async_handles import AsyncHandleContext, AsyncSandboxHandle
from clona.client import ClonaClient
from clona.handles import SandboxHandle
from clona.models import CpuArch, ExecResult, Sandbox


def run(
    command: str,
    *,
    image: str = DEFAULT_IMAGE,
    size: str | None = None,
    env: Mapping[str, str] | None = None,
    timeout_secs: int | None = None,
    check: bool = False,
    api_key: str | None = None,
    endpoint: str | None = None,
) -> ExecResult:
    """Runs ``command`` in a new sandbox, which is destroyed after it, and returns what it answered.

    ``timeout_secs`` is the time limit of the command, from ``1`` to ``1800`` (default ``60``). ``check=True`` raises
    ``CommandFailedError`` unless the command succeeds. The key is ``api_key``, else ``CLONA_API_KEY``.

    If this program is killed, the sandbox is destroyed five minutes after the time limit of the command at most.
    """
    client = _client(api_key, endpoint)
    return client._play(
        run_in_new_sandbox(client, command, image, timeout_secs=timeout_secs, check=check, size=size, env=env)
    )


def sandbox(
    image: str = DEFAULT_IMAGE,
    *,
    size: str | None = None,
    env: Mapping[str, str] | None = None,
    name: str | None = None,
    labels: Mapping[str, str] | None = None,
    arch: CpuArch | None = None,
    cpu_features: Sequence[str] | None = None,
    extra_hosts: Mapping[str, str] | None = None,
    max_lifetime_secs: int | None = None,
    auto_stop_ttl_secs: int | None = None,
    no_auto_stop: bool = False,
    api_key: str | None = None,
    endpoint: str | None = None,
) -> SandboxHandle:
    """A new sandbox that runs, for a ``with`` block: it is destroyed when the block ends, even on an exception.

    The key is ``api_key``, else ``CLONA_API_KEY``. Without a ``size``, the API chooses. ``sbx.sandbox`` holds what was
    chosen, and ``sbx.client`` the client with every other call.

    A sandbox whose program was killed, or that is kept for more than a day, is destroyed and not saved: give
    ``max_lifetime_secs`` for another limit, up to ``2_592_000``. With ``auto_stop_ttl_secs`` or ``no_auto_stop=True``
    alone it has no such limit, unless the account has a default one.

    When this raises, the sandbox that it created is destroyed, also when the API did not answer the create.
    """
    client = _client(api_key, endpoint)
    started = client._play(
        start_sandbox(
            client,
            image,
            size=size,
            env=env,
            name=name,
            labels=labels,
            arch=arch,
            cpu_features=cpu_features,
            extra_hosts=extra_hosts,
            max_lifetime_secs=max_lifetime_secs,
            auto_stop_ttl_secs=auto_stop_ttl_secs,
            no_auto_stop=no_auto_stop,
        )
    )
    return SandboxHandle(client, started)


def _client(api_key: str | None, endpoint: str | None) -> ClonaClient:
    client = ClonaClient(api_key, endpoint=endpoint)
    client._check_api_key()
    return client


async def async_run(
    command: str,
    *,
    image: str = DEFAULT_IMAGE,
    size: str | None = None,
    env: Mapping[str, str] | None = None,
    timeout_secs: int | None = None,
    check: bool = False,
    api_key: str | None = None,
    endpoint: str | None = None,
) -> ExecResult:
    """:func:`run` for asyncio, on ``httpx``: ``pip install 'clona[async]'``.

    Cancelled, it destroys its sandbox first. Each call has a client of its own: for many commands, share one
    ``AsyncClonaClient``.
    """
    async with _async_client(api_key, endpoint) as client:
        return await client._play(
            run_in_new_sandbox(client, command, image, timeout_secs=timeout_secs, check=check, size=size, env=env)
        )


def async_sandbox(
    image: str = DEFAULT_IMAGE,
    *,
    size: str | None = None,
    env: Mapping[str, str] | None = None,
    name: str | None = None,
    labels: Mapping[str, str] | None = None,
    arch: CpuArch | None = None,
    cpu_features: Sequence[str] | None = None,
    extra_hosts: Mapping[str, str] | None = None,
    max_lifetime_secs: int | None = None,
    auto_stop_ttl_secs: int | None = None,
    no_auto_stop: bool = False,
    api_key: str | None = None,
    endpoint: str | None = None,
) -> AsyncHandleContext[AsyncSandboxHandle]:
    """:func:`sandbox` for asyncio, for an ``async with`` block, on ``httpx``: ``pip install 'clona[async]'``.

    The sandbox is made when the block begins. Its client is closed when the block ends.

    Cancelled while its sandbox is created, the block looks for the sandbox to destroy it, for up to 20 seconds.
    """
    client = _async_client(api_key, endpoint)
    steps = start_sandbox(
        client,
        image,
        size=size,
        env=env,
        name=name,
        labels=labels,
        arch=arch,
        cpu_features=cpu_features,
        extra_hosts=extra_hosts,
        max_lifetime_secs=max_lifetime_secs,
        auto_stop_ttl_secs=auto_stop_ttl_secs,
        no_auto_stop=no_auto_stop,
    )
    return AsyncHandleContext(_open_sandbox(client, steps))


async def _open_sandbox(client: AsyncClonaClient, steps: Steps[Sandbox]) -> AsyncSandboxHandle:
    """The handle of the sandbox that ``steps`` start. It closes ``client``, which is closed here when none starts."""
    try:
        return AsyncSandboxHandle(client, await client._play(steps), owns_client=True)
    except BaseException as error:
        await finish(client.aclose(), error)
        raise


def _async_client(api_key: str | None, endpoint: str | None) -> AsyncClonaClient:
    client = AsyncClonaClient(api_key, endpoint=endpoint)
    client._check_api_key()
    return client
