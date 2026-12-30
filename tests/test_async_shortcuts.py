"""Tests of ``clona.async_run`` and ``clona.async_sandbox``: they work as the synchronous ones, and when they are cancelled."""

from __future__ import annotations

import asyncio
import builtins
import contextlib
import os
import sys
import threading
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

try:
    import anyio
    import httpx  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest(f"needs clona[async]: {error}") from error

TESTS = str(Path(__file__).resolve().parent)
if TESTS not in sys.path:
    sys.path.insert(0, TESTS)

from fake_api import FakeApi  # noqa: E402

import clona  # noqa: E402
from clona import (  # noqa: E402
    AsyncClonaClient,
    CommandFailedError,
    PermissionDeniedError,
    UnauthenticatedError,
)


class AsyncShortcutsTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.api = FakeApi()
        self.addCleanup(self.api.close)
        environment = mock.patch.dict(os.environ, {"CLONA_API_KEY": "sk-test", "CLONA_ENDPOINT": self.api.url}, clear=True)
        environment.start()
        self.addCleanup(environment.stop)
        self.clients: list[AsyncClonaClient] = []
        create = AsyncClonaClient.__init__

        def recorded(client: AsyncClonaClient, *arguments: Any, **options: Any) -> None:
            self.clients.append(client)
            create(client, *arguments, **options)

        init = mock.patch.object(AsyncClonaClient, "__init__", recorded)
        init.start()
        self.addCleanup(init.stop)

    def _assert_all_ended(self) -> None:
        """No sandbox is left, and the client that the call made is closed."""
        self.assertEqual(self.api.sandboxes, {})
        self.assertEqual([client._transport._connections._is_closed for client in self.clients], [True])

    async def test_run(self) -> None:
        """One command needs nothing but the key, and leaves neither its sandbox nor its connections."""
        self.api.run_command = lambda command: {"stdout": f"ran {command}"}

        result = await clona.async_run("true", image="ubuntu", size="m", env={"A": "b"}, timeout_secs=600)

        self.assertEqual(result.stdout, "ran true")
        created, command = (body for method, _, body in self.api.requests if method == "POST")
        self.assertEqual((created["image"], created["size"], created["env_json"]), ("ubuntu", "m", '{"A": "b"}'))
        self.assertEqual((created["max_lifetime_secs"], command), (900, {"command": "true", "timeout_secs": 600}))
        self._assert_all_ended()

    async def test_run_failed(self) -> None:
        self.api.run_command = lambda command: {"exit_code": 3}
        with self.assertRaises(CommandFailedError):
            await clona.async_run("false", check=True)
        self._assert_all_ended()

    async def test_run_not_destroyed(self) -> None:
        """The warning names the line that ran the command."""
        self.api.destroy_refusals = [FakeApi.refusal(403, "permission_denied")]
        with self.assertWarnsRegex(RuntimeWarning, "sbx_1 .* 360 seconds") as warned:
            await clona.async_run("true")
        self.assertEqual(warned.filename, __file__)

    async def test_sandbox(self) -> None:
        """The sandbox is made when the block begins, with what was given, and ends with it, as its client does."""
        block = clona.async_sandbox(
            "ubuntu",
            size="m",
            env={"A": "b"},
            name="api",
            labels={"team": "a"},
            arch="x86_64",
            cpu_features=["avx2"],
            extra_hosts={"db": "10.0.0.2"},
            max_lifetime_secs=600,
            auto_stop_ttl_secs=300,
        )
        self.assertEqual(self.api.requests, [])
        async with block as sbx:
            self.assertEqual((sbx.status, sbx.client.key_source), ("running", "CLONA_API_KEY"))
        self._assert_all_ended()

        created = self.api.requests[0][2]
        del created["labels"]["clona.boot.id"]
        self.assertEqual(
            created,
            {
                "image": "ubuntu",
                "size": "m",
                "env_json": '{"A": "b"}',
                "name": "api",
                "labels": {"team": "a"},
                "arch": "x86_64",
                "cpu_features": ["avx2"],
                "extra_hosts": {"db": "10.0.0.2"},
                "max_lifetime_secs": 600,
                "auto_stop_ttl_secs": 300,
            },
        )

        self.api.requests.clear()
        sbx = await clona.async_sandbox(no_auto_stop=True)
        async with sbx:
            self.assertIsNone(self.api.requests[0][2]["auto_stop_ttl_secs"])
        self.assertTrue(self.clients[-1]._transport._connections._is_closed)

    async def test_sandbox_failed(self) -> None:
        self.api.create_outcome = FakeApi.refusal(403, "permission_denied")
        with self.assertRaises(PermissionDeniedError):
            async with clona.async_sandbox():
                self.fail("the block ran")
        self._assert_all_ended()

    async def test_cancelled_close(self) -> None:
        """A sandbox that did not start and could not be destroyed is named by the cancellation of the client's end."""
        self.api.reads = [("failed", "no image")]
        self.api.destroy_refusals = [FakeApi.refusal(403, "permission_denied")]
        closing = asyncio.Event()
        close = AsyncClonaClient.aclose

        async def close_later(client: AsyncClonaClient) -> None:
            closing.set()
            await asyncio.sleep(0.05)
            await close(client)

        async def play_block() -> None:
            async with clona.async_sandbox():
                self.fail("the block ran")

        with mock.patch.object(AsyncClonaClient, "aclose", close_later):
            block = asyncio.create_task(play_block())
            async with asyncio.timeout(5):
                await closing.wait()
            block.cancel()
            with self.assertRaises(asyncio.CancelledError) as raised:
                await block

        self.assertIn("sbx_1", raised.exception.__notes__[0])
        self.assertTrue(self.clients[0]._transport._connections._is_closed)

    async def test_no_key(self) -> None:
        with mock.patch.dict(os.environ, {"CLONA_ENDPOINT": self.api.url}, clear=True):
            with self.assertRaises(UnauthenticatedError):
                clona.async_sandbox()
            with self.assertRaises(UnauthenticatedError):
                await clona.async_run("true")

            await clona.async_run("true", api_key="sk-given")
        self.assertEqual(set(self.api.authorizations), {"Bearer sk-given"})

    async def test_cancelled(self) -> None:
        """A call that is cancelled at any of its steps leaves no sandbox and no connection."""
        create = self.api._create
        released = threading.Event()
        self.addCleanup(released.set)

        def create_slowly(body: Any) -> Any:
            answer = create(body)
            released.wait(10)
            return answer

        def run_slowly(command: str) -> dict[str, Any]:
            released.wait(10)
            return {}

        for label, status, slow_step in (
            ("create", "running", mock.patch.object(self.api, "_create", create_slowly)),
            ("start", "requested", contextlib.nullcontext()),
            ("command", "running", mock.patch.object(self.api, "run_command", run_slowly)),
        ):
            for in_scope in (False, True):
                with self.subTest(label, in_scope=in_scope), slow_step:
                    self.api.reads = [status]
                    self.clients.clear()
                    released.clear()
                    if in_scope:
                        with anyio.move_on_after(0.3) as scope:
                            await clona.async_run("sleep 60")
                        self.assertTrue(scope.cancelled_caught)
                    else:
                        with self.assertRaises(builtins.TimeoutError):
                            async with asyncio.timeout(0.3):
                                await clona.async_run("sleep 60")
                    released.set()

                    self._assert_all_ended()


if __name__ == "__main__":
    unittest.main()
