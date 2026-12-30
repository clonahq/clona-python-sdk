"""Live tests of the Clona Python SDK against the Clona API, run when CLONA_TEST_API_KEY is set."""

from __future__ import annotations

import contextlib
import dataclasses
import os
import secrets
import sys
import time
import unittest
from pathlib import Path
from unittest import mock

TESTS = Path(__file__).resolve().parent
SDK_SRC = Path(__file__).resolve().parents[1] / "src"
for folder in (TESTS, SDK_SRC):
    if str(folder) not in sys.path:
        sys.path.insert(0, str(folder))

from live_shortcuts import LiveAsyncShortcuts, LiveShortcuts  # noqa: E402

from clona import (  # noqa: E402
    DEFAULT_ENDPOINT,
    ClonaClient,
    InvalidArgumentError,
    NotFoundError,
    StackSnapshot,
    UnavailableError,
    sandbox_ref,
)

IMAGE = "ubuntu"  # an image of the production API (docs: Sandboxes)


def _env(name: str) -> str:
    """Value of the environment variable ``name`` without surrounding blanks, empty when unset."""
    return os.environ.get(name, "").strip()


class TestLiveApi(unittest.TestCase):
    endpoint: str
    api_key: str

    @classmethod
    def setUpClass(cls) -> None:
        api_key = _env("CLONA_TEST_API_KEY")
        if not api_key:
            raise unittest.SkipTest("CLONA_TEST_API_KEY is not set")

        endpoint = _env("CLONA_TEST_ENDPOINT") or DEFAULT_ENDPOINT
        cls.api_key = api_key
        cls.endpoint = endpoint.rstrip("/")

    def _client(self, api_key: str) -> ClonaClient:
        """Client of the API under test authenticating with ``api_key``."""
        return ClonaClient(api_key, endpoint=self.endpoint, timeout_secs=15.0)

    def _other_client(self) -> ClonaClient:
        """Client of a second account, from CLONA_TEST_API_KEY_B; the test skips without it."""
        other_key = _env("CLONA_TEST_API_KEY_B")
        if not other_key:
            self.skipTest("CLONA_TEST_API_KEY_B is not set")
        return self._client(other_key)

    def test_live_api(self) -> None:
        """Health, MCP tools, runner pool CRUD, the stack lifecycle and the sandbox handle's cleanup on one account."""
        nonce = secrets.token_hex(4)
        stack_name = f"checkout-{nonce}"
        pool_name = f"pysdk-pool-{nonce}"
        client = self._client(self.api_key)

        self.assertEqual(client.healthz().get("status"), "ok")
        tool_names = {tool.name for tool in client.mcp_list_tools()}
        self.assertIn("clona_sandbox_create", tool_names)
        self.assertIn("clona_sandbox_list", tool_names)

        # Runner pool CRUD (needs no sandbox capacity)
        pool = client.create_runner_pool(pool_name, "acme/my-app", ["self-hosted", "clona-sdk-test"], IMAGE, max_concurrency=2)
        try:
            self.assertEqual(pool.pool_name, pool_name)
        finally:
            self.assertTrue(client.delete_runner_pool(pool_name))

        # Reject ungrouped {{sandbox:...}} placeholder
        with self.assertRaises(InvalidArgumentError):
            client.create_sandbox(IMAGE, env={"DB_HOST": sandbox_ref("db")})

        # Names of two architectures, so that no host can answer
        with self.assertRaises(InvalidArgumentError):
            client.create_sandbox(IMAGE, cpu_features=["avx512", "sve2"])

        # Sandbox & Stack lifecycle
        created_ids: list[str] = []
        try:
            try:
                db = client.create_sandbox(IMAGE, size="s", name=f"db-{nonce}", stack=stack_name, service="db")
            except UnavailableError:
                self.assertEqual([s for s in client.list_stacks() if s.stack == stack_name], [])
                self.skipTest("the API has no sandbox capacity: the stack lifecycle and the handle's cleanup did not run")

            created_ids.append(db.sandbox_id)
            api = client.create_sandbox(
                IMAGE,
                size="s",
                name=f"api-{nonce}",
                stack=stack_name,
                service="api",
                env={"DB_HOST": sandbox_ref("db")},
            )
            created_ids.append(api.sandbox_id)

            # The account sees the stack with both services
            matched = [s for s in client.list_stacks() if s.stack == stack_name]
            self.assertEqual(len(matched), 1)
            self.assertEqual({svc.service for svc in matched[0].services}, {"api", "db"})

            # Destroy the stack cleanly
            destroyed = client.destroy_stack(stack_name)
            self.assertEqual(destroyed.stack, stack_name)
            self.assertEqual(set(destroyed.destroyed_sandbox_ids), {db.sandbox_id, api.sandbox_id})
            created_ids.clear()

            # Verify stack is gone (zero leaked resources)
            self.assertEqual([s for s in client.list_stacks() if s.stack == stack_name], [])
        finally:
            for sbx_id in created_ids:
                try:
                    client.destroy_sandbox(sbx_id)
                except Exception:
                    pass

        # Verify RAII SandboxHandle destroys cleanly even on exception
        leaked_id: str | None = None
        with self.assertRaises(RuntimeError):
            with client.sandbox(IMAGE, size="s", name=f"raii-{nonce}") as handle:
                leaked_id = handle.sandbox_id
                self.assertEqual(handle.refresh().sandbox_id, leaked_id)
                raise RuntimeError("expected test failure")
        assert leaked_id is not None
        self.assertEqual(client.get_sandbox(leaked_id).status, "terminated")

    def test_live_shortcuts(self) -> None:
        """The checks of ``live_shortcuts.py`` all hold, with the README of this folder."""
        self._play_shortcuts(LiveShortcuts, "clona.run, clona.sandbox and the copies of files did not all run")

    def test_live_async_shortcuts(self) -> None:
        """Those for asyncio hold too."""
        self._play_shortcuts(LiveAsyncShortcuts, "clona.async_run, clona.async_sandbox and the cancelled calls did not all run")

    def _play_shortcuts(self, shortcuts_type: type[LiveShortcuts | LiveAsyncShortcuts], left_out: str) -> None:
        readme = (SDK_SRC.parent / "README.md").read_text(encoding="utf-8")
        with mock.patch.dict(os.environ, {"CLONA_API_KEY": self.api_key, "CLONA_ENDPOINT": self.endpoint}):
            shortcuts = shortcuts_type(readme)
            try:
                failed = shortcuts.play()
            except UnavailableError as error:
                if not error.is_sandbox_not_created:
                    raise
                self.skipTest(f"the API has no sandbox capacity: {left_out}")
        self.assertEqual(failed, [])

    def test_live_auto_stop(self) -> None:
        """A sandbox's auto-stop TTL is set on create, extended, turned off, and kept across a stop and a resume."""
        # Above the 30 s a stop may hold the request while the sandbox is snapshotted.
        client = ClonaClient(self.api_key, endpoint=self.endpoint, timeout_secs=60.0)
        try:
            handle = client.sandbox(IMAGE, size="s", name=f"autostop-{secrets.token_hex(4)}", auto_stop_ttl_secs=600)
        except UnavailableError:
            self.skipTest("the API has no sandbox capacity: the auto-stop lifecycle did not run")

        with handle:
            self.assertEqual(handle.sandbox.auto_stop_ttl_secs, 600)
            deadline = time.monotonic() + 120.0
            while handle.refresh().status != "running":
                self.assertNotIn(handle.status, ("failed", "terminated"))
                self.assertLess(time.monotonic(), deadline, f"sandbox still {handle.status} after 120 s")
                time.sleep(0.5)

            extended = handle.extend(hours=1)
            disabled = handle.extend(no_auto_stop=True)
            restored = handle.extend(auto_stop_ttl_secs=900)
            stopped = handle.stop()
            resumed = handle.resume()

            self.assertEqual((extended.auto_stop_ttl_secs, extended.auto_stop_remaining_secs is not None), (3600, True))
            self.assertEqual((disabled.auto_stop_ttl_secs, disabled.auto_stop_at_secs), (None, None))
            self.assertEqual(restored.auto_stop_ttl_secs, 900)
            self.assertEqual((stopped.sandbox_id, stopped.status, stopped.auto_stop_ttl_secs), (handle.sandbox_id, "suspended", 900))
            self.assertIsNotNone(stopped.stop_snapshot_id)
            self.assertEqual(
                (resumed.sandbox_id, resumed.paused, resumed.auto_stop_ttl_secs),
                (handle.sandbox_id, False, 900),
            )

    def test_live_stack_fork(self) -> None:
        """A stack snapshot starts a stack once its source is gone, and is a missing one for a second account."""
        client = ClonaClient(self.api_key, endpoint=self.endpoint, timeout_secs=60.0)
        nonce = secrets.token_hex(4)
        source, target = f"base-{nonce}", f"copy-{nonce}"
        try:
            sandbox = client.create_sandbox(IMAGE, size="s", name=f"db-{nonce}", stack=source, service="db")
        except UnavailableError:
            self.skipTest("the API has no sandbox capacity: the stack fork did not run")

        self.addCleanup(self._destroy_stack, client, source)
        deadline = time.monotonic() + 120.0
        while client.get_sandbox(sandbox.sandbox_id).status != "running":
            self.assertLess(time.monotonic(), deadline, "the source sandbox does not run after 120 s")
            time.sleep(0.5)
        snapshot = client.snapshot_stack(source)
        for entry in snapshot.snapshots:
            self.addCleanup(client.delete_snapshot, entry.snapshot_id)
        client.destroy_stack(source)

        self.addCleanup(self._destroy_stack, client, target)
        forked = client.fork_stack(source, target, snapshot=snapshot, max_lifetime_secs=600, labels={"run": nonce})

        self.assertEqual([entry.service for entry in forked.services], ["db"])
        copies = client.list_sandboxes(live=True, labels={"run": nonce})
        self.assertEqual([(copy.stack, copy.service) for copy in copies], [(target, "db")])

        other = self._other_client()
        missing = StackSnapshot(
            stack=source,
            snapshots=tuple(dataclasses.replace(entry, snapshot_id="snp_missing01") for entry in snapshot.snapshots),
        )
        refusals = []
        for refused in (snapshot, missing):
            with self.assertRaises(NotFoundError) as ctx:
                other.fork_stack(source, target, snapshot=refused)
            refusals.append((ctx.exception.status_code, str(ctx.exception)))
        self.assertEqual(refusals[0], refusals[1])

    @staticmethod
    def _destroy_stack(client: ClonaClient, stack: str) -> None:
        with contextlib.suppress(NotFoundError):
            client.destroy_stack(stack)

    def test_live_pool_isolation(self) -> None:
        """A second account can neither see nor delete this account's runner pool."""
        pool_name = f"pysdk-pool-{secrets.token_hex(4)}"
        other = self._other_client()
        client = self._client(self.api_key)

        client.create_runner_pool(pool_name, "acme/my-app", ["self-hosted", "clona-sdk-test"], IMAGE, max_concurrency=2)
        try:
            self.assertEqual([p.pool_name for p in other.list_runner_pools() if p.pool_name == pool_name], [])
            with self.assertRaises(NotFoundError):
                other.delete_runner_pool(pool_name)
        finally:
            self.assertTrue(client.delete_runner_pool(pool_name))

    def test_live_stack_isolation(self) -> None:
        """A second account can neither see nor destroy this account's sandbox or stack."""
        nonce = secrets.token_hex(4)
        stack_name = f"checkout-{nonce}"
        other = self._other_client()
        client = self._client(self.api_key)

        try:
            sandbox = client.create_sandbox(IMAGE, size="s", name=f"db-{nonce}", stack=stack_name, service="db")
        except UnavailableError:
            self.skipTest("the API has no sandbox capacity")

        try:
            self.assertEqual([s for s in other.list_stacks() if s.stack == stack_name], [])
            with self.assertRaises(NotFoundError):
                other.get_sandbox(sandbox.sandbox_id)
            with self.assertRaises(NotFoundError):
                other.destroy_stack(stack_name)
        finally:
            client.destroy_stack(stack_name)


if __name__ == "__main__":
    unittest.main()
