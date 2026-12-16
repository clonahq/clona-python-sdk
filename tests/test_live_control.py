"""Live integration tests for the Clona Python SDK against a Clona API endpoint.

Set `CLONA_TEST_ENDPOINT` (e.g. `http://127.0.0.1:8080`) to run them against a live Clona API with
ephemeral tenant and stack names. Without it they skip.
"""

from __future__ import annotations

import os
import secrets
import sys
import unittest
from pathlib import Path

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

from clona import (  # noqa: E402
    ClonaClient,
    InvalidArgumentError,
    NotFoundError,
    UnavailableError,
    sandbox_ref,
)


class TestLiveControlPlane(unittest.TestCase):
    endpoint: str

    @classmethod
    def setUpClass(cls) -> None:
        endpoint = os.environ.get("CLONA_TEST_ENDPOINT", "").strip()
        if not endpoint:
            raise unittest.SkipTest("CLONA_TEST_ENDPOINT is not set")

        cls.endpoint = endpoint.rstrip("/")

    def test_live_health_pools_stacks_and_cross_tenant_isolation(self) -> None:
        nonce = secrets.token_hex(4)
        tenant_a = f"ten_pysdk_a_{nonce}"
        tenant_b = f"ten_pysdk_b_{nonce}"
        stack_name = f"checkout-{nonce}"
        pool_name = f"pysdk-pool-{nonce}"

        client_a = ClonaClient(self.endpoint, tenant=tenant_a, timeout_secs=15.0)
        client_b = ClonaClient(self.endpoint, tenant=tenant_b, timeout_secs=15.0)

        self.assertEqual(client_a.healthz().get("status"), "ok")

        # Verify MCP tools/list works live
        tools = client_a.mcp_list_tools()
        tool_names = {t.name for t in tools}
        self.assertIn("clona_sandbox_create", tool_names)
        self.assertIn("clona_sandbox_list", tool_names)

        # Runner pool CRUD + cross-tenant isolation (needs no sandbox capacity)
        pool_created = False
        try:
            pool = client_a.create_runner_pool(
                pool_name,
                "acme/my-app",
                ["self-hosted", "clona-sdk-test"],
                "ubuntu",
                max_concurrency=2,
            )
            pool_created = True
            self.assertEqual(pool.pool_name, pool_name)
            self.assertEqual([p.pool_name for p in client_b.list_runner_pools() if p.pool_name == pool_name], [])
            with self.assertRaises(NotFoundError):
                client_b.delete_runner_pool(pool_name)
            self.assertTrue(client_a.delete_runner_pool(pool_name))
            pool_created = False
        finally:
            if pool_created:
                try:
                    client_a.delete_runner_pool(pool_name)
                except Exception:
                    pass

        # Reject ungrouped {{sandbox:...}} placeholder
        with self.assertRaises(InvalidArgumentError):
            client_a.create_sandbox(
                "ubuntu",
                env={"DB_HOST": sandbox_ref("db")},
            )

        # Sandbox & Stack lifecycle (ends early when the API has no sandbox capacity)
        created_ids: list[str] = []
        try:
            try:
                db = client_a.create_sandbox(
                    "ubuntu",
                    vcpus=1,
                    memory_mib=256,
                    name=f"db-{nonce}",
                    stack=stack_name,
                    service="db",
                )
            except UnavailableError:
                # No sandbox capacity: the stacks endpoint still answers.
                self.assertEqual(client_a.list_stacks(), [])
                return

            created_ids.append(db.sandbox_id)

            api = client_a.create_sandbox(
                "ubuntu",
                vcpus=1,
                memory_mib=256,
                name=f"api-{nonce}",
                stack=stack_name,
                service="api",
                env={"DB_HOST": sandbox_ref("db")},
            )
            created_ids.append(api.sandbox_id)

            # Tenant A sees the stack with both services
            stacks_a = client_a.list_stacks()
            matched = [s for s in stacks_a if s.stack == stack_name]
            self.assertEqual(len(matched), 1)
            self.assertEqual({svc.service for svc in matched[0].services}, {"api", "db"})

            # Cross-tenant isolation: Tenant B cannot see or destroy Tenant A's sandbox or stack
            self.assertEqual([s for s in client_b.list_stacks() if s.stack == stack_name], [])
            with self.assertRaises(NotFoundError):
                client_b.get_sandbox(api.sandbox_id)
            with self.assertRaises(NotFoundError):
                client_b.destroy_stack(stack_name)

            # Destroy stack cleanly via Tenant A
            destroyed = client_a.destroy_stack(stack_name)
            self.assertEqual(destroyed.stack, stack_name)
            self.assertEqual(set(destroyed.destroyed_sandbox_ids), {db.sandbox_id, api.sandbox_id})
            created_ids.clear()

            # Verify stack is gone (zero leaked resources)
            self.assertEqual([s for s in client_a.list_stacks() if s.stack == stack_name], [])
        finally:
            for sbx_id in created_ids:
                try:
                    client_a.destroy_sandbox(sbx_id)
                except Exception:
                    pass

        # Verify RAII SandboxHandle destroys cleanly even on exception
        leaked_id: str | None = None
        with self.assertRaises(RuntimeError):
            with client_a.sandbox("ubuntu", vcpus=1, memory_mib=256, name=f"raii-{nonce}") as handle:
                leaked_id = handle.sandbox_id
                self.assertEqual(handle.refresh().sandbox_id, leaked_id)
                raise RuntimeError("expected test failure")
        assert leaked_id is not None
        got_after = client_a.get_sandbox(leaked_id)
        self.assertEqual(got_after.status, "terminated")


if __name__ == "__main__":
    unittest.main()
