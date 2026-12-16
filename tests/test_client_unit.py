"""Unit tests for the Clona Python SDK against an in-process ThreadingHTTPServer mock."""

from __future__ import annotations

import json
import os
import stat
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

from clona import (  # noqa: E402
    TENANT_HEADER,
    TRACEPARENT_HEADER,
    AutoResizePolicy,
    ClonaClient,
    ConflictError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    QuotaExceededError,
    TimeoutError,
    TransportError,
    UnauthenticatedError,
    UnavailableError,
    sandbox_ref,
)


class _RecordedRequest:
    def __init__(
        self,
        method: str,
        path: str,
        query: dict[str, list[str]],
        headers: dict[str, str],
        body: Any,
    ) -> None:
        self.method = method
        self.path = path
        self.query = query
        self.headers = headers
        self.body = body


SAMPLE_PNG_BYTES = (
    b"\x89PNG\r\n\x1a\n"
    b"\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01\x08\x06\x00\x00\x00\x1f\x15\xc4\x89"
    b"\x00\x00\x00\rIDATx\x9cc`\x00\x02\x00\x00\x05\x00\x01\r\n-\xb4"
    b"\x00\x00\x00\x00IEND\xaeB`\x82"
)


class _MockControlServer:
    def __init__(self) -> None:
        self.requests: list[_RecordedRequest] = []
        self.next_error: tuple[int, str, str, bool] | None = None
        self.next_screenshot_bytes: bytes | None = None
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def _handle(self, method: str) -> None:
                parsed = urlparse(self.path)
                length = int(self.headers.get("Content-Length", "0"))
                raw_body = self.rfile.read(length) if length > 0 else b""
                decoded = json.loads(raw_body.decode("utf-8")) if raw_body else None
                hdrs = {k.lower(): v for k, v in self.headers.items()}
                parent.requests.append(
                    _RecordedRequest(method, parsed.path, parse_qs(parsed.query), hdrs, decoded)
                )

                if parent.next_error is not None:
                    status_code, code, message, retryable = parent.next_error
                    parent.next_error = None
                    self._send_json(
                        status_code,
                        {
                            "version": 1,
                            "status": "error",
                            "error": {
                                "code": code,
                                "message": message,
                                "retryable": retryable,
                            },
                        },
                    )
                    return

                tenant = hdrs.get(TENANT_HEADER, "ten_owner")
                path = parsed.path

                if method == "GET" and path == "/healthz":
                    self._send_json(200, {"status": "ok"})
                    return

                if method == "POST" and path == "/v1/sandboxes":
                    resp_payload: dict[str, Any] = {
                        "sandbox_id": "sbx_01TESTSANDBOX0000000000000",
                        "tenant_id": tenant,
                        "status": "running",
                        "host_id": "hst_worker1",
                    }
                    if isinstance(decoded, dict):
                        if "size" in decoded:
                            resp_payload["size"] = decoded["size"]
                        if "auto_resize" in decoded:
                            resp_payload["auto_resize"] = decoded["auto_resize"]
                        if "labels" in decoded:
                            resp_payload["labels"] = decoded["labels"]
                    self._send_envelope(200, resp_payload)
                    return

                if method == "POST" and path.startswith("/v1/sandboxes/") and path.endswith("/resize"):
                    sbx_id = path.split("/")[3]
                    target = decoded["target_size"] if isinstance(decoded, dict) else "m"
                    sizes = {"s": (2, 4096), "m": (4, 8192), "l": (8, 16384), "xl": (16, 32768)}
                    vcpus, mem = sizes.get(target, (4, 8192))
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": sbx_id,
                            "previous_size": "s",
                            "current_size": target,
                            "vcpus": vcpus,
                            "memory_mib": mem,
                            "status": "applied",
                        },
                    )
                    return

                if method == "GET" and path == "/v1/events":
                    self._send_envelope(
                        200,
                        {
                            "events": [
                                {
                                    "event_id": "evt_01resize",
                                    "tenant_id": tenant,
                                    "sandbox_id": "sbx_01TESTSANDBOX0000000000000",
                                    "kind": "sandbox.resized",
                                    "payload": {"from_size": "s", "to_size": "m"},
                                    "created_at_unix_secs": 1733900000,
                                }
                            ]
                        },
                    )
                    return

                if method == "POST" and path == "/v1/policies/network":
                    self._send_envelope(
                        200,
                        {
                            "policy_id": "npol_01test",
                            "name": decoded["name"],
                            "selector": decoded.get("selector", {}),
                            "egress_allow": decoded.get("egress_allow", []),
                            "egress_deny": decoded.get("egress_deny", []),
                            "allow_default_egress": decoded.get("allow_default_egress", True),
                        },
                    )
                    return

                if method == "GET" and path == "/v1/policies/network":
                    self._send_envelope(
                        200,
                        {
                            "policies": [
                                {
                                    "policy_id": "npol_01test",
                                    "name": "allow-github",
                                    "selector": {"env": "ci"},
                                    "egress_allow": ["github.com"],
                                    "egress_deny": [],
                                    "allow_default_egress": False,
                                }
                            ]
                        },
                    )
                    return

                if method == "DELETE" and path.startswith("/v1/policies/network/"):
                    pol_id = path.rsplit("/", 1)[-1]
                    self._send_envelope(200, {"policy_id": pol_id, "deleted": True})
                    return

                if method == "POST" and path == "/v1/policies/secrets":
                    self._send_envelope(
                        200,
                        {
                            "binding_id": "sbind_01test",
                            "name": decoded["name"],
                            "selector": decoded.get("selector", {}),
                            "env_key": decoded["env_key"],
                        },
                    )
                    return

                if method == "GET" and path == "/v1/policies/secrets":
                    self._send_envelope(
                        200,
                        {
                            "bindings": [
                                {
                                    "binding_id": "sbind_01test",
                                    "name": "openai-key",
                                    "selector": {"role": "agent"},
                                    "env_key": "OPENAI_API_KEY",
                                }
                            ]
                        },
                    )
                    return

                if method == "DELETE" and path.startswith("/v1/policies/secrets/"):
                    bind_id = path.rsplit("/", 1)[-1]
                    self._send_envelope(200, {"binding_id": bind_id, "deleted": True})
                    return

                if method == "GET" and path == "/v1/sandboxes":
                    self._send_envelope(
                        200,
                        {
                            "sandboxes": [
                                {
                                    "sandbox_id": "sbx_01TESTSANDBOX0000000000000",
                                    "tenant_id": tenant,
                                    "status": "running",
                                }
                            ]
                        },
                    )
                    return

                if method == "GET" and path.startswith("/v1/sandboxes/") and path.endswith("/screenshot"):
                    payload_bytes = (
                        parent.next_screenshot_bytes
                        if parent.next_screenshot_bytes is not None
                        else SAMPLE_PNG_BYTES
                    )
                    parent.next_screenshot_bytes = None
                    self.send_response(200)
                    self.send_header("Content-Type", "image/png")
                    self.send_header("Content-Length", str(len(payload_bytes)))
                    self.send_header("X-Clona-Width", "1")
                    self.send_header("X-Clona-Height", "1")
                    self.send_header("X-Clona-Capture-Source", "presenter_unix")
                    self.end_headers()
                    self.wfile.write(payload_bytes)
                    return

                if method == "GET" and path.startswith("/v1/sandboxes/"):
                    sbx_id = path.rsplit("/", 1)[-1]
                    include_placement = parse_qs(parsed.query).get("include_placement") == ["true"]
                    payload: dict[str, Any] = {
                        "sandbox_id": sbx_id,
                        "tenant_id": tenant,
                        "status": "running",
                    }
                    if include_placement:
                        payload["host_id"] = "hst_worker1"
                    self._send_envelope(200, payload)
                    return

                if method == "POST" and path.endswith("/exec"):
                    sbx_id = path.split("/")[3]
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": sbx_id,
                            "exit_code": 0,
                            "stdout": "hello from guest\n",
                            "stderr": "",
                            "duration_ms": 14,
                        },
                    )
                    return

                if method == "POST" and path.startswith("/v1/sandboxes/") and path.endswith("/snapshot"):
                    sbx_id = path.split("/")[3]
                    self._send_envelope(
                        200,
                        {
                            "snapshot_id": "snp_01TESTSNAP0000000000000000",
                            "sandbox_id": sbx_id,
                            "tenant_id": tenant,
                            "created_at_secs": 1700000000,
                        },
                    )
                    return

                if method == "POST" and path == "/v1/sandboxes/restore":
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": "sbx_01RESTORED0000000000000000",
                            "snapshot_id": decoded["snapshot_id"],
                            "tenant_id": tenant,
                            "status": "running",
                            "host_id": "hst_worker1",
                        },
                    )
                    return

                if method == "POST" and path.startswith("/v1/sandboxes/") and path.endswith("/fork"):
                    sbx_id = path.split("/")[3]
                    self._send_envelope(
                        200,
                        {
                            "parent_sandbox_id": sbx_id,
                            "snapshot_id": "snp_01FORKSNAP0000000000000000",
                            "sandboxes": [
                                {
                                    "sandbox_id": "sbx_01FORKED000000000000000000",
                                    "tenant_id": tenant,
                                    "status": "running",
                                }
                            ],
                        },
                    )
                    return

                if method == "DELETE" and path.startswith("/v1/sandboxes/"):
                    sbx_id = path.rsplit("/", 1)[-1]
                    self._send_envelope(200, {"sandbox_id": sbx_id, "destroyed": True})
                    return

                if method == "GET" and path == "/v1/stacks":
                    self._send_envelope(
                        200,
                        {
                            "stacks": [
                                {
                                    "stack": "checkout-main",
                                    "services": [
                                        {
                                            "service": "api",
                                            "sandbox_id": "sbx_01API000000000000000000000",
                                            "status": "running",
                                            "image": "ubuntu",
                                            "host_id": "hst_worker1",
                                        }
                                    ],
                                }
                            ]
                        },
                    )
                    return

                if method == "POST" and path.startswith("/v1/stacks/") and path.endswith("/snapshot"):
                    stack = path.split("/")[3]
                    self._send_envelope(
                        200,
                        {
                            "stack": stack,
                            "snapshots": [
                                {
                                    "service": "api",
                                    "sandbox_id": "sbx_01API000000000000000000000",
                                    "snapshot_id": "snp_01STACKSNAP000000000000000",
                                }
                            ],
                        },
                    )
                    return

                if method == "POST" and path.startswith("/v1/stacks/") and path.endswith("/fork"):
                    source_stack = path.split("/")[3]
                    target_stack = decoded["target_stack"]
                    self._send_envelope(
                        200,
                        {
                            "source_stack": source_stack,
                            "target_stack": target_stack,
                            "services": [
                                {
                                    "service": "api",
                                    "source_sandbox_id": "sbx_01API000000000000000000000",
                                    "snapshot_id": "snp_01STACKSNAP000000000000000",
                                    "forked_sandbox_id": "sbx_01FORKAPI00000000000000000",
                                    "status": "running",
                                    "host_id": "hst_worker1",
                                }
                            ],
                        },
                    )
                    return

                if method == "DELETE" and path.startswith("/v1/stacks/"):
                    stack = path.rsplit("/", 1)[-1]
                    self._send_envelope(
                        200,
                        {
                            "stack": stack,
                            "destroyed_sandbox_ids": ["sbx_01FORKAPI00000000000000000"],
                        },
                    )
                    return

                if method == "GET" and path == "/v1/snapshots":
                    self._send_envelope(
                        200,
                        {
                            "snapshots": [
                                {
                                    "snapshot_id": "snp_01TESTSNAP0000000000000000",
                                    "tenant_id": tenant,
                                    "source_sandbox_id": "sbx_01TESTSANDBOX0000000000000",
                                    "label": "warm-v1",
                                    "image": "ubuntu",
                                    "created_at_secs": 1700000000,
                                }
                            ]
                        },
                    )
                    return

                if method == "GET" and path.startswith("/v1/snapshots/"):
                    snp_id = path.rsplit("/", 1)[-1]
                    self._send_envelope(
                        200,
                        {
                            "snapshot": {
                                "snapshot_id": snp_id,
                                "tenant_id": tenant,
                                "source_sandbox_id": "sbx_01TESTSANDBOX0000000000000",
                                "label": "warm-v1",
                                "image": "ubuntu",
                                "created_at_secs": 1700000000,
                            }
                        },
                    )
                    return

                if method == "DELETE" and path.startswith("/v1/snapshots/"):
                    snp_id = path.rsplit("/", 1)[-1]
                    self._send_envelope(200, {"snapshot_id": snp_id, "deleted": True})
                    return

                if method == "GET" and path == "/v1/images":
                    self._send_envelope(
                        200,
                        {
                            "images": [
                                {
                                    "name": "ubuntu",
                                    "kernel_path": "/opt/clona/kernel",
                                    "rootfs_path": "/opt/clona/guest-ubuntu.ext4",
                                    "digest": "sha256:abc123",
                                    "created_at_secs": 1700000000,
                                }
                            ]
                        },
                    )
                    return

                if method == "POST" and path == "/v1/images":
                    self._send_envelope(
                        200,
                        {
                            "image": {
                                "name": decoded["name"],
                                "kernel_path": decoded["kernel_path"],
                                "rootfs_path": decoded["rootfs_path"],
                                "digest": decoded.get("digest"),
                                "created_at_secs": 1700000000,
                            }
                        },
                    )
                    return

                if method == "GET" and path == "/v1/runner-pools":
                    self._send_envelope(
                        200,
                        {
                            "pools": [
                                {
                                    "pool_name": "ci-runner",
                                    "tenant_id": tenant,
                                    "repo": "acme/my-app",
                                    "labels": ["self-hosted", "clona-ci"],
                                    "image": "ubuntu",
                                    "snapshot_id": None,
                                    "max_concurrency": 4,
                                }
                            ]
                        },
                    )
                    return

                if method == "POST" and path == "/v1/runner-pools":
                    self._send_envelope(
                        200,
                        {
                            "pool": {
                                "pool_name": decoded["pool_name"],
                                "tenant_id": tenant,
                                "repo": decoded["repo"],
                                "labels": decoded["labels_csv"].split(","),
                                "image": decoded["image"],
                                "snapshot_id": decoded.get("snapshot_id"),
                                "max_concurrency": decoded.get("max_concurrency", 2),
                            }
                        },
                    )
                    return

                if method == "POST" and path.startswith("/v1/runner-pools/") and path.endswith("/warm-snapshot"):
                    pool_name = path.split("/")[3]
                    self._send_envelope(
                        200,
                        {
                            "pool": {
                                "pool_name": pool_name,
                                "tenant_id": tenant,
                                "repo": "acme/my-app",
                                "labels": ["self-hosted"],
                                "image": "ubuntu",
                                "snapshot_id": decoded["snapshot_id"],
                                "max_concurrency": 4,
                            }
                        },
                    )
                    return

                if method == "DELETE" and path.startswith("/v1/runner-pools/"):
                    pool_name = path.rsplit("/", 1)[-1]
                    self._send_envelope(200, {"pool_name": pool_name, "deleted": True})
                    return

                if method == "POST" and path == "/v1/mcp":
                    rpc_method = decoded["method"]
                    if rpc_method == "tools/list":
                        self._send_json(
                            200,
                            {
                                "jsonrpc": "2.0",
                                "id": decoded["id"],
                                "result": {
                                    "tools": [
                                        {
                                            "name": "clona_sandbox_list",
                                            "description": "List sandboxes",
                                            "inputSchema": {"type": "object", "properties": {}},
                                        }
                                    ]
                                },
                            },
                        )
                        return
                    if rpc_method == "tools/call":
                        tool_name = decoded["params"]["name"]
                        if tool_name == "missing_tool":
                            self._send_json(
                                200,
                                {
                                    "jsonrpc": "2.0",
                                    "id": decoded["id"],
                                    "result": {
                                        "isError": True,
                                        "content": [],
                                        "structuredContent": {
                                            "version": 1,
                                            "status": "error",
                                            "error": {
                                                "code": "not_found",
                                                "message": "unknown tool",
                                                "retryable": False,
                                            },
                                        },
                                    },
                                },
                            )
                            return
                        self._send_json(
                            200,
                            {
                                "jsonrpc": "2.0",
                                "id": decoded["id"],
                                "result": {
                                    "isError": False,
                                    "content": [{"type": "text", "text": "{}"}],
                                    "structuredContent": {
                                        "version": 1,
                                        "status": "ok",
                                        "data": {"sandboxes": []},
                                    },
                                },
                            },
                        )
                        return

                self._send_json(
                    404,
                    {
                        "version": 1,
                        "status": "error",
                        "error": {"code": "not_found", "message": "not found", "retryable": False},
                    },
                )

            def _send_envelope(self, status_code: int, data: dict[str, Any]) -> None:
                self._send_json(status_code, {"version": 1, "status": "ok", "data": data})

            def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status_code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def do_GET(self) -> None:
                self._handle("GET")

            def do_POST(self) -> None:
                self._handle("POST")

            def do_DELETE(self) -> None:
                self._handle("DELETE")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def url(self) -> str:
        host, port = self.server.server_address
        return f"http://{host}:{port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


class TestClonaClientUnit(unittest.TestCase):
    def setUp(self) -> None:
        self.mock = _MockControlServer()
        self.explicit_tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        self.client = ClonaClient(
            self.mock.url,
            tenant="ten_acme",
            timeout_secs=10.0,
            traceparent=self.explicit_tp,
        )

    def tearDown(self) -> None:
        self.mock.close()

    def test_headers_tenant_and_traceparent_forwarding(self) -> None:
        health = self.client.healthz()
        self.assertEqual(health["status"], "ok")
        req = self.mock.requests[-1]
        self.assertEqual(req.headers[TENANT_HEADER], "ten_acme")
        self.assertEqual(req.headers[TRACEPARENT_HEADER], self.explicit_tp)

        auto_client = ClonaClient(self.mock.url, tenant="ten_beta")
        auto_client.healthz()
        auto_tp = self.mock.requests[-1].headers[TRACEPARENT_HEADER]
        parts = auto_tp.split("-")
        self.assertEqual(len(parts), 4)
        self.assertEqual(parts[0], "00")
        self.assertEqual(len(parts[1]), 32)
        self.assertEqual(len(parts[2]), 16)

    def test_public_api_excludes_admin_endpoints(self) -> None:
        public_attrs = set(dir(self.client))
        for forbidden in ("list_hosts", "admit_host", "cordon_host", "drain_host"):
            self.assertNotIn(forbidden, public_attrs)

    def test_all_customer_rest_endpoints_and_stack_env_interpolation(self) -> None:
        sbx = self.client.create_sandbox(
            "ubuntu",
            vcpus=2,
            memory_mib=512,
            name="api-1",
            stack="checkout-pr-42",
            service="api",
            env={"DB_HOST": sandbox_ref("db")},
        )
        self.assertEqual(sbx.sandbox_id, "sbx_01TESTSANDBOX0000000000000")
        create_body = self.mock.requests[-1].body
        parsed_env = json.loads(create_body["env_json"])
        self.assertEqual(parsed_env["CLONA_STACK"], "checkout-pr-42")
        self.assertEqual(parsed_env["CLONA_SERVICE"], "api")
        self.assertEqual(parsed_env["DB_HOST"], "{{sandbox:db}}")

        got = self.client.get_sandbox(sbx.sandbox_id, include_placement=True)
        self.assertEqual(got.host_id, "hst_worker1")
        self.assertEqual(len(self.client.list_sandboxes(limit=5)), 1)

        exec_res = self.client.exec_sandbox(sbx.sandbox_id, "echo hi", timeout_secs=15)
        self.assertEqual(exec_res.exit_code, 0)
        self.assertEqual(exec_res.stdout, "hello from guest\n")

        snap = self.client.snapshot_sandbox(sbx.sandbox_id, label="v1")
        self.assertEqual(snap.snapshot_id, "snp_01TESTSNAP0000000000000000")

        restored = self.client.restore_sandbox(snap.snapshot_id, vcpus=2, memory_mib=256)
        self.assertEqual(restored.snapshot_id, snap.snapshot_id)

        forked = self.client.fork_sandbox(sbx.sandbox_id, count=1)
        self.assertEqual(len(forked.sandboxes), 1)
        self.assertTrue(self.client.destroy_sandbox(sbx.sandbox_id))

        # Stacks
        stacks = self.client.list_stacks()
        self.assertEqual(stacks[0].stack, "checkout-main")
        st_snap = self.client.snapshot_stack("checkout-main", label="base")
        self.assertEqual(len(st_snap.snapshots), 1)
        st_fork = self.client.fork_stack("checkout-main", "checkout-pr-42")
        self.assertEqual(st_fork.target_stack, "checkout-pr-42")
        st_destroy = self.client.destroy_stack("checkout-pr-42")
        self.assertEqual(st_destroy.stack, "checkout-pr-42")

        # Snapshots
        self.assertEqual(len(self.client.list_snapshots(limit=10)), 1)
        self.assertEqual(self.client.get_snapshot(snap.snapshot_id).label, "warm-v1")
        self.assertTrue(self.client.delete_snapshot(snap.snapshot_id))

        # Images
        self.assertEqual(self.client.list_images()[0].name, "ubuntu")
        reg = self.client.register_image("custom", "/k", "/r", digest="sha256:123")
        self.assertEqual(reg.name, "custom")

        # Runner pools
        self.assertEqual(self.client.list_runner_pools(repo="acme/my-app")[0].pool_name, "ci-runner")
        pool = self.client.create_runner_pool(
            "ci-pool",
            "acme/my-app",
            ["self-hosted", "clona-ci"],
            "ubuntu",
            max_concurrency=4,
        )
        self.assertEqual(pool.labels, ("self-hosted", "clona-ci"))
        pinned = self.client.set_runner_pool_warm_snapshot("ci-pool", snap.snapshot_id)
        self.assertEqual(pinned.snapshot_id, snap.snapshot_id)
        self.assertTrue(self.client.delete_runner_pool("ci-pool"))

        # MCP
        tools = self.client.mcp_list_tools()
        self.assertEqual(tools[0].name, "clona_sandbox_list")
        call_res = self.client.mcp_call_tool("clona_sandbox_list", {})
        self.assertFalse(call_res["isError"])
        with self.assertRaises(NotFoundError):
            self.client.mcp_call_tool("missing_tool", {})

    def test_error_mapping_and_transport_error(self) -> None:
        cases = [
            (404, "not_found", NotFoundError, False),
            (400, "invalid_argument", InvalidArgumentError, False),
            (401, "unauthenticated", UnauthenticatedError, False),
            (403, "permission_denied", PermissionDeniedError, False),
            (409, "conflict", ConflictError, False),
            (429, "quota_exceeded", QuotaExceededError, True),
            (504, "timeout", TimeoutError, True),
            (503, "unavailable", UnavailableError, True),
        ]
        for http_code, wire_code, expected_cls, retryable in cases:
            self.mock.next_error = (http_code, wire_code, f"msg-{wire_code}", retryable)
            with self.assertRaises(expected_cls) as ctx:
                self.client.list_sandboxes()
            self.assertEqual(ctx.exception.code, wire_code)
            self.assertEqual(ctx.exception.status_code, http_code)
            self.assertEqual(ctx.exception.retryable, retryable)

        dead = ClonaClient("http://127.0.0.1:1", timeout_secs=1.0)
        with self.assertRaises(TransportError):
            dead.healthz()

    def test_raii_context_managers_destroy_even_on_exception(self) -> None:
        with self.assertRaises(RuntimeError):
            with self.client.sandbox(image="ubuntu", stack="checkout-pr-9", service="web") as sbx:
                self.assertEqual(sbx.sandbox_id, "sbx_01TESTSANDBOX0000000000000")
                raise RuntimeError("boom inside sandbox")

        delete_reqs = [r for r in self.mock.requests if r.method == "DELETE" and r.path.startswith("/v1/sandboxes/")]
        self.assertEqual(len(delete_reqs), 1)

        with self.assertRaises(ValueError):
            with self.client.forked_stack("checkout-main", "checkout-pr-9") as stack:
                self.assertEqual(stack.service_host("api"), "api.checkout-pr-9.internal")
                raise ValueError("boom inside forked stack")

        stack_deletes = [r for r in self.mock.requests if r.method == "DELETE" and r.path == "/v1/stacks/checkout-pr-9"]
        self.assertEqual(len(stack_deletes), 1)

    def test_extra_hosts_forwarded_on_create_fork_restore_and_context_manager(self) -> None:
        hosts = {"app.local": "127.0.0.1", "api.staging.local": "10.20.0.5"}
        with self.client.sandbox(image="ubuntu", extra_hosts=hosts) as handle:
            handle.fork(count=1, extra_hosts={"override.local": "127.0.0.2"})
        self.client.restore_sandbox("snp_01TESTSNAPSHOT000000000000", extra_hosts=hosts)

        create_req = [r for r in self.mock.requests if r.method == "POST" and r.path == "/v1/sandboxes"][-1]
        self.assertEqual(create_req.body["extra_hosts"], hosts)
        fork_req = [r for r in self.mock.requests if r.method == "POST" and r.path.endswith("/fork")][-1]
        self.assertEqual(fork_req.body["extra_hosts"], {"override.local": "127.0.0.2"})
        restore_req = [r for r in self.mock.requests if r.method == "POST" and r.path == "/v1/sandboxes/restore"][-1]
        self.assertEqual(restore_req.body["extra_hosts"], hosts)

    def test_screenshot_valid_png_save_to_display_handle_and_errors(self) -> None:
        # 1. Direct ClonaClient.screenshot() returns PNG bytes and passes display query param.
        png = self.client.screenshot("sbx_01SCREEN000000000000000000", display=":99")
        self.assertEqual(png, SAMPLE_PNG_BYTES)
        req = self.mock.requests[-1]
        self.assertEqual(req.method, "GET")
        self.assertEqual(req.path, "/v1/sandboxes/sbx_01SCREEN000000000000000000/screenshot")
        self.assertEqual(req.query, {"display": [":99"]})
        self.assertEqual(req.headers.get("accept"), "image/png")
        self.assertEqual(req.headers.get(TENANT_HEADER), "ten_acme")
        self.assertIn(TRACEPARENT_HEADER, req.headers)

        # 2. save_to writes PNG bytes to disk with strict owner-only permissions (0700 dirs,
        #    0600 file) and SandboxHandle.screenshot() delegates cleanly to ClonaClient.screenshot().
        with tempfile.TemporaryDirectory() as tmp:
            out_path = Path(tmp) / "nested" / "deep" / "frame.png"
            with self.client.sandbox(image="ubuntu") as sbx:
                saved = sbx.screenshot(display=":0", save_to=out_path)
            self.assertEqual(saved, SAMPLE_PNG_BYTES)
            self.assertEqual(out_path.read_bytes(), SAMPLE_PNG_BYTES)
            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(out_path.stat().st_mode), 0o600)
                self.assertEqual(stat.S_IMODE(out_path.parent.stat().st_mode), 0o700)
                self.assertEqual(stat.S_IMODE(out_path.parent.parent.stat().st_mode), 0o700)

            # Overwriting an existing looser-mode file also tightens permissions to 0600.
            existing = Path(tmp) / "existing.png"
            existing.write_bytes(b"old")
            if os.name == "posix":
                os.chmod(existing, 0o644)
            self.client.screenshot("sbx_01SCREEN000000000000000000", save_to=existing)
            self.assertEqual(existing.read_bytes(), SAMPLE_PNG_BYTES)
            if os.name == "posix":
                self.assertEqual(stat.S_IMODE(existing.stat().st_mode), 0o600)

            shot_req = [r for r in self.mock.requests if r.path.endswith("/screenshot")][-2]
            self.assertEqual(shot_req.path, "/v1/sandboxes/sbx_01TESTSANDBOX0000000000000/screenshot")
            self.assertEqual(shot_req.query, {"display": [":0"]})

        # 3. 404 / not_found error maps to NotFoundError with status_code=404.
        self.mock.next_error = (404, "not_found", "no active display", False)
        with self.assertRaises(NotFoundError) as ctx:
            self.client.screenshot("sbx_missing")
        self.assertEqual(ctx.exception.status_code, 404)
        self.assertEqual(ctx.exception.code, "not_found")

        # 4. Non-PNG 200 payload is rejected with TransportError.
        self.mock.next_screenshot_bytes = b"not-a-png"
        with self.assertRaises(TransportError):
            self.client.screenshot("sbx_01SCREEN000000000000000000")

        # 5. Empty sandbox_id raises InvalidArgumentError without hitting network.
        with self.assertRaises(InvalidArgumentError):
            self.client.screenshot("   ")

    def test_sizes_auto_resize_labels_events_and_policies(self) -> None:
        policy = AutoResizePolicy(enabled=True, max_size="L", sustain_secs=45, cooldown_secs=180)
        labels = {"env": "ci", "team": "platform"}

        with self.client.sandbox(
            image="ubuntu26",
            size="S",
            auto_resize=policy,
            labels=labels,
        ) as handle:
            self.assertEqual(handle.sandbox.size, "s")
            self.assertEqual(handle.sandbox.labels, labels)
            self.assertIsNotNone(handle.sandbox.auto_resize)
            assert handle.sandbox.auto_resize is not None
            self.assertEqual(handle.sandbox.auto_resize.max_size, "l")

            resized = handle.resize("M", reason="memory_pressure")
            self.assertEqual(resized.previous_size, "s")
            self.assertEqual(resized.current_size, "m")
            self.assertEqual(resized.vcpus, 4)
            self.assertEqual(resized.memory_mib, 8192)
            self.assertEqual(resized.status, "applied")

        create_req = [r for r in self.mock.requests if r.method == "POST" and r.path == "/v1/sandboxes"][-1]
        self.assertEqual(create_req.body["size"], "s")
        self.assertEqual(create_req.body["labels"], labels)
        self.assertEqual(create_req.body["auto_resize"]["max_size"], "l")
        self.assertEqual(create_req.body["auto_resize"]["sustain_secs"], 45)

        resize_req = [r for r in self.mock.requests if r.method == "POST" and r.path.endswith("/resize")][-1]
        self.assertEqual(resize_req.body, {"target_size": "m", "reason": "memory_pressure"})

        # Invalid VM size rejected client-side.
        with self.assertRaises(InvalidArgumentError):
            self.client.resize_sandbox("sbx_01TESTSANDBOX0000000000000", "xxl")

        # Repeatable label filter on list_sandboxes.
        self.client.list_sandboxes(limit=25, labels={"env": "ci", "team": "platform"})
        list_req = [r for r in self.mock.requests if r.method == "GET" and r.path == "/v1/sandboxes"][-1]
        self.assertEqual(list_req.query["limit"], ["25"])
        self.assertEqual(sorted(list_req.query["label"]), ["env=ci", "team=platform"])

        # Events feed.
        events = self.client.list_events(
            sandbox_id="sbx_01TESTSANDBOX0000000000000",
            kind="sandbox.resized",
            limit=10,
        )
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0].event_id, "evt_01resize")
        self.assertEqual(events[0].payload, {"from_size": "s", "to_size": "m"})
        ev_req = [r for r in self.mock.requests if r.method == "GET" and r.path == "/v1/events"][-1]
        self.assertEqual(
            ev_req.query,
            {
                "sandbox_id": ["sbx_01TESTSANDBOX0000000000000"],
                "kind": ["sandbox.resized"],
                "limit": ["10"],
            },
        )

        # Network policies CRUD.
        npol = self.client.create_network_policy(
            "allow-github",
            selector={"env": "ci"},
            egress_allow=["github.com"],
            allow_default_egress=False,
        )
        self.assertEqual(npol.policy_id, "npol_01test")
        self.assertEqual(npol.egress_allow, ("github.com",))
        self.assertFalse(npol.allow_default_egress)
        listed_npols = self.client.list_network_policies()
        self.assertEqual(len(listed_npols), 1)
        self.assertTrue(self.client.delete_network_policy("npol_01test"))

        # Secret bindings CRUD (value never echoed back on metadata model).
        sbind = self.client.create_secret_binding(
            "openai-key",
            "OPENAI_API_KEY",
            "sk-secret-value-never-echoed",
            selector={"role": "agent"},
        )
        self.assertEqual(sbind.binding_id, "sbind_01test")
        self.assertEqual(sbind.env_key, "OPENAI_API_KEY")
        self.assertFalse(hasattr(sbind, "secret_value"))
        listed_sbinds = self.client.list_secret_bindings()
        self.assertEqual(len(listed_sbinds), 1)
        self.assertEqual(listed_sbinds[0].selector, {"role": "agent"})
        self.assertTrue(self.client.delete_secret_binding("sbind_01test"))


if __name__ == "__main__":
    unittest.main()
