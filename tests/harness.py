"""What several test files share: an API in this process that answers each request, and the branch of a flow."""

from __future__ import annotations

import contextlib
import json
import sys
import threading
from collections.abc import Callable, Generator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

from clona._steps.step import Call  # noqa: E402


def branch(*runs: Callable[[], Any]) -> Generator[Call, Any, Any]:
    """A branch that runs each of ``runs`` in turn, and returns what the last one gave."""
    result = None
    for run in runs:
        result = yield Call(run)
    return result


class RecordedRequest:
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


RUNNER_POOL: dict[str, Any] = {"pool_name": "ci-pool", "repo": "acme/my-app", "labels": [], "image": "ubuntu", "max_concurrency": 4}


class MockControlServer:
    def __init__(self) -> None:
        self.requests: list[RecordedRequest] = []
        self.next_error: tuple[int, str, str, bool] | None = None
        self.next_error_details: dict[str, Any] | None = None
        self.snapshot_save: dict[str, Any] | None = None
        self.next_screenshot_bytes: bytes | None = None
        self.next_redirect: str | None = None
        self.next_cut_status: int | None = None
        # What a foreground command answers, by its text: the fields of an exec, or an HTTP status and an error.
        self.run_command: Callable[[str], dict[str, Any] | tuple[int, dict[str, Any]]] | None = None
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
                    RecordedRequest(method, parsed.path, parse_qs(parsed.query), hdrs, decoded)
                )

                if parent.next_redirect is not None:
                    location = parent.next_redirect
                    parent.next_redirect = None
                    self.send_response(302)
                    self.send_header("Location", location)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return

                if parent.next_cut_status is not None:
                    self.send_response(parent.next_cut_status)
                    parent.next_cut_status = None
                    self.send_header("Content-Length", "100")
                    self.end_headers()
                    self.wfile.write(b"{")
                    return

                if parent.next_error is not None:
                    status_code, code, message, retryable = parent.next_error
                    parent.next_error = None
                    error = {"code": code, "message": message, "retryable": retryable}
                    if parent.next_error_details is not None:
                        error["details"] = parent.next_error_details
                    self._send_json(status_code, {"version": 1, "status": "error", "error": error})
                    return

                tenant = "ten_owner"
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
                        if "arch" in decoded:
                            resp_payload["arch"] = decoded["arch"]
                        if decoded.get("cpu_features"):
                            resp_payload["cpu_features"] = sorted(set(decoded["cpu_features"]))
                        if "size" in decoded:
                            resp_payload["size"] = decoded["size"]
                        if "auto_resize" in decoded:
                            resp_payload["auto_resize"] = decoded["auto_resize"]
                        if "labels" in decoded:
                            resp_payload["labels"] = decoded["labels"]
                        if decoded.get("auto_stop_ttl_secs") is not None:
                            ttl = decoded["auto_stop_ttl_secs"]
                            resp_payload["auto_stop_ttl_secs"] = ttl
                            resp_payload["auto_stop_at_secs"] = 1_700_000_000 + ttl
                            resp_payload["auto_stop_remaining_secs"] = ttl
                    self._send_envelope(200, resp_payload)
                    return

                if method == "POST" and path.startswith("/v1/sandboxes/") and path.endswith("/stop"):
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": path.split("/")[3],
                            "tenant_id": tenant,
                            "status": "suspended",
                            "stop_snapshot_id": "snp_01STOPSNAP0000000000000000",
                            "auto_stop_ttl_secs": 3600,
                        },
                    )
                    return

                if method == "POST" and path.startswith("/v1/sandboxes/") and path.endswith("/resume"):
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": path.split("/")[3],
                            "tenant_id": tenant,
                            "status": "running",
                            "paused": False,
                            "host_id": "hst_worker1",
                            "stop_snapshot_id": "snp_01STOPSNAP0000000000000000",
                            "auto_stop_ttl_secs": 3600,
                            "auto_stop_at_secs": 1_700_003_600,
                            "auto_stop_remaining_secs": 3600,
                        },
                    )
                    return

                if method == "PATCH" and path.startswith("/v1/sandboxes/"):
                    ttl = decoded.get("auto_stop_ttl_secs") if isinstance(decoded, dict) else None
                    patched: dict[str, Any] = {
                        "sandbox_id": path.rsplit("/", 1)[-1],
                        "tenant_id": tenant,
                        "status": "running",
                        "expires_at_secs": 1_702_592_000,
                    }
                    if ttl is not None:
                        patched["auto_stop_ttl_secs"] = ttl
                        patched["auto_stop_at_secs"] = 1_700_000_000 + ttl
                        patched["auto_stop_remaining_secs"] = ttl
                    self._send_envelope(200, patched)
                    return

                if method == "POST" and path.startswith("/v1/sandboxes/") and path.endswith("/resize"):
                    sbx_id = path.split("/")[3]
                    target = decoded["target_size"] if isinstance(decoded, dict) else "m"
                    sizes = {
                        "s": (2, 4096),
                        "m": (4, 8192),
                        "l": (8, 16384),
                        "xl": (16, 32768),
                        "s-hm": (2, 8192),
                        "m-hm": (4, 16384),
                        "l-hm": (8, 32768),
                        "xl-hm": (16, 65536),
                        "s-hc": (4, 4096),
                        "m-hc": (8, 8192),
                        "l-hc": (16, 16384),
                        "xl-hc": (32, 32768),
                    }
                    vcpus, mem = sizes.get(target, (4, 8192))
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": sbx_id,
                            "previous_size": "s-hm",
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

                if method == "GET" and path.startswith("/v1/sandboxes/") and path.endswith("/processes"):
                    sbx_id = path.split("/")[3]
                    all_procs = [
                        {
                            "pid": 1,
                            "ppid": 0,
                            "user": "root",
                            "state": "S",
                            "cpu_percent": 0.2,
                            "cpu_time_ms": 120,
                            "memory_rss_kib": 4096,
                            "memory_percent": 0.4,
                            "started_at_secs": 1700000000,
                            "command": "/sbin/init",
                        },
                        {
                            "pid": 42,
                            "ppid": 1,
                            "user": "app",
                            "state": "R",
                            "cpu_percent": 37.5,
                            "cpu_time_ms": 4800,
                            "memory_rss_kib": 32768,
                            "memory_percent": 3.1,
                            "started_at_secs": 1700000010,
                            "command": "python3 worker.py",
                        },
                        {
                            "pid": 99,
                            "ppid": 1,
                            "user": "app",
                            "state": "S",
                            "cpu_percent": 4.0,
                            "cpu_time_ms": 900,
                            "memory_rss_kib": 131072,
                            "memory_percent": 12.5,
                            "started_at_secs": 1700000020,
                            "command": "node server.js",
                        },
                    ]
                    qs = parse_qs(parsed.query)
                    if "max_entries" in qs:
                        all_procs = all_procs[: int(qs["max_entries"][0])]
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": sbx_id,
                            "total_memory_kib": 1048576,
                            "uptime_secs": 360,
                            "processes": all_procs,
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
                    if isinstance(decoded, dict) and decoded.get("detach"):
                        self._send_envelope(
                            200,
                            {
                                "sandbox_id": sbx_id,
                                "exit_code": 0,
                                "stdout": "",
                                "stderr": "",
                                "duration_ms": 5,
                                "detached": True,
                                "pid": 4242,
                                "log_path": decoded.get("log_path", "/dev/null"),
                            },
                        )
                    elif parent.run_command is not None:
                        answer = parent.run_command(decoded["command"])
                        if isinstance(answer, tuple):
                            self._send_json(answer[0], {"version": 1, "status": "error", "error": answer[1]})
                            return
                        fields = {"sandbox_id": sbx_id, "exit_code": 0, "stdout": "", "stderr": "", "duration_ms": 1}
                        self._send_envelope(200, fields | answer)
                    else:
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
                            "size": "s",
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
                                    "size": "s",
                                    "created_at_secs": 1700000000,
                                }
                            ]
                        },
                    )
                    return

                if method == "GET" and path.startswith("/v1/snapshots/"):
                    snp_id = path.rsplit("/", 1)[-1]
                    if parent.snapshot_save is not None:
                        self._send_envelope(200, {"save": parent.snapshot_save})
                        return
                    self._send_envelope(
                        200,
                        {
                            "snapshot": {
                                "snapshot_id": snp_id,
                                "tenant_id": tenant,
                                "source_sandbox_id": "sbx_01TESTSANDBOX0000000000000",
                                "label": "warm-v1",
                                "image": "ubuntu",
                                "size": "s",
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
                    image_payload: dict[str, Any] = {
                        "name": decoded["name"],
                        "kernel_path": decoded["kernel_path"],
                        "rootfs_path": decoded["rootfs_path"],
                        "digest": decoded.get("digest"),
                        "created_at_secs": 1700000000,
                    }
                    if "arch" in decoded:
                        image_payload["arch"] = decoded["arch"]
                    self._send_envelope(200, {"image": image_payload})
                    return

                if method == "GET" and path == "/v1/runner-pools":
                    pool = {
                        "pool_name": "ci-runner",
                        "tenant_id": tenant,
                        "repo": "acme/my-app",
                        "labels": ["self-hosted", "clona-ci"],
                        "image": "ubuntu",
                        "snapshot_id": None,
                        "max_concurrency": 4,
                        "size": "m-hc",
                    }
                    answer: dict[str, Any] = {"pools": [pool]}
                    if parse_qs(parsed.query).get("repo") == ["acme/blocked"]:
                        answer["pools"] += [
                            {**pool, "pool_name": "net"},
                            {**pool, "pool_name": "idle", "jobs_waiting": 0},
                            {**pool, "pool_name": "full", "jobs_waiting": 2, "waiting_reason": "slots_full"},
                            {**pool, "pool_name": "later", "jobs_waiting": 1, "waiting_reason": "a_later_reason"},
                        ]
                        answer["not_starting_reasons"] = {"net": "The VPC no longer exists."}
                    self._send_envelope(200, answer)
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
                                "size": decoded.get("size"),
                            }
                        },
                    )
                    return

                if method in ("POST", "DELETE") and path.startswith("/v1/runner-pools/") and path.endswith("/warm-snapshot"):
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
                                "snapshot_id": decoded["snapshot_id"] if method == "POST" else None,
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
                                                "details": {"tool": "missing_tool"},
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
                # A client whose time is over has closed the connection.
                with contextlib.suppress(BrokenPipeError, ConnectionResetError):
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

            def do_PATCH(self) -> None:
                self._handle("PATCH")

            def do_PUT(self) -> None:
                self._handle("PUT")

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
