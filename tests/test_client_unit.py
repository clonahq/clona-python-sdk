"""Unit tests for the Clona Python SDK against an in-process ThreadingHTTPServer mock."""

from __future__ import annotations

import dataclasses
import json
import os
import socket
import stat
import sys
import tempfile
import threading
import unittest
from collections import UserList
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, urlparse

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

import clona  # noqa: E402
from clona import (  # noqa: E402
    TRACEPARENT_HEADER,
    AutoResizePolicy,
    ClonaClient,
    ConflictError,
    InternalError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    QuotaExceededError,
    Sandbox,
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
        self.next_error_details: dict[str, Any] | None = None
        self.snapshot_save: dict[str, Any] | None = None
        self.next_screenshot_bytes: bytes | None = None
        self.next_redirect: str | None = None
        self.next_cut_status: int | None = None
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
            "sk-test-key",
            endpoint=self.mock.url,
            timeout_secs=10.0,
            traceparent=self.explicit_tp,
        )

    def tearDown(self) -> None:
        self.mock.close()

    def test_auth_headers(self) -> None:
        """Requests carry the API key as a bearer token and the traceparent, and no account header."""
        self.client.list_sandboxes()
        req = self.mock.requests[-1]
        self.assertEqual(req.headers["authorization"], "Bearer sk-test-key")
        self.assertNotIn("x-clona-tenant-id", req.headers, "the account comes from the API key alone")
        self.assertEqual(req.headers[TRACEPARENT_HEADER], self.explicit_tp)

        auto_client = ClonaClient("sk-test-key", endpoint=self.mock.url)
        auto_client.healthz()
        auto_tp = self.mock.requests[-1].headers[TRACEPARENT_HEADER]
        parts = auto_tp.split("-")
        self.assertEqual(len(parts), 4)
        self.assertEqual(parts[0], "00")
        self.assertEqual(len(parts[1]), 32)
        self.assertEqual(len(parts[2]), 16)

    def test_env_defaults(self) -> None:
        """The endpoint and the API key come from the arguments, else from the environment, else the defaults."""
        production = "https://api.clonahq.com"
        rows: list[tuple[str, dict[str, str], dict[str, str], str, str | None]] = [
            ("nothing set", {}, {}, production, None),
            ("api key", {"CLONA_API_KEY": " sk-env "}, {}, production, "sk-env"),
            ("token fallback", {"CLONA_TOKEN": "sk-token"}, {}, production, "sk-token"),
            ("api key before token", {"CLONA_API_KEY": "sk-env", "CLONA_TOKEN": "sk-token"}, {}, production, "sk-env"),
            ("endpoint", {"CLONA_ENDPOINT": "http://clona.test/"}, {}, "http://clona.test", None),
            (
                "arguments first",
                {"CLONA_API_KEY": "sk-env", "CLONA_ENDPOINT": "http://env.test"},
                {"api_key": "sk-arg", "endpoint": "http://arg.test"},
                "http://arg.test",
                "sk-arg",
            ),
        ]
        for name, env, kwargs, endpoint, api_key in rows:
            with self.subTest(name), mock.patch.dict(os.environ, env, clear=True):
                client = ClonaClient(**kwargs)

                self.assertEqual(client.endpoint, endpoint)
                self.assertEqual(client.api_key, api_key)

    def test_client_copies(self) -> None:
        """with_api_key and with_traceparent keep the endpoint, the timeout and the other setting, and read no environment."""
        other_tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
        keyless = ClonaClient("", endpoint=self.mock.url, timeout_secs=10.0, traceparent=self.explicit_tp)
        with mock.patch.dict(os.environ, {"CLONA_API_KEY": "sk-env", "CLONA_TOKEN": "sk-env"}):
            rows = [
                ("new key", self.client.with_api_key("sk-other"), "Bearer sk-other", self.explicit_tp),
                ("no key", self.client.with_api_key(None), None, self.explicit_tp),
                ("new traceparent", self.client.with_traceparent(other_tp), "Bearer sk-test-key", other_tp),
                ("keyless traceparent", keyless.with_traceparent(other_tp), None, other_tp),
            ]
        for name, copy, authorization, traceparent in rows:
            with self.subTest(name):
                self.assertEqual(copy.endpoint, self.mock.url)
                self.assertEqual(copy.timeout_secs, 10.0)

                copy.list_sandboxes()

                req = self.mock.requests[-1]
                self.assertEqual(req.headers.get("authorization"), authorization)
                self.assertEqual(req.headers[TRACEPARENT_HEADER], traceparent)

    def test_cross_origin_redirect(self) -> None:
        """A redirect of an authenticated request to another port or scheme is refused, and the key never follows it."""
        other = _MockControlServer()
        self.addCleanup(other.close)
        rows = [
            ("another port", f"{other.url}/v1/sandboxes"),
            ("another scheme", self.mock.url.replace("http://", "https://", 1) + "/v1/sandboxes"),
        ]
        for name, location in rows:
            with self.subTest(name):
                self.mock.next_redirect = location

                with self.assertRaisesRegex(TransportError, "cross-origin redirect"):
                    self.client.list_sandboxes()

                self.assertEqual(other.requests, [])

    def test_url_as_api_key(self) -> None:
        """A URL given as the API key, the old positional endpoint, is refused."""
        with self.assertRaises(InvalidArgumentError):
            ClonaClient("https://api.clonahq.com")

    def test_no_tenant(self) -> None:
        """No exported name, client attribute or field of an exported model names a tenant."""
        exported = {name: value for name, value in vars(clona).items() if name in clona.__all__}
        names = set(clona.__all__) | {name for name in dir(self.client) if not name.startswith("_")}
        for value in exported.values():
            if isinstance(value, type) and dataclasses.is_dataclass(value):
                names |= {field.name for field in dataclasses.fields(value)}

        self.assertEqual({name for name in names if "tenant" in name.lower()}, set())

    def test_public_api_excludes_admin_endpoints(self) -> None:
        public_attrs = set(dir(self.client))
        for forbidden in ("list_hosts", "admit_host", "cordon_host", "drain_host"):
            self.assertNotIn(forbidden, public_attrs)

    def test_all_customer_rest_endpoints_and_stack_env_interpolation(self) -> None:
        sbx = self.client.create_sandbox(
            "ubuntu",
            size="s",
            name="api-1",
            stack="checkout-pr-42",
            service="api",
            env={"DB_HOST": sandbox_ref("db")},
        )
        self.assertEqual(sbx.sandbox_id, "sbx_01TESTSANDBOX0000000000000")
        create_body = self.mock.requests[-1].body
        self.assertEqual(create_body["size"], "s")
        self.assertNotIn("vcpus", create_body)
        self.assertNotIn("memory_mib", create_body)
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
        self.assertEqual(snap.size, "s")

        restored = self.client.restore_sandbox(snap.snapshot_id, size="s-hm")
        self.assertEqual(restored.snapshot_id, snap.snapshot_id)
        restore_body = self.mock.requests[-1].body
        self.assertEqual(restore_body["size"], "s-hm")
        self.assertNotIn("vcpus", restore_body)
        self.assertNotIn("memory_mib", restore_body)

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
        self.assertEqual(self.mock.requests[-1].body, {"target_stack": "checkout-pr-42"})
        with self.client.forked_stack(
            "checkout-main",
            "checkout-pr-43",
            snapshot=st_snap,
            max_lifetime_secs=600,
            auto_stop_ttl_secs=7200,
            labels={"run": "42"},
        ):
            self.assertEqual(
                self.mock.requests[-1].body,
                {
                    "target_stack": "checkout-pr-43",
                    "max_lifetime_secs": 600,
                    "auto_stop_ttl_secs": 7200,
                    "labels": {"run": "42"},
                    "snapshots": [
                        {
                            "service": "api",
                            "sandbox_id": "sbx_01API000000000000000000000",
                            "snapshot_id": "snp_01STACKSNAP000000000000000",
                        }
                    ],
                },
            )
        st_destroy = self.client.destroy_stack("checkout-pr-42")
        self.assertEqual(st_destroy.stack, "checkout-pr-42")

        # Snapshots
        listed_snaps = self.client.list_snapshots(limit=10)
        self.assertEqual(len(listed_snaps), 1)
        self.assertEqual(listed_snaps[0].size, "s")
        got_snap = self.client.get_snapshot(snap.snapshot_id)
        self.assertEqual(got_snap.label, "warm-v1")
        self.assertEqual(got_snap.size, "s")
        self.assertTrue(self.client.delete_snapshot(snap.snapshot_id))

        # Images
        self.assertEqual(self.client.list_images()[0].name, "ubuntu")
        reg = self.client.register_image("custom", "/k", "/r", digest="sha256:123")
        self.assertEqual(reg.name, "custom")

        # Runner pools
        listed_pools = self.client.list_runner_pools(repo="acme/my-app")
        self.assertEqual(listed_pools[0].pool_name, "ci-runner")
        self.assertEqual(listed_pools[0].size, "m-hc")
        self.assertIsNone(listed_pools[0].not_starting_reason)
        blocked = self.client.list_runner_pools(repo="acme/blocked")
        reasons = {pool.pool_name: pool.not_starting_reason for pool in blocked if pool.not_starting_reason}
        self.assertEqual(reasons, {"net": "The VPC no longer exists."})
        waits = {pool.pool_name: (pool.jobs_waiting, pool.waiting_reason) for pool in blocked}
        self.assertEqual(
            waits,
            {"ci-runner": (None, None), "net": (None, None), "idle": (0, None), "full": (2, "slots_full"), "later": (1, "a_later_reason")},
        )
        pool = self.client.create_runner_pool(
            "ci-pool",
            "acme/my-app",
            ["self-hosted", "clona-ci"],
            "ubuntu",
            max_concurrency=4,
            size="M-HC",
        )
        self.assertEqual(pool.labels, ("self-hosted", "clona-ci"))
        self.assertEqual(pool.size, "m-hc")
        pool_req = [
            r for r in self.mock.requests if r.method == "POST" and r.path == "/v1/runner-pools"
        ][-1]
        self.assertEqual(pool_req.body["size"], "m-hc")
        self.assertNotIn("vcpus", pool_req.body)
        self.assertNotIn("memory_mib", pool_req.body)
        pinned = self.client.set_runner_pool_warm_snapshot("ci-pool", snap.snapshot_id)
        self.assertEqual(pinned.snapshot_id, snap.snapshot_id)
        cleared = self.client.clear_runner_pool_warm_snapshot("ci-pool")
        self.assertEqual((cleared.pool_name, cleared.snapshot_id), ("ci-pool", None))
        self.assertTrue(self.client.delete_runner_pool("ci-pool"))

        # MCP
        tools = self.client.mcp_list_tools()
        self.assertEqual(tools[0].name, "clona_sandbox_list")
        call_res = self.client.mcp_call_tool("clona_sandbox_list", {})
        self.assertFalse(call_res["isError"])
        with self.assertRaises(NotFoundError) as ctx:
            self.client.mcp_call_tool("missing_tool", {})
        self.assertEqual(ctx.exception.details, {"tool": "missing_tool"})

    def test_sandbox_last_stop_failure(self) -> None:
        data = {"sandbox_id": "sbx_one", "status": "running"}
        self.assertIsNone(clona.models.Sandbox.from_dict(data).last_stop_failure)
        data["last_stop_failure"] = {"code": "snapshot_changes_too_large", "at_secs": 1_797_999_000}
        self.assertEqual(
            clona.models.Sandbox.from_dict(data).last_stop_failure,
            clona.StopFailure(code="snapshot_changes_too_large", at_secs=1_797_999_000),
        )

    def test_error_mapping_and_transport_error(self) -> None:
        cases = [
            (404, "not_found", NotFoundError, False),
            (400, "invalid_argument", InvalidArgumentError, False),
            (401, "unauthenticated", UnauthenticatedError, False),
            (403, "permission_denied", PermissionDeniedError, False),
            (409, "conflict", ConflictError, False),
            (409, "snapshot_changes_too_large", ConflictError, False),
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

        dead = ClonaClient(endpoint="http://127.0.0.1:1", timeout_secs=1.0)
        with self.assertRaises(TransportError):
            dead.healthz()

    def test_unanswered_call(self) -> None:
        """A call that times out says which sandbox may be left, or that one may be."""
        named = ". Sandbox sbx_01LATE may still exist: read its status with get_sandbox()"
        started = ". A sandbox may exist: look for it with list_sandboxes()"
        stack = ". Sandboxes of the stack may still exist: look for them with list_sandboxes()"
        cases: tuple[tuple[str, Callable[[ClonaClient], Any], str], ...] = (
            ("exec", lambda client: client.exec_sandbox("sbx_01LATE", "true", timeout_secs=1), named),
            ("screenshot", lambda client: client.screenshot("sbx_01LATE", display=":1"), named),
            ("get", lambda client: client.get_sandbox("sbx_01LATE", include_placement=True), named),
            ("destroy", lambda client: client.destroy_sandbox("sbx_01LATE"), named),
            ("create", lambda client: client.create_sandbox("ubuntu"), started),
            ("restore", lambda client: client.restore_sandbox("snp_01LATE"), started),
            ("fork", lambda client: client.fork_sandbox("sbx_01LATE"), started),
            ("stack fork", lambda client: client.fork_stack("base", "copy"), started),
            ("stack destroy", lambda client: client.destroy_stack("base"), stack),
            ("list", lambda client: client.list_sandboxes(), ""),
            ("stack snapshot", lambda client: client.snapshot_stack("base"), ""),
        )
        # A socket that listens and never answers: the request is sent, then its read times out.
        silent = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(silent.close)
        client = ClonaClient("sk-test-key", endpoint=f"http://127.0.0.1:{silent.getsockname()[1]}", timeout_secs=0.1)
        for label, call, ending in cases:
            with (
                self.subTest(label),
                mock.patch("clona.client.EXEC_HTTP_TIMEOUT_GRACE_SECS", 0),
                self.assertRaises(TransportError) as ctx,
            ):
                call(client)

            self.assertEqual(ctx.exception.message.partition(": timed out")[1:], (": timed out", ending), label)
            self.assertEqual((ctx.exception.code, ctx.exception.retryable), ("transport", True), label)

    def test_cut_answer(self) -> None:
        """An answer cut before its end says which sandbox may be left, whatever its status."""
        cases: tuple[tuple[str, Callable[[], Any], str], ...] = (
            ("create", lambda: self.client.create_sandbox("ubuntu"), ". A sandbox may exist"),
            ("screenshot", lambda: self.client.screenshot("sbx_01CUT"), ". Sandbox sbx_01CUT may still exist"),
        )
        for label, call, hint in cases:
            for status, reported in ((200, None), (503, 503)):
                with self.subTest(label, status=status):
                    self.mock.next_cut_status = status

                    with self.assertRaises(TransportError) as ctx:
                        call()

                    self.assertTrue(ctx.exception.message.startswith("no complete answer from "), ctx.exception.message)
                    self.assertIn(hint, ctx.exception.message)
                    self.assertEqual((ctx.exception.status_code, ctx.exception.retryable), (reported, True))

    def test_unsent_call(self) -> None:
        """A request that never leaves the machine speaks of no sandbox."""
        endpoint = "http://127.0.0.1:1"
        calls: tuple[tuple[str, Callable[[ClonaClient], Any]], ...] = (
            ("create", lambda client: client.create_sandbox("ubuntu")),
            ("screenshot", lambda client: client.screenshot("sbx_01UNSENT")),
        )
        for reason, proxy in (("refused", ""), ("invalid proxy port", "http://127.0.0.1:80a")):
            with mock.patch.dict(os.environ, {"http_proxy": proxy, "no_proxy": ""}):
                client = ClonaClient("sk-test-key", endpoint=endpoint, timeout_secs=1.0)
                for label, call in calls:
                    with self.subTest(label, reason=reason):
                        with self.assertRaises(TransportError) as ctx:
                            call(client)

                        message = ctx.exception.message
                        self.assertTrue(message.startswith(f"request to {endpoint}/v1/sandboxes"), message)
                        self.assertNotIn("may", message)
                        self.assertEqual((ctx.exception.code, ctx.exception.retryable), ("transport", True))

    def test_endpoint_url(self) -> None:
        """The constructor refuses an endpoint no request path can follow, and does not repeat it in the message."""
        refused = (
            ("no scheme", "api.clonahq.com"),
            ("the key", "sk-test-key"),
            ("other scheme", "ftp://api.clonahq.com"),
            ("no host", "https://"),
            ("port not a number", "http://127.0.0.1:80a"),
            ("port too high", "http://127.0.0.1:65536"),
            ("port zero", "http://127.0.0.1:0"),
            ("space", "http://127.0.0.1/a b"),
            ("control character", "http://127.0.0.1/a\x7fb"),
            ("open bracket", "http://[::1"),
            ("invalid IPv6", "http://[:::]"),
            ("IPv4 in brackets", "http://[1.2.3.4]:8080"),
            ("empty label", "http://a..b"),
            ("long label", f"http://{'a' * 64}.com"),
            ("long host", f"http://{'a' * 64}"),
            ("user", "http://user:pass@127.0.0.1"),
            ("query", "http://127.0.0.1?x"),
            ("query after a path", "http://127.0.0.1/?x"),
            ("fragment", "http://127.0.0.1/#x"),
            ("not ASCII", "http://127.0.0.1/\u00e9"),
        )
        for label, endpoint in refused:
            with self.subTest(label):
                with self.assertRaises(InvalidArgumentError) as ctx:
                    ClonaClient("sk-test-key", endpoint=endpoint)

                self.assertEqual(ctx.exception.message, "endpoint must be a URL such as https://api.clonahq.com")
        accepted = (
            "https://api.clonahq.com",
            "HTTP://localhost:65535/",
            "http://my_host.internal.:1",
            "http://[::1]:8080/base/@v1",
            "http://[fe80::1%eth0]",
        )
        for endpoint in accepted:
            with self.subTest(endpoint):
                self.assertEqual(ClonaClient("sk-test-key", endpoint=endpoint).endpoint, endpoint.rstrip("/"))

    def test_error_details(self) -> None:
        """An error has the details object of its envelope, whatever the HTTP status, and an empty one without it."""
        for status, details in ((200, {"field": "size"}), (400, {"field": "size"}), (200, None), (400, None)):
            with self.subTest(status=status, details=details):
                self.mock.next_error = (status, "invalid_argument", "bad size", False)
                self.mock.next_error_details = details

                with self.assertRaises(InvalidArgumentError) as ctx:
                    self.client.list_sandboxes()

                self.assertEqual(ctx.exception.details, {} if details is None else details)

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

    def test_labels_sent_on_restore_and_fork(self) -> None:
        labels = {"run": "42"}
        sandbox_id = "sbx_01HANDLE000000000000000000"
        snapshot_id = "snp_01TESTSNAPSHOT000000000000"
        with self.client.sandbox(image="ubuntu") as handle:
            for label, send in (
                ("restore", lambda **kw: self.client.restore_sandbox(snapshot_id, **kw)),
                ("fork", lambda **kw: self.client.fork_sandbox(sandbox_id, **kw)),
                ("handle fork", handle.fork),
            ):
                with self.subTest(label):
                    send(labels=labels)
                    self.assertEqual(self.mock.requests[-1].body["labels"], labels)
                    send()
                    self.assertNotIn("labels", self.mock.requests[-1].body)

    def test_fork_from_snapshot_in_progress(self) -> None:
        details = {"error_code": "SNAPSHOT_IN_PROGRESS", "snapshot_id": "snp_01SAVE", "requested_at_secs": 1700000000}
        with self.client.sandbox(image="ubuntu") as handle:
            for label, status, send in (
                ("client", 504, lambda **kw: self.client.fork_sandbox("sbx_01HANDLE", **kw)),
                ("handle, error under 200", 200, handle.fork),
            ):
                with self.subTest(label):
                    self.mock.next_error = (status, "timeout", "The snapshot is still being made.", False)
                    self.mock.next_error_details = details
                    with self.assertRaises(TimeoutError) as refused:
                        send()
                    self.assertEqual(refused.exception.details, details)
                    self.assertNotIn("snapshot_id", self.mock.requests[-1].body)
                    send(snapshot_id=refused.exception.details["snapshot_id"])
                    self.assertEqual(self.mock.requests[-1].body["snapshot_id"], "snp_01SAVE")

    def test_get_snapshot_save(self) -> None:
        save = {"snapshot_id": "snp_01SAVE", "sandbox_id": "sbx_01", "requested_at_secs": 1700000000}
        lost = {"state": "failed", "reason": "The host was lost."}
        for extra, error, message, code in (
            ({"state": "saving"}, ConflictError, "The snapshot is still being made.", "SNAPSHOT_IN_PROGRESS"),
            (lost, InternalError, "The host was lost.", "SNAPSHOT_FAILED"),
        ):
            with self.subTest(extra["state"]):
                self.mock.snapshot_save = {**save, **extra}
                with self.assertRaises(error) as refused:
                    self.client.get_snapshot("snp_01SAVE")
                self.assertEqual(refused.exception.message, message)
                self.assertEqual(
                    refused.exception.details,
                    {"error_code": code, "snapshot_id": "snp_01SAVE", "save": {**save, **extra}},
                )

    def test_screenshot_valid_png_save_to_display_handle_and_errors(self) -> None:
        # 1. Direct ClonaClient.screenshot() returns PNG bytes and passes display query param.
        png = self.client.screenshot("sbx_01SCREEN000000000000000000", display=":99")
        self.assertEqual(png, SAMPLE_PNG_BYTES)
        req = self.mock.requests[-1]
        self.assertEqual(req.method, "GET")
        self.assertEqual(req.path, "/v1/sandboxes/sbx_01SCREEN000000000000000000/screenshot")
        self.assertEqual(req.query, {"display": [":99"]})
        self.assertEqual(req.headers.get("accept"), "image/png")
        self.assertEqual(req.headers.get("authorization"), "Bearer sk-test-key")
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

    def test_compute_refusals(self) -> None:
        """A compute change the API refuses is sent as asked and raises the API's own sentence."""
        sandbox_id = "sbx_01TESTSANDBOX0000000000000"
        snapshot_id = "snp_01TESTSNAP0000000000000000"
        cases = [
            (
                "create_auto_resize",
                lambda: self.client.create_sandbox("ubuntu26", size="S", auto_resize={"enabled": True, "max_size": "L-HM"}),
                (400, "invalid_argument", "Auto-resize is not available yet. Choose the size you need when you create the sandbox."),
                InvalidArgumentError,
                {"image": "ubuntu26", "size": "s", "auto_resize": {"enabled": True, "max_size": "l-hm"}},
            ),
            (
                "resize_vcpus",
                lambda: self.client.resize_sandbox(sandbox_id, "M-HC"),
                (409, "conflict", "The number of vCPUs cannot change while the sandbox is running. Nothing was changed."),
                ConflictError,
                {"target_size": "m-hc"},
            ),
            (
                "restore_vcpus",
                lambda: self.client.restore_sandbox(snapshot_id, size="XL"),
                (409, "conflict", "A snapshot cannot be restored with another number of vCPUs. Nothing was created."),
                ConflictError,
                {"snapshot_id": snapshot_id, "size": "xl"},
            ),
        ]
        for label, call, (status_code, code, message), error, body in cases:
            with self.subTest(label=label):
                self.mock.next_error = (status_code, code, message, False)

                with self.assertRaises(error) as ctx:
                    call()

                self.assertEqual(ctx.exception.message, message)
                self.assertEqual(ctx.exception.status_code, status_code)
                self.assertEqual(self.mock.requests[-1].body, body)

    def test_sizes_auto_resize_labels_events_and_policies(self) -> None:
        policy = AutoResizePolicy(enabled=False, max_size="L", sustain_secs=45, cooldown_secs=180)
        labels = {"env": "ci", "team": "platform"}

        with self.client.sandbox(
            image="ubuntu26",
            size="S-HM",
            auto_resize=policy,
            labels=labels,
        ) as handle:
            self.assertEqual(handle.sandbox.size, "s-hm")
            self.assertEqual(handle.sandbox.labels, labels)
            self.assertIsNotNone(handle.sandbox.auto_resize)
            assert handle.sandbox.auto_resize is not None
            self.assertFalse(handle.sandbox.auto_resize.enabled)
            self.assertEqual(handle.sandbox.auto_resize.max_size, "l")

            resized = handle.resize("S", reason="less_memory")
            self.assertEqual(resized.previous_size, "s-hm")
            self.assertEqual(resized.current_size, "s")
            self.assertEqual(resized.vcpus, 2)
            self.assertEqual(resized.memory_mib, 4096)
            self.assertEqual(resized.status, "applied")

        create_req = [r for r in self.mock.requests if r.method == "POST" and r.path == "/v1/sandboxes"][-1]
        self.assertEqual(create_req.body["size"], "s-hm")
        self.assertEqual(create_req.body["labels"], labels)
        self.assertEqual(create_req.body["auto_resize"]["max_size"], "l")
        self.assertEqual(create_req.body["auto_resize"]["sustain_secs"], 45)

        resize_req = [r for r in self.mock.requests if r.method == "POST" and r.path.endswith("/resize")][-1]
        self.assertEqual(resize_req.body, {"target_size": "s", "reason": "less_memory"})

        # Invalid VM size rejected client-side.
        with self.assertRaises(InvalidArgumentError):
            self.client.resize_sandbox("sbx_01TESTSANDBOX0000000000000", "xxl")
        with self.assertRaises(InvalidArgumentError):
            self.client.resize_sandbox("sbx_01TESTSANDBOX0000000000000", "xs")
        with self.assertRaisesRegex(InvalidArgumentError, "auto_resize.max_size"):
            self.client.create_sandbox("ubuntu26", auto_resize={"enabled": False, "max_size": "xxl"})

        # Repeatable label filter on list_sandboxes.
        self.client.list_sandboxes(limit=25, labels={"env": "ci", "team": "platform"})
        list_req = [r for r in self.mock.requests if r.method == "GET" and r.path == "/v1/sandboxes"][-1]
        self.assertEqual(list_req.query["limit"], ["25"])
        self.assertEqual(sorted(list_req.query["label"]), ["env=ci", "team=platform"])

        # Every page of the live list.
        pages = [
            {"sandboxes": [{"sandbox_id": "sbx_1", "status": "running"}], "next_after": "sbx_1"},
            {"sandboxes": [{"sandbox_id": "sbx_2", "status": "failed"}], "next_after": None},
        ]
        with mock.patch.object(self.client, "_envelope_request", side_effect=pages) as request:
            live = self.client.list_sandboxes(live=True, limit=1)
        self.assertEqual([sandbox.sandbox_id for sandbox in live], ["sbx_1", "sbx_2"])
        self.assertEqual(
            [call.args[1] for call in request.call_args_list],
            ["/v1/sandboxes?live=true&limit=1", "/v1/sandboxes?live=true&limit=1&after=sbx_1"],
        )
        with mock.patch.object(self.client, "_envelope_request", side_effect=pages[:1] * 2), self.assertRaises(TransportError):
            self.client.list_sandboxes(live=True)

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

    def test_rule_selector(self) -> None:
        """A network policy and a secret binding name their sandboxes by labels, or ask for all of them."""
        rules: tuple[tuple[str, Callable[..., Any]], ...] = (
            ("a network policy", lambda **target: self.client.create_network_policy("rule", **target)),
            ("a secret binding", lambda **target: self.client.create_secret_binding("rule", "KEY", "value", **target)),
        )
        for rule, create in rules:
            missing = (
                f'{rule} needs a selector: pass selector={{"env": "ci"}} for the sandboxes with that label, '
                "or all_sandboxes=True for every sandbox of the project"
            )
            refused: tuple[tuple[str, dict[str, Any], str], ...] = (
                ("none", {}, missing),
                ("empty", {"selector": {}}, missing),
                ("both", {"selector": {"env": "ci"}, "all_sandboxes": True}, "pass either selector or all_sandboxes=True, not both"),
            )
            for label, target, message in refused:
                with self.subTest(rule, target=label):
                    self.mock.requests.clear()

                    with self.assertRaises(InvalidArgumentError) as ctx:
                        create(**target)

                    self.assertEqual((ctx.exception.message, self.mock.requests), (message, []))
            for label, target, sent in (("labels", {"selector": {"env": "ci"}}, {"env": "ci"}), ("all", {"all_sandboxes": True}, {})):
                with self.subTest(rule, target=label):
                    create(**target)

                    self.assertEqual(self.mock.requests[-1].body["selector"], sent)

    def test_stack_timeouts(self) -> None:
        """A stack's snapshot and fork wait for ``timeout_secs``, else for the client's own."""
        calls: tuple[tuple[str, Callable[..., Any]], ...] = (
            ("snapshot", lambda **kw: self.client.snapshot_stack("checkout-main", **kw)),
            ("fork", lambda **kw: self.client.fork_stack("checkout-main", "checkout-pr-44", **kw)),
            ("forked", lambda **kw: self.client.forked_stack("checkout-main", "checkout-pr-44", **kw)),
        )
        for label, call in calls:
            for options, waited in (({}, 10.0), ({"timeout_secs": 300.0}, 300.0)):
                with (
                    self.subTest(label, **options),
                    mock.patch.object(self.client._opener, "open", wraps=self.client._opener.open) as opened,
                ):
                    call(**options)

                    self.assertEqual(opened.call_args.kwargs["timeout"], waited)
                    self.assertNotIn("timeout_secs", self.mock.requests[-1].body)
            sent = len(self.mock.requests)
            with self.subTest(label, timeout_secs=0), self.assertRaises(InvalidArgumentError):
                call(timeout_secs=0)
            self.assertEqual(len(self.mock.requests), sent, label)

    def test_exec_foreground_timeouts(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        captured_timeouts: list[float | None] = []
        orig_open = self.client._opener.open

        def recording_open(req: Any, *args: Any, timeout: float | None = None, **kwargs: Any) -> Any:
            captured_timeouts.append(timeout)
            return orig_open(req, *args, timeout=timeout, **kwargs)

        self.client._opener.open = recording_open  # type: ignore[method-assign]
        try:
            cases: tuple[tuple[str, int | None, float, dict[str, Any]], ...] = (
                ("default", None, 120.0, {"command": "echo default"}),
                ("min", 1, 61.0, {"command": "echo min", "timeout_secs": 1}),
                ("max", 1800, 1860.0, {"command": "echo max", "timeout_secs": 1800}),
            )
            for label, timeout_secs, expected_http_timeout, expected_body in cases:
                with self.subTest(case=label):
                    res = self.client.exec_sandbox(sbx_id, expected_body["command"], timeout_secs=timeout_secs)
                    self.assertEqual(res.exit_code, 0)
                    self.assertFalse(res.detached)
                    self.assertIsNone(res.pid)
                    self.assertIsNone(res.log_path)
                    self.assertEqual(captured_timeouts[-1], expected_http_timeout)
                    req = [r for r in self.mock.requests if r.method == "POST" and r.path.endswith("/exec")][-1]
                    self.assertEqual(req.body, expected_body)
        finally:
            self.client._opener.open = orig_open  # type: ignore[method-assign]

    def test_exec_result_flags(self) -> None:
        """Each flag of an exec answer sets its own field, and an answer without it leaves the field false."""
        answer = {"sandbox_id": "sbx_a", "exit_code": -1, "stdout": "", "stderr": "", "duration_ms": 1000}
        flags = ("timed_out", "stdout_truncated", "stderr_truncated")
        for present in (None, *flags):
            with self.subTest(present=present):
                result = clona.ExecResult.from_dict(answer | ({present: True} if present else {}))
                self.assertEqual(
                    (result.timed_out, result.stdout_truncated, result.stderr_truncated),
                    tuple(flag == present for flag in flags),
                )

    def test_exec_rejected_arguments(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        cases: tuple[tuple[str, str, str, dict[str, Any]], ...] = (
            ("zero timeout", sbx_id, "echo bad", {"timeout_secs": 0}),
            ("negative timeout", sbx_id, "echo bad", {"timeout_secs": -1}),
            ("over max timeout", sbx_id, "echo bad", {"timeout_secs": 1801}),
            ("bool timeout", sbx_id, "echo bad", {"timeout_secs": True}),
            ("detach with timeout", sbx_id, "echo bad", {"detach": True, "timeout_secs": 60}),
            ("log_file without detach", sbx_id, "echo bad", {"log_file": "/tmp/out.log"}),
            ("empty sandbox_id", "", "echo bad", {}),
            ("blank command", sbx_id, "   ", {}),
        )
        for label, target_sbx, command, kwargs in cases:
            with self.subTest(case=label), self.assertRaises(InvalidArgumentError):
                self.client.exec_sandbox(target_sbx, command, **kwargs)

    def test_exec_log_path_rejected(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        bad_paths: tuple[Any, ...] = (
            "",
            "tmp/relative.log",
            "/tmp/",
            "/tmp//double.log",
            "/tmp/./dot.log",
            "/tmp/../etc/passwd",
            "/tmp/bad\nline.log",
            "/tmp/del\x7f.log",
            "/proc",
            "/sys",
            "/dev",
            "/proc/self/fd/1",
            "/sys/kernel/note",
            "/dev/tty",
            "/" + "a" * 4096,
            123,
        )
        for bad_path in bad_paths:
            with self.subTest(log_file=bad_path), self.assertRaises(InvalidArgumentError):
                self.client.exec_sandbox(sbx_id, "sleep 5", detach=True, log_file=bad_path)

    def test_exec_detach_wire_and_handle(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        captured_timeouts: list[float | None] = []
        orig_open = self.client._opener.open

        def recording_open(req: Any, *args: Any, timeout: float | None = None, **kwargs: Any) -> Any:
            captured_timeouts.append(timeout)
            return orig_open(req, *args, timeout=timeout, **kwargs)

        self.client._opener.open = recording_open  # type: ignore[method-assign]
        try:
            cases: tuple[tuple[str, str | None, str, dict[str, Any]], ...] = (
                (
                    "default log",
                    None,
                    "/dev/null",
                    {"command": "python3 -m http.server 8000", "detach": True},
                ),
                (
                    "explicit log_file",
                    "/tmp/http.log",
                    "/tmp/http.log",
                    {"command": "python3 -m http.server 8000", "detach": True, "log_path": "/tmp/http.log"},
                ),
                (
                    "explicit dev null",
                    "/dev/null",
                    "/dev/null",
                    {"command": "sleep 5", "detach": True, "log_path": "/dev/null"},
                ),
            )
            for label, log_file, expected_log_path, expected_body in cases:
                with self.subTest(case=label):
                    res = self.client.exec_sandbox(
                        sbx_id,
                        expected_body["command"],
                        detach=True,
                        log_file=log_file,
                    )
                    self.assertTrue(res.detached)
                    self.assertEqual(res.pid, 4242)
                    self.assertEqual(res.log_path, expected_log_path)
                    self.assertEqual(captured_timeouts[-1], self.client._timeout_secs)
                    req = [r for r in self.mock.requests if r.method == "POST" and r.path.endswith("/exec")][-1]
                    self.assertEqual(req.body, expected_body)
        finally:
            self.client._opener.open = orig_open  # type: ignore[method-assign]

        with self.client.sandbox(image="ubuntu24") as handle:
            bg = handle.exec("python3 -m http.server 8000", detach=True, log_file="/tmp/srv.log")
            self.assertTrue(bg.detached)
            self.assertEqual(bg.pid, 4242)
            self.assertEqual(bg.log_path, "/tmp/srv.log")

    def test_ps_sort_and_query(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        cases: tuple[tuple[str, str, int | None, list[int], dict[str, list[str]]], ...] = (
            ("default", "pid", None, [1, 42, 99], {}),
            ("pid with limit", "pid", 2, [1, 42], {"max_entries": ["2"]}),
            ("cpu with limit", "cpu", 2, [42, 99], {}),
            ("mem with limit", "mem", 2, [99, 42], {}),
        )
        for label, sort_key, limit, expected_pids, expected_query in cases:
            with self.subTest(case=label):
                res = self.client.ps(sbx_id, sort=sort_key, limit=limit)
                self.assertEqual(res.sandbox_id, sbx_id)
                self.assertEqual(res.total_memory_kib, 1048576)
                self.assertEqual(res.uptime_secs, 360)
                self.assertEqual([p.pid for p in res.processes], expected_pids)
                req = [r for r in self.mock.requests if r.method == "GET" and r.path.endswith("/processes")][-1]
                self.assertEqual(req.query, expected_query)

        with self.client.sandbox(image="ubuntu24") as handle:
            procs = handle.ps(sort="mem", limit=1)
            self.assertEqual([p.pid for p in procs.processes], [99])

    def test_ps_rejected_arguments(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        cases: tuple[tuple[str, str, dict[str, Any]], ...] = (
            ("empty sandbox_id", "", {}),
            ("unknown sort", sbx_id, {"sort": "rss"}),
            ("non-str sort", sbx_id, {"sort": 123}),
            ("zero limit", sbx_id, {"limit": 0}),
            ("negative limit", sbx_id, {"limit": -5}),
            ("over max limit", sbx_id, {"limit": 513}),
            ("bool limit", sbx_id, {"limit": True}),
        )
        for label, target_sbx, kwargs in cases:
            with self.subTest(case=label), self.assertRaises(InvalidArgumentError):
                self.client.ps(target_sbx, **kwargs)

    def test_auto_stop_ttl_wire(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        operations: tuple[tuple[str, str, str, Any], ...] = (
            ("create", "POST", "/v1/sandboxes", lambda **kw: self.client.create_sandbox("ubuntu", **kw)),
            (
                "restore",
                "POST",
                "/v1/sandboxes/restore",
                lambda **kw: self.client.restore_sandbox("snp_01TESTSNAP0000000000000000", **kw),
            ),
            ("fork", "POST", f"/v1/sandboxes/{sbx_id}/fork", lambda **kw: self.client.fork_sandbox(sbx_id, **kw)),
            (
                "resume",
                "POST",
                f"/v1/sandboxes/{sbx_id}/resume",
                lambda **kw: self.client.resume_sandbox(sbx_id, **kw),
            ),
            (
                "stack fork",
                "POST",
                "/v1/stacks/checkout-main/fork",
                lambda **kw: self.client.fork_stack("checkout-main", "checkout-pr-44", **kw),
            ),
            (
                "forked stack",
                "POST",
                "/v1/stacks/checkout-main/fork",
                lambda **kw: self.client.forked_stack("checkout-main", "checkout-pr-44", **kw),
            ),
        )
        settings: tuple[tuple[str, dict[str, Any], dict[str, Any]], ...] = (
            ("omitted", {}, {}),
            ("ttl", {"auto_stop_ttl_secs": 7200}, {"auto_stop_ttl_secs": 7200}),
            ("min", {"auto_stop_ttl_secs": 60}, {"auto_stop_ttl_secs": 60}),
            ("max", {"auto_stop_ttl_secs": 2_592_000}, {"auto_stop_ttl_secs": 2_592_000}),
            ("disabled", {"no_auto_stop": True}, {"auto_stop_ttl_secs": None}),
        )
        for op_label, method, path, call in operations:
            for label, kwargs, expected in settings:
                with self.subTest(operation=op_label, case=label):
                    call(**kwargs)

                    req = self.mock.requests[-1]
                    self.assertEqual((req.method, req.path), (method, path))
                    sent = {k: v for k, v in (req.body or {}).items() if k == "auto_stop_ttl_secs"}
                    self.assertEqual(sent, expected)

    def test_auto_stop_ttl_rejected(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        operations: tuple[tuple[str, Any], ...] = (
            ("create", lambda **kw: self.client.create_sandbox("ubuntu", **kw)),
            ("restore", lambda **kw: self.client.restore_sandbox("snp_01TESTSNAP0000000000000000", **kw)),
            ("fork", lambda **kw: self.client.fork_sandbox(sbx_id, **kw)),
            ("resume", lambda **kw: self.client.resume_sandbox(sbx_id, **kw)),
            ("context manager", lambda **kw: self.client.sandbox("ubuntu", **kw)),
            ("stack fork", lambda **kw: self.client.fork_stack("checkout-main", "checkout-pr-44", **kw)),
        )
        bad: tuple[tuple[str, dict[str, Any]], ...] = (
            ("below min", {"auto_stop_ttl_secs": 59}),
            ("above max", {"auto_stop_ttl_secs": 2_592_001}),
            ("bool", {"auto_stop_ttl_secs": True}),
            ("string", {"auto_stop_ttl_secs": "3600"}),
            ("ttl and disabled", {"auto_stop_ttl_secs": 3600, "no_auto_stop": True}),
        )
        for op_label, call in operations:
            for label, kwargs in bad:
                with self.subTest(operation=op_label, case=label), self.assertRaises(InvalidArgumentError):
                    call(**kwargs)
        self.assertEqual(self.mock.requests, [])

    def test_extend_wire(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        cases: tuple[tuple[str, dict[str, Any], int | None], ...] = (
            ("hours", {"hours": 2}, 7200),
            ("max hours", {"hours": 720}, 2_592_000),
            ("auto_stop_ttl_secs", {"auto_stop_ttl_secs": 600}, 600),
            ("disabled", {"no_auto_stop": True}, None),
        )
        for label, kwargs, expected_ttl in cases:
            with self.subTest(case=label):
                res = self.client.extend_sandbox(sbx_id, **kwargs)

                req = self.mock.requests[-1]
                self.assertEqual((req.method, req.path), ("PATCH", f"/v1/sandboxes/{sbx_id}"))
                self.assertEqual(req.body, {"auto_stop_ttl_secs": expected_ttl})
                self.assertEqual(res.auto_stop_ttl_secs, expected_ttl)
                self.assertEqual(res.auto_stop_remaining_secs, expected_ttl)

    def test_extend_rejected(self) -> None:
        sbx_id = "sbx_01TESTSANDBOX0000000000000"
        cases: tuple[tuple[str, dict[str, Any], str], ...] = (
            ("nothing", {}, "exactly one"),
            ("hours and auto_stop_ttl_secs", {"hours": 1, "auto_stop_ttl_secs": 600}, "exactly one"),
            ("hours and disabled", {"hours": 1, "no_auto_stop": True}, "exactly one"),
            ("zero hours", {"hours": 0}, "hours must be an integer between 1 and 720"),
            ("over max hours", {"hours": 721}, "hours must be an integer between 1 and 720"),
            ("bool hours", {"hours": True}, "hours must be an integer between 1 and 720"),
            ("auto_stop_ttl_secs below min", {"auto_stop_ttl_secs": 59}, "auto_stop_ttl_secs must be"),
        )
        for label, kwargs, message in cases:
            with self.subTest(case=label), self.assertRaisesRegex(InvalidArgumentError, message):
                self.client.extend_sandbox(sbx_id, **kwargs)
        self.assertEqual(self.mock.requests, [])

    def test_stop_resume_extend_handle(self) -> None:
        with self.client.sandbox("ubuntu", auto_stop_ttl_secs=1800) as handle:
            self.assertEqual(handle.sandbox.auto_stop_ttl_secs, 1800)
            self.assertEqual(handle.sandbox.auto_stop_at_secs, 1_700_001_800)
            self.assertEqual(handle.sandbox.auto_stop_remaining_secs, 1800)

            stopped = handle.stop()
            resumed = handle.resume(auto_stop_ttl_secs=7200)
            extended = handle.extend(hours=1)
            handle.extend(auto_stop_ttl_secs=900)
            handle.extend(no_auto_stop=True)
            handle.resume(no_auto_stop=True)
            handle.fork(no_auto_stop=True)

        sbx_id = handle.sandbox_id
        self.assertEqual(
            [(r.method, r.path) for r in self.mock.requests],
            [
                ("POST", "/v1/sandboxes"),
                ("POST", f"/v1/sandboxes/{sbx_id}/stop"),
                ("POST", f"/v1/sandboxes/{sbx_id}/resume"),
                ("PATCH", f"/v1/sandboxes/{sbx_id}"),
                ("PATCH", f"/v1/sandboxes/{sbx_id}"),
                ("PATCH", f"/v1/sandboxes/{sbx_id}"),
                ("POST", f"/v1/sandboxes/{sbx_id}/resume"),
                ("POST", f"/v1/sandboxes/{sbx_id}/fork"),
                ("DELETE", f"/v1/sandboxes/{sbx_id}"),
            ],
        )
        self.assertEqual(
            [r.body for r in self.mock.requests[1:8]],
            [
                {},
                {"auto_stop_ttl_secs": 7200},
                {"auto_stop_ttl_secs": 3600},
                {"auto_stop_ttl_secs": 900},
                {"auto_stop_ttl_secs": None},
                {"auto_stop_ttl_secs": None},
                {"auto_stop_ttl_secs": None},
            ],
        )
        self.assertEqual(
            (stopped.sandbox_id, stopped.status, stopped.stop_snapshot_id, stopped.auto_stop_ttl_secs),
            (sbx_id, "suspended", "snp_01STOPSNAP0000000000000000", 3600),
        )
        self.assertEqual(
            (
                resumed.status,
                resumed.paused,
                resumed.host_id,
                resumed.stop_snapshot_id,
                resumed.auto_stop_ttl_secs,
                resumed.auto_stop_at_secs,
                resumed.auto_stop_remaining_secs,
            ),
            ("running", False, "hst_worker1", "snp_01STOPSNAP0000000000000000", 3600, 1_700_003_600, 3600),
        )
        self.assertEqual(
            (extended.status, extended.auto_stop_ttl_secs, extended.auto_stop_at_secs, extended.expires_at_secs),
            ("running", 3600, 1_700_003_600, 1_702_592_000),
        )

    def test_lifecycle_rejects_empty_sandbox_id(self) -> None:
        operations: tuple[tuple[str, Any], ...] = (
            ("stop", lambda sbx: self.client.stop_sandbox(sbx)),
            ("resume", lambda sbx: self.client.resume_sandbox(sbx)),
            ("extend", lambda sbx: self.client.extend_sandbox(sbx, hours=1)),
        )
        for label, call in operations:
            for sbx_id in ("", "  "):
                with self.subTest(operation=label, sandbox_id=sbx_id), self.assertRaises(InvalidArgumentError):
                    call(sbx_id)
        self.assertEqual(self.mock.requests, [])

    def test_sandbox_auto_stop_fields(self) -> None:
        sandbox = clona.Sandbox.from_dict(
            {
                "sandbox_id": "sbx_01TESTSANDBOX0000000000000",
                "status": "suspended",
                "auto_stop_ttl_secs": 3600,
                "stop_snapshot_id": "snp_01STOPSNAP0000000000000000",
            }
        )

        self.assertEqual(
            (sandbox.auto_stop_ttl_secs, sandbox.auto_stop_at_secs, sandbox.stop_snapshot_id),
            (3600, None, "snp_01STOPSNAP0000000000000000"),
        )

    def test_cpu_features(self) -> None:
        created = self.client.create_sandbox("ubuntu24", cpu_features=["avx512", "amx"])
        self.assertEqual(self.mock.requests[-1].body["cpu_features"], ["avx512", "amx"])
        self.assertEqual(created.cpu_features, ("amx", "avx512"))

        with self.client.sandbox("ubuntu24", cpu_features=("sve2",)) as handle:
            self.assertEqual(self.mock.requests[-1].body["cpu_features"], ["sve2"])
            self.assertEqual(handle.cpu_features, ("sve2",))

        self.assertEqual(self.client.create_sandbox("ubuntu24").cpu_features, ())
        self.assertNotIn("cpu_features", self.mock.requests[-1].body)

        self.client.create_sandbox("ubuntu24", cpu_features=UserList(["aes"]))
        self.assertEqual(self.mock.requests[-1].body["cpu_features"], ["aes"])

        wire = {"sandbox_id": "sbx_01", "status": "running"}
        for malformed in ("avx512", [512], {"avx512": True}):
            with self.subTest(malformed=malformed), self.assertRaises(TransportError):
                Sandbox.from_dict({**wire, "cpu_features": malformed})

        sent = len(self.mock.requests)
        for refused in ("avx512", b"avx512", [512], {"avx512": True}):
            with self.subTest(refused=refused), self.assertRaises(InvalidArgumentError):
                self.client.create_sandbox("ubuntu24", cpu_features=refused)
        self.assertEqual(len(self.mock.requests), sent)

    def test_arch_wire_serialization(self) -> None:
        """Canonical and alias CPU architectures serialize to canonical wire tokens on create, list, and register."""
        arch_rows: tuple[tuple[str, Any, str], ...] = (
            ("x86_64", "x86_64", "x86_64"),
            ("amd64", "amd64", "x86_64"),
            ("aarch64", "aarch64", "aarch64"),
            ("arm64", "arm64", "aarch64"),
            ("uppercase_arm64", " ARM64 ", "aarch64"),
        )

        for label, raw_arch, canonical in arch_rows:
            with self.subTest(case=label):
                created = self.client.create_sandbox("ubuntu24", arch=raw_arch)
                create_req = self.mock.requests[-1]
                self.assertEqual((create_req.method, create_req.path), ("POST", "/v1/sandboxes"))
                self.assertEqual(create_req.body["arch"], canonical)
                self.assertEqual(created.arch, canonical)

                with self.client.sandbox("ubuntu24", arch=raw_arch) as handle:
                    self.assertEqual(handle.arch, canonical)
                    handle_req = self.mock.requests[-1]
                    self.assertEqual(handle_req.body["arch"], canonical)

                self.client.list_sandboxes(limit=10, labels={"env": "ci"}, arch=raw_arch)
                sbx_list_req = self.mock.requests[-1]
                self.assertEqual((sbx_list_req.method, sbx_list_req.path), ("GET", "/v1/sandboxes"))
                self.assertEqual(sbx_list_req.query["arch"], [canonical])
                self.assertEqual(sbx_list_req.query["limit"], ["10"])
                self.assertEqual(sbx_list_req.query["label"], ["env=ci"])

                self.client.list_snapshots(limit=5, arch=raw_arch)
                snap_list_req = self.mock.requests[-1]
                self.assertEqual((snap_list_req.method, snap_list_req.path), ("GET", "/v1/snapshots"))
                self.assertEqual(snap_list_req.query, {"limit": ["5"], "arch": [canonical]})

                self.client.list_images(limit=20, arch=raw_arch)
                img_list_req = self.mock.requests[-1]
                self.assertEqual((img_list_req.method, img_list_req.path), ("GET", "/v1/images"))
                self.assertEqual(img_list_req.query, {"limit": ["20"], "arch": [canonical]})

                registered = self.client.register_image(
                    "ubuntu24-custom",
                    "/opt/clona/Image",
                    "/opt/clona/rootfs.ext4",
                    arch=raw_arch,
                )
                reg_req = self.mock.requests[-1]
                self.assertEqual((reg_req.method, reg_req.path), ("POST", "/v1/images"))
                self.assertEqual(reg_req.body["arch"], canonical)
                self.assertEqual(registered.arch, canonical)

    def test_arch_omitted(self) -> None:
        """Omitting arch sends no arch key in request bodies and no arch query parameter."""
        created = self.client.create_sandbox("ubuntu24")
        self.assertIsNone(created.arch)
        self.assertNotIn("arch", self.mock.requests[-1].body)

        with self.client.sandbox("ubuntu24") as handle:
            self.assertIsNone(handle.arch)
            self.assertNotIn("arch", self.mock.requests[-1].body)

        self.client.list_sandboxes()
        self.assertNotIn("arch", self.mock.requests[-1].query)

        self.client.list_snapshots()
        self.assertNotIn("arch", self.mock.requests[-1].query)

        self.client.list_images()
        self.assertNotIn("arch", self.mock.requests[-1].query)

        registered = self.client.register_image("ubuntu24-plain", "/k", "/r")
        self.assertIsNone(registered.arch)
        self.assertNotIn("arch", self.mock.requests[-1].body)

    def test_arch_rejected(self) -> None:
        """Empty, unknown, or non-string arch values fail client-side validation without sending HTTP requests."""
        operations: tuple[tuple[str, Any], ...] = (
            ("create_sandbox", lambda value: self.client.create_sandbox("ubuntu24", arch=value)),
            ("sandbox", lambda value: self.client.sandbox("ubuntu24", arch=value)),
            ("list_sandboxes", lambda value: self.client.list_sandboxes(arch=value)),
            ("list_snapshots", lambda value: self.client.list_snapshots(arch=value)),
            ("list_images", lambda value: self.client.list_images(arch=value)),
            (
                "register_image",
                lambda value: self.client.register_image("custom", "/k", "/r", arch=value),
            ),
        )
        bad_values: tuple[tuple[str, Any], ...] = (
            ("empty", ""),
            ("whitespace", "   "),
            ("riscv64", "riscv64"),
            ("i386", "i386"),
            ("int", 123),
            ("bool", True),
        )

        for op_name, call in operations:
            for val_label, bad_value in bad_values:
                with self.subTest(operation=op_name, value=val_label), self.assertRaises(InvalidArgumentError):
                    call(bad_value)

        self.assertEqual(self.mock.requests, [])

    def test_arch_model_parsing(self) -> None:
        """Sandbox, Snapshot, and Image parse arch when present, default to None when absent, and reject non-strings."""
        sbx_with = clona.Sandbox.from_dict(
            {
                "sandbox_id": "sbx_01ARM000000000000000000000",
                "status": "running",
                "arch": "aarch64",
            }
        )
        sbx_without = clona.Sandbox.from_dict(
            {
                "sandbox_id": "sbx_01OLD000000000000000000000",
                "status": "running",
            }
        )
        snap_with = clona.Snapshot.from_dict(
            {
                "snapshot_id": "snp_01ARM000000000000000000000",
                "source_sandbox_id": "sbx_01ARM000000000000000000000",
                "created_at_secs": 1_700_000_000,
                "arch": "aarch64",
            }
        )
        snap_without = clona.Snapshot.from_dict(
            {
                "snapshot_id": "snp_01OLD000000000000000000000",
                "sandbox_id": "sbx_01OLD000000000000000000000",
                "created_at_secs": 1_700_000_000,
            }
        )
        img_with = clona.Image.from_dict(
            {
                "name": "ubuntu24",
                "kernel_path": "/opt/clona/Image",
                "rootfs_path": "/opt/clona/ubuntu24.ext4",
                "created_at_secs": 1_700_000_000,
                "arch": "x86_64",
            }
        )
        img_without = clona.Image.from_dict(
            {
                "name": "ubuntu24",
                "kernel_path": "/opt/clona/kernel",
                "rootfs_path": "/opt/clona/ubuntu24.ext4",
                "created_at_secs": 1_700_000_000,
            }
        )

        self.assertEqual((sbx_with.arch, sbx_without.arch), ("aarch64", None))
        self.assertEqual((snap_with.arch, snap_without.arch), ("aarch64", None))
        self.assertEqual((img_with.arch, img_without.arch), ("x86_64", None))

        bad_payloads: tuple[tuple[str, Any, dict[str, Any]], ...] = (
            (
                "sandbox",
                clona.Sandbox.from_dict,
                {"sandbox_id": "sbx_01", "status": "running", "arch": 64},
            ),
            (
                "snapshot",
                clona.Snapshot.from_dict,
                {"snapshot_id": "snp_01", "source_sandbox_id": "sbx_01", "created_at_secs": 1, "arch": 64},
            ),
            (
                "image",
                clona.Image.from_dict,
                {"name": "u", "kernel_path": "/k", "rootfs_path": "/r", "created_at_secs": 1, "arch": 64},
            ),
        )
        for model_name, parser, payload in bad_payloads:
            with self.subTest(model=model_name), self.assertRaises(TransportError):
                parser(payload)

    def test_arch_error_mapping(self) -> None:
        """Cross-arch snapshot conflict (409) maps to ConflictError and missing arch capacity (503) maps to UnavailableError."""
        self.mock.next_error = (409, "conflict", "snapshot architecture x86_64 does not match aarch64", False)

        with self.assertRaises(ConflictError) as conflict_ctx:
            self.client.create_sandbox(
                "ubuntu24",
                arch="arm64",
                from_snapshot="snp_01X86SNAP0000000000000000",
            )

        self.assertEqual(conflict_ctx.exception.code, "conflict")
        self.assertEqual(conflict_ctx.exception.status_code, 409)
        self.assertFalse(conflict_ctx.exception.retryable)

        self.mock.next_error = (503, "unavailable", "no eligible host available for aarch64", True)

        with self.assertRaises(UnavailableError) as unavailable_ctx:
            self.client.create_sandbox("ubuntu24", arch="aarch64")

        self.assertEqual(unavailable_ctx.exception.code, "unavailable")
        self.assertEqual(unavailable_ctx.exception.status_code, 503)
        self.assertTrue(unavailable_ctx.exception.retryable)


if __name__ == "__main__":
    unittest.main()
