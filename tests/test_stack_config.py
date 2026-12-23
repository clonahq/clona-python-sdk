"""Unit tests for declarative clona.toml stack templates and stack_up/stack_from_toml."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

from clona import (  # noqa: E402
    TENANT_HEADER,
    ClonaClient,
    ClonaError,
    InvalidArgumentError,
    load_stack_config,
    parse_stack_config,
)

# The folder of the starter templates to read: this repository holds none.
TEMPLATES_VARIABLE = "CLONA_STACK_TEMPLATES"
STARTER_TEMPLATES = {"clona-stack-app.toml.tmpl", "clona-stack-compose.toml.tmpl", "clona-stack-k8s.toml.tmpl"}

SAMPLE_STACK_TOML = """
[sandbox]
image = "ubuntu"

[stack]
name = "app-dev"
image = "ci-runner"
vcpus = 2
memory_mib = 1024

[stack.hosts]
"registry.local" = "10.1.0.9"

[stack.env]
APP_ENV = "staging"
STACK_NAME = "${stack}"

[services.db]
image = "postgres-16"
vcpus = 2
memory_mib = 2048
command = "pg_isready"

[services.cache]
snapshot = "snp_01WARMCACHE0000000000000"

[services.api]
depends_on = ["db", "cache"]
command = "systemctl is-active api"

[services.api.hosts]
"app.local" = "127.0.0.1"

[services.api.env]
DATABASE_URL = "postgres://app@${dns.db}:5432/app"
CACHE_URL = "redis://${dns.cache}:6379"
APP_ENV = "api-override"

[services.worker]
depends_on = ["api"]
replicas = 2

[services.worker.env]
API_ENDPOINT = "http://${dns.api}:8080"
"""


class _MockStackControlServer:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.created: list[dict[str, Any]] = []
        self.execs: list[tuple[str, str]] = []
        self.destroyed_stacks: list[str] = []
        self.requested_paths: list[str] = []
        self.fail_exec_substr: str | None = None
        self._counter = 0
        self._sandboxes: dict[str, dict[str, Any]] = {}
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def _read_json(self) -> Any:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b""
                return json.loads(raw.decode("utf-8")) if raw else None

            def _send_envelope(self, status_code: int, data: dict[str, Any]) -> None:
                payload = json.dumps({"version": 1, "status": "ok", "data": data}).encode("utf-8")
                self.send_response(status_code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_POST(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                path = parsed.path
                body = self._read_json()
                tenant = self.headers.get(TENANT_HEADER, "ten_owner")

                with parent.lock:
                    parent.requested_paths.append(path)

                if path == "/v1/sandboxes":
                    with parent.lock:
                        parent._counter += 1
                        sbx_id = f"sbx_01STACK{parent._counter:020d}"
                        env_map = json.loads(body["env_json"]) if body.get("env_json") else {}
                        parent.created.append(
                            {
                                "sandbox_id": sbx_id,
                                "body": body,
                                "env": env_map,
                            }
                        )
                        # First service returns "restoring" once to verify polling until "running".
                        initial_status = "restoring" if env_map.get("CLONA_SERVICE") == "db" else "running"
                        parent._sandboxes[sbx_id] = {
                            "sandbox_id": sbx_id,
                            "tenant_id": tenant,
                            "status": initial_status,
                            "polls": 0,
                        }
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": sbx_id,
                            "tenant_id": tenant,
                            "status": initial_status,
                        },
                    )
                    return

                if path.startswith("/v1/sandboxes/") and path.endswith("/exec"):
                    sbx_id = path.split("/")[3]
                    cmd = str(body.get("command", ""))
                    with parent.lock:
                        parent.execs.append((sbx_id, cmd))
                        should_fail = (
                            parent.fail_exec_substr is not None
                            and parent.fail_exec_substr in cmd
                        )
                    self._send_envelope(
                        200,
                        {
                            "sandbox_id": sbx_id,
                            "exit_code": 1 if should_fail else 0,
                            "stdout": "" if should_fail else f"ran:{cmd}",
                            "stderr": "boom" if should_fail else "",
                            "duration_ms": 5,
                        },
                    )
                    return

                self.send_error(404)

            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                path = parsed.path
                with parent.lock:
                    parent.requested_paths.append(path)
                if path.startswith("/v1/sandboxes/"):
                    sbx_id = path.split("/")[3]
                    with parent.lock:
                        rec = parent._sandboxes[sbx_id]
                        rec["polls"] += 1
                        rec["status"] = "running"
                        payload = {
                            "sandbox_id": rec["sandbox_id"],
                            "tenant_id": rec["tenant_id"],
                            "status": rec["status"],
                        }
                    self._send_envelope(200, payload)
                    return
                self.send_error(404)

            def do_DELETE(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                path = parsed.path
                with parent.lock:
                    parent.requested_paths.append(path)
                if path.startswith("/v1/stacks/"):
                    stack_name = path.split("/")[3]
                    with parent.lock:
                        parent.destroyed_stacks.append(stack_name)
                        ids = list(parent._sandboxes.keys())
                    self._send_envelope(
                        200,
                        {
                            "stack": stack_name,
                            "destroyed_sandbox_ids": ids,
                        },
                    )
                    return
                self.send_error(404)

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def endpoint(self) -> str:
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2.0)


class StackConfigUnitTests(unittest.TestCase):
    def test_parses_waves_replicas_inheritance_and_interpolation(self) -> None:
        cfg = parse_stack_config(SAMPLE_STACK_TOML)
        self.assertEqual(
            cfg.topological_waves(),
            (("cache", "db"), ("api",), ("worker",)),
        )

        plan = cfg.resolve(stack_name="pr-99")
        self.assertEqual(plan.stack_name, "pr-99")
        self.assertEqual(
            [[s.name for s in wave] for wave in plan.waves],
            [["cache", "db"], ["api"], ["worker-1", "worker-2"]],
        )

        by_name = {s.name: s for s in plan.services}
        self.assertEqual(by_name["db"].image, "postgres-16")
        self.assertEqual(by_name["db"].memory_mib, 2048)
        self.assertEqual(by_name["db"].vcpus, 2)
        self.assertEqual(by_name["db"].hosts, {"registry.local": "10.1.0.9"})

        self.assertEqual(by_name["cache"].image, "ci-runner")
        self.assertEqual(by_name["cache"].snapshot, "snp_01WARMCACHE0000000000000")

        self.assertEqual(
            by_name["api"].hosts,
            {"registry.local": "10.1.0.9", "app.local": "127.0.0.1"},
        )
        self.assertEqual(
            by_name["api"].env["DATABASE_URL"],
            "postgres://app@db.pr-99.internal:5432/app",
        )
        self.assertEqual(
            by_name["api"].env["CACHE_URL"],
            "redis://cache.pr-99.internal:6379",
        )
        self.assertEqual(by_name["api"].env["APP_ENV"], "api-override")
        self.assertEqual(by_name["api"].env["STACK_NAME"], "pr-99")

        self.assertEqual(by_name["worker-1"].dns_host, "worker-1.pr-99.internal")
        self.assertEqual(by_name["worker-2"].dns_host, "worker-2.pr-99.internal")
        self.assertEqual(
            by_name["worker-2"].env["API_ENDPOINT"],
            "http://api.pr-99.internal:8080",
        )

    def test_rejects_cycles_unknown_dependencies_and_bad_hosts(self) -> None:
        cyclic = """
[stack]
name = "bad-cycle"

[services.a]
depends_on = ["b"]

[services.b]
depends_on = ["a"]
"""
        with self.assertRaises(InvalidArgumentError) as ctx:
            parse_stack_config(cyclic)
        self.assertIn("cycle", str(ctx.exception).lower())

        unknown_dep = """
[stack]
name = "bad-dep"

[services.api]
depends_on = ["ghost"]
"""
        with self.assertRaises(InvalidArgumentError):
            parse_stack_config(unknown_dep)

        unknown_dns = """
[stack]
name = "bad-dns"

[services.api]
env = { TARGET = "http://${dns.missing}:8080" }
"""
        with self.assertRaises(InvalidArgumentError):
            parse_stack_config(unknown_dns)

        bad_replicas = """
[stack]
name = "bad-rep"

[services.worker]
replicas = 17
"""
        with self.assertRaises(InvalidArgumentError):
            parse_stack_config(bad_replicas)

        bad_host_ip = """
[stack]
name = "bad-host"

[stack.hosts]
"app.local" = "not-an-ip"

[services.api]
"""
        with self.assertRaises(InvalidArgumentError):
            parse_stack_config(bad_host_ip)

        with self.assertRaises(InvalidArgumentError):
            load_stack_config("/nonexistent/clona.toml")

    def test_command_interpolation(self) -> None:
        """The stack's name and a service's DNS name replace their placeholders in the command of each replica."""
        raw = """
[stack]
name = "k8s-dev"

[services.control-plane]
image = "ci-runner"

[services.worker]
depends_on = ["control-plane"]
replicas = 2
command = "echo 'joined https://${dns.control-plane}:6443 in ${stack}'"
"""
        plan = parse_stack_config(raw).resolve(stack_name="pr-77")
        by_name = {s.name: s for s in plan.services}
        self.assertEqual(
            by_name["worker-1"].command,
            "echo 'joined https://control-plane.pr-77.internal:6443 in pr-77'",
        )
        self.assertEqual(
            by_name["worker-2"].command,
            "echo 'joined https://control-plane.pr-77.internal:6443 in pr-77'",
        )

    @unittest.skipUnless(TEMPLATES_VARIABLE in os.environ, f"{TEMPLATES_VARIABLE} is not set: no starter template to read")
    def test_starter_templates(self) -> None:
        """Each starter stack template resolves, with no placeholder left in a command."""
        templates = {path.name: path for path in Path(os.environ[TEMPLATES_VARIABLE]).glob("clona-stack-*.toml.tmpl")}
        self.assertEqual(STARTER_TEMPLATES - templates.keys(), set())

        for name, path in sorted(templates.items()):
            with self.subTest(template=name):
                resolved = parse_stack_config(path.read_text(encoding="utf-8")).resolve(stack_name="demo")

                self.assertEqual(resolved.stack_name, "demo")
                for service in resolved.services:
                    self.assertNotIn("${dns.", service.command or "")
                    self.assertNotIn("${stack}", service.command or "")

    def test_stack_from_toml_boots_in_waves_runs_commands_and_destroys_on_exit(self) -> None:
        server = _MockStackControlServer()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                cfg_path = Path(tmpdir) / "clona.toml"
                cfg_path.write_text(SAMPLE_STACK_TOML, encoding="utf-8")

                client = ClonaClient(server.endpoint, tenant="ten_acme")
                with client.stack_from_toml(
                    cfg_path,
                    name="ci-run-7",
                    poll_interval_secs=0.01,
                ) as stack:
                    self.assertEqual(stack.stack, "ci-run-7")
                    self.assertEqual(stack.service_host("db"), "db.ci-run-7.internal")
                    self.assertEqual(len(stack.services), 5)

                    res = stack.exec("api", "pytest -q")
                    self.assertEqual(res.exit_code, 0)
                    self.assertEqual(res.stdout, "ran:pytest -q")

                # Context manager destroyed the stack automatically on exit.
                self.assertEqual(server.destroyed_stacks, ["ci-run-7"])

                # Verify wave ordering: db & cache created before api; api created before worker-*.
                svc_order = [rec["env"]["CLONA_SERVICE"] for rec in server.created]
                self.assertEqual(set(svc_order[:2]), {"db", "cache"})
                self.assertEqual(svc_order[2], "api")
                self.assertEqual(set(svc_order[3:]), {"worker-1", "worker-2"})

                # Verify extra_hosts and startup commands forwarded.
                api_rec = next(r for r in server.created if r["env"]["CLONA_SERVICE"] == "api")
                self.assertEqual(
                    api_rec["body"]["extra_hosts"],
                    {"registry.local": "10.1.0.9", "app.local": "127.0.0.1"},
                )
                self.assertEqual(api_rec["env"]["CLONA_STACK"], "ci-run-7")
                cmds = [cmd for _, cmd in server.execs]
                self.assertIn("pg_isready", cmds)
                self.assertIn("systemctl is-active api", cmds)
                self.assertIn("pytest -q", cmds)

                # Customer-only API boundary: zero /v1/admin or /v1/internal paths.
                for path in server.requested_paths:
                    self.assertFalse(path.startswith("/v1/admin"))
                    self.assertFalse(path.startswith("/v1/internal"))
        finally:
            server.close()

    def test_stack_up_rolls_back_on_startup_command_failure(self) -> None:
        server = _MockStackControlServer()
        server.fail_exec_substr = "systemctl is-active api"
        try:
            cfg = parse_stack_config(SAMPLE_STACK_TOML)
            client = ClonaClient(server.endpoint, tenant="ten_acme")
            with self.assertRaises(ClonaError) as ctx:
                client.stack_up(cfg, name="broken-stack", poll_interval_secs=0.01)
            self.assertEqual(ctx.exception.code, "startup_failed")
            self.assertEqual(server.destroyed_stacks, ["broken-stack"])
        finally:
            server.close()


if __name__ == "__main__":
    unittest.main()
