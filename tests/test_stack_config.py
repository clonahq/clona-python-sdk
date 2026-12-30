"""Unit tests for declarative clona.toml stack templates and stack_up/stack_from_toml."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import Future, ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from unittest import mock
from urllib.parse import parse_qs, urlparse

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

from clona import (  # noqa: E402
    ClonaClient,
    ClonaError,
    CommandFailedError,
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
size = "s"

[stack.hosts]
"registry.local" = "10.1.0.9"

[stack.env]
APP_ENV = "staging"
STACK_NAME = "${stack}"

[services.db]
image = "postgres-16"
size = "s-hm"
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
        self.destroyed_sandboxes: list[str] = []
        self.held_services: set[str] = set()
        self.requested_paths: list[str] = []
        self.fail_exec_substr: str | None = None
        self.interrupted_step: str | None = None
        self.interrupted = False
        self.lost_service: str | None = None
        # What the reads of a sandbox answer first: a status, or the status code of an error.
        self.reads: list[str | int] = []
        self.cut_status: int | None = None
        # The status, code and details of an error: that of a held service, and of the lost one in place of a cut.
        self.held_error: tuple[int, str, dict[str, Any] | None] = (409, "conflict", None)
        self.lost_error: tuple[int, str, dict[str, Any] | None] | None = None
        # The number of destroys that fail first, and their error.
        self.failed_destroys = 0
        self.destroy_error: tuple[int, str, dict[str, Any] | None] = (503, "unavailable", None)
        self.create_received = threading.Event()
        self.creates_released = threading.Event()
        self.sandbox_destroyed = threading.Event()
        self._counter = 0
        self._sandboxes: dict[str, dict[str, Any]] = {}
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def _interrupt(self, step: str) -> bool:
                """Sends one SIGINT to the thread of the test, the first time a request reaches its step."""
                if parent.interrupted_step != step:
                    return False
                with parent.lock:
                    is_first, parent.interrupted = not parent.interrupted, True
                if is_first:
                    signal.pthread_kill(threading.main_thread().ident, signal.SIGINT)
                return True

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

            def _lose_answer(self) -> None:
                if parent.lost_error is not None:
                    self._send_error(*parent.lost_error)
                    return
                if parent.cut_status is None:
                    self.send_error(502)
                    return
                self.send_response(parent.cut_status)
                self.send_header("Content-Length", "100")
                self.end_headers()
                self.wfile.write(b"{")

            def _send_error(self, status: int, code: str, details: dict[str, Any] | None) -> None:
                error: dict[str, Any] = {"code": code, "message": f"the mock answers {code}", "retryable": False}
                if details is not None:
                    error["details"] = details
                payload = json.dumps({"version": 1, "status": "error", "error": error}).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def do_POST(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                path = parsed.path
                body = self._read_json()
                tenant = "ten_owner"

                with parent.lock:
                    parent.requested_paths.append(path)

                if path == "/v1/sandboxes":
                    with parent.lock:
                        env_map = json.loads(body["env_json"]) if body.get("env_json") else {}
                        held = env_map.get("CLONA_SERVICE") in parent.held_services
                    if held:
                        self._send_error(*parent.held_error)
                        return
                    if self._interrupt("receive"):
                        parent.creates_released.wait(10)
                    with parent.lock:
                        parent._counter += 1
                        sbx_id = f"sbx_01STACK{parent._counter:020d}"
                        parent.created.append(
                            {
                                "sandbox_id": sbx_id,
                                "body": body,
                                "env": env_map,
                            }
                        )
                        # First service returns "restoring" once to verify polling until "running".
                        restoring = env_map.get("CLONA_SERVICE") == "db" or parent.interrupted_step == "poll"
                        initial_status = "restoring" if restoring else "running"
                        parent._sandboxes[sbx_id] = {
                            "sandbox_id": sbx_id,
                            "tenant_id": tenant,
                            "status": initial_status,
                            "polls": 0,
                        }
                    parent.create_received.set()
                    if self._interrupt("create"):
                        parent.creates_released.wait(10)
                    if env_map.get("CLONA_SERVICE") == parent.lost_service:
                        self._lose_answer()
                        return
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
                    if self._interrupt("exec"):
                        parent.sandbox_destroyed.wait(10)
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

            def _send_live_page(self, query: dict[str, list[str]]) -> None:
                """A page of two at most, whatever the limit, so that a boot of more has several."""
                key, _, value = query["label"][0].partition("=")
                after = query.get("after", [""])[0]
                with parent.lock:
                    rows = [
                        {"sandbox_id": row["sandbox_id"], "tenant_id": "ten_owner", "status": "running"}
                        for row in parent.created
                        if row["body"].get("labels", {}).get(key) == value
                        and row["sandbox_id"] > after
                        and row["sandbox_id"] not in parent.destroyed_sandboxes
                    ]
                page: dict[str, Any] = {"sandboxes": rows[:2]}
                if len(rows) > 2:
                    page["next_after"] = rows[1]["sandbox_id"]
                self._send_envelope(200, page)

            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                path = parsed.path
                with parent.lock:
                    parent.requested_paths.append(path)
                if path == "/v1/sandboxes":
                    self._send_live_page(parse_qs(parsed.query))
                    return
                if path.startswith("/v1/sandboxes/"):
                    sbx_id = path.split("/")[3]
                    interrupted = self._interrupt("poll")
                    with parent.lock:
                        read = parent.reads.pop(0) if parent.reads else "running"
                    if isinstance(read, int):
                        self._send_error(read, "unavailable", None)
                        return
                    with parent.lock:
                        rec = parent._sandboxes[sbx_id]
                        rec["polls"] += 1
                        rec["status"] = "restoring" if interrupted else read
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
                if path.startswith("/v1/sandboxes/"):
                    sbx_id = path.split("/")[3]
                    with parent.lock:
                        is_failed = parent.failed_destroys > 0
                        if is_failed:
                            parent.failed_destroys -= 1
                        else:
                            parent.destroyed_sandboxes.append(sbx_id)
                    if is_failed:
                        self._send_error(*parent.destroy_error)
                        return
                    parent.sandbox_destroyed.set()
                    self._send_envelope(200, {"sandbox_id": sbx_id, "destroyed": True})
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
    def setUp(self) -> None:
        # A run started with SIGINT ignored, as a script's background job is, has no handler that raises.
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))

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
        self.assertEqual(by_name["db"].size, "s-hm")
        self.assertEqual(by_name["db"].hosts, {"registry.local": "10.1.0.9"})
        self.assertEqual(by_name["cache"].size, "s")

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

                client = ClonaClient("sk-test-key", endpoint=server.endpoint)
                with client.stack_from_toml(
                    cfg_path,
                    name="ci-run-7",
                    poll_interval_secs=0.01,
                    no_auto_stop=True,
                ) as stack:
                    self.assertEqual(stack.stack, "ci-run-7")
                    self.assertEqual(stack.service_host("db"), "db.ci-run-7.internal")
                    self.assertEqual(len(stack.services), 5)

                    res = stack.exec("api", "pytest -q")
                    self.assertEqual(res.exit_code, 0)
                    self.assertEqual(res.stdout, "ran:pytest -q")
                    server.fail_exec_substr = "make test"
                    with self.assertRaises(CommandFailedError):
                        stack.exec("api", "make test", check=True)

                # Context manager destroyed the stack automatically on exit.
                self.assertEqual(server.destroyed_stacks, ["ci-run-7"])

                # Verify wave ordering: db & cache created before api; api created before worker-*.
                svc_order = [rec["env"]["CLONA_SERVICE"] for rec in server.created]
                self.assertEqual(set(svc_order[:2]), {"db", "cache"})
                self.assertEqual(svc_order[2], "api")
                self.assertEqual(set(svc_order[3:]), {"worker-1", "worker-2"})

                self.assertEqual([rec["body"].get("auto_stop_ttl_secs", "") for rec in server.created], [None] * 5)

                # Verify extra_hosts and startup commands forwarded.
                db_rec = next(r for r in server.created if r["env"]["CLONA_SERVICE"] == "db")
                self.assertEqual(db_rec["body"]["size"], "s-hm")
                self.assertNotIn("auto_resize", db_rec["body"])
                self.assertNotIn("vcpus", db_rec["body"])
                self.assertNotIn("memory_mib", db_rec["body"])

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

    def test_stack_up_rollback(self) -> None:
        """A failed boot destroys the sandboxes this call made, never the stack that held the name."""
        every_service = {"db", "cache", "api", "worker-1", "worker-2"}
        conflict = (409, "conflict", None)
        nothing_made = {"sandbox_created": False}
        no_room, refused = (503, "unavailable", nothing_made), (500, "internal", nothing_made)
        cases = [
            ("startup command failed", set(), conflict, "systemctl is-active api", {"db", "cache", "api"}),
            ("stack already up", every_service, conflict, None, set()),
            ("later service held", {"api"}, conflict, None, {"db", "cache"}),
            ("one replica held", {"worker-2"}, conflict, None, {"db", "cache", "api", "worker-1"}),
            ("no room", {"api"}, no_room, None, {"db", "cache"}),
            ("server error before the insert", {"api"}, refused, None, {"db", "cache"}),
        ]
        for label, held, held_error, failing_command, made in cases:
            for rollback in (True, False):
                with self.subTest(label, rollback=rollback):
                    server = _MockStackControlServer()
                    self.addCleanup(server.close)
                    server.held_services = held
                    server.held_error = held_error
                    server.fail_exec_substr = failing_command
                    client = ClonaClient("sk-test-key", endpoint=server.endpoint)

                    with self.assertRaises(ClonaError) as ctx:
                        client.stack_up(
                            parse_stack_config(SAMPLE_STACK_TOML),
                            name="live-stack",
                            poll_interval_secs=0.01,
                            rollback_on_error=rollback,
                        )

                    self.assertEqual(ctx.exception.code, "startup_failed" if failing_command else held_error[1])
                    self.assertEqual({row["env"]["CLONA_SERVICE"] for row in server.created}, made)
                    ids = {row["sandbox_id"] for row in server.created}
                    self.assertEqual(set(server.destroyed_sandboxes), ids if rollback else set())
                    self.assertNotIn("__notes__", vars(ctx.exception))
                    self.assertEqual(server.destroyed_stacks, [])

    def test_stack_up_reads(self) -> None:
        """A read that fails for a reason that can pass is done again, and a service that ended ends the boot at once."""
        stack = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.db]\n')
        for label, reads, said in (
            ("busy", [503, "restoring", "running"], None),
            ("suspended", ["suspended"], "service 'db' .* suspended"),
            ("failed", ["failed"], "service 'db' .* failed"),
            ("unread", [503] * 1_000, "service 'db' .* to run: the last read of its state failed .*unavailable"),
        ):
            with self.subTest(label):
                server = _MockStackControlServer()
                self.addCleanup(server.close)
                server.reads = list(reads)
                client = ClonaClient("sk-test-key", endpoint=server.endpoint)
                if said is None:
                    booted = client.stack_up(stack, poll_interval_secs=0.01)
                    self.assertEqual([service.sandbox.status for service in booted.services], ["running"])
                    self.assertEqual(server.reads, [])
                else:
                    with self.assertRaisesRegex(ClonaError, said) as raised:
                        client.stack_up(stack, poll_interval_secs=0.01, timeout_secs=0.2 if label == "unread" else 120)
                    self.assertEqual(raised.exception.code, "timeout" if label == "unread" else "internal")
                    self.assertEqual(server.destroyed_sandboxes, [server.created[0]["sandbox_id"]])

    def test_stack_up_auto_stop(self) -> None:
        """Every sandbox of the stack gets the TTL asked for; a refused one creates nothing."""
        with tempfile.TemporaryDirectory() as folder:
            config = Path(folder) / "clona.toml"
            config.write_text(SAMPLE_STACK_TOML, encoding="utf-8")
            for ttl, sent in ((7200, 7200), (None, "left out"), (59, None)):
                with self.subTest(ttl=ttl):
                    server = _MockStackControlServer()
                    self.addCleanup(server.close)
                    client = ClonaClient("sk-test-key", endpoint=server.endpoint)
                    expected = contextlib.nullcontext()
                    if sent is None:
                        expected = self.assertRaises(InvalidArgumentError)

                    with expected, client.stack_from_toml(config, poll_interval_secs=0.01, auto_stop_ttl_secs=ttl):
                        pass

                    asked = [rec["body"].get("auto_stop_ttl_secs", "left out") for rec in server.created]
                    self.assertEqual(asked, [] if sent is None else [sent] * 5)

    def test_stack_up_unanswered_create(self) -> None:
        """A sandbox whose create has no known outcome is found by the label of its boot, and destroyed.

        The exception names the call that lists one that starts later.
        """
        stack = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\nreplicas = 4\n')
        cases = [
            (None, None, True),
            (None, None, False),
            (200, None, True),
            (503, None, True),
            (None, (500, "internal", None), True),
            (None, (503, "unavailable", None), True),
            (None, (504, "timeout", {"other": 1}), True),
        ]
        for cut_status, lost_error, rollback in cases:
            with self.subTest(cut_status=cut_status, lost_error=lost_error, rollback=rollback):
                server = _MockStackControlServer()
                self.addCleanup(server.close)
                server.lost_service = "web-4"
                server.cut_status = cut_status
                server.lost_error = lost_error

                with self.assertRaises(ClonaError) as ctx:
                    ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(stack, rollback_on_error=rollback)

                made = [row["sandbox_id"] for row in server.created]
                self.assertTrue(made)
                self.assertCountEqual(server.destroyed_sandboxes, made if rollback else [])
                self.assertEqual(ctx.exception.code, lost_error[1] if lost_error else "transport")
                self._assert_boot_note(server, ctx.exception)

    def _assert_boot_note(self, server: _MockStackControlServer, error: BaseException) -> None:
        boot_id = server.created[0]["body"]["labels"]["clona.boot.id"]
        (note,) = error.__notes__
        self.assertIn(f"`list_sandboxes(live=True, labels={{'clona.boot.id': '{boot_id}'}})`", note)

    def _pool_exit_patch(self, server: _MockStackControlServer) -> contextlib.AbstractContextManager[Any]:
        """A patch under which the mock holds its creates until the interrupted boot waits for its pool.

        A SIGINT handler would let them go too early: the boot has not told its threads to stop yet.
        """
        exit_pool = ThreadPoolExecutor.__exit__

        def interrupted_exit(pool: ThreadPoolExecutor, *error: Any) -> bool | None:
            server.creates_released.set()
            return exit_pool(pool, *error)

        return mock.patch.object(ThreadPoolExecutor, "__exit__", interrupted_exit)

    @unittest.skipUnless(hasattr(signal, "pthread_kill"), "needs a signal sent to a thread")
    def test_stack_up_interrupted_unanswered_create(self) -> None:
        """The interrupt of a boot has the note of its unanswered create."""
        stack = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\n')
        server = _MockStackControlServer()
        self.addCleanup(server.close)
        server.interrupted_step = "create"
        server.lost_service = "web"

        with self._pool_exit_patch(server), self.assertRaises(KeyboardInterrupt) as ctx:
            ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(stack)

        self.assertEqual(server.destroyed_sandboxes, [row["sandbox_id"] for row in server.created])
        self._assert_boot_note(server, ctx.exception)

    @unittest.skipUnless(hasattr(signal, "pthread_kill"), "needs a signal sent to a thread")
    def test_stack_up_second_interrupt(self) -> None:
        """A second interrupt, while the pool waits for a create, still destroys its sandbox and has the note."""
        stack = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\n')
        server = _MockStackControlServer()
        self.addCleanup(server.close)
        # The create is answered once the boot has ended.
        self.addCleanup(server.creates_released.set)
        server.interrupted_step = "create"

        with (
            mock.patch.object(ThreadPoolExecutor, "__exit__", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt) as ctx,
        ):
            ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(stack)

        self.assertFalse(server.creates_released.is_set())
        self.assertEqual(server.destroyed_sandboxes, [row["sandbox_id"] for row in server.created])
        self._assert_boot_note(server, ctx.exception)

    @unittest.skipUnless(hasattr(signal, "pthread_kill"), "needs a signal sent to a thread")
    def test_stack_up_late_create(self) -> None:
        """A create that control stores and answers after the end of the rollback still has its sandbox destroyed."""
        stack = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\n')
        for rollback in (True, False):
            with self.subTest(rollback=rollback):
                server = _MockStackControlServer()
                self.addCleanup(server.close)
                self.addCleanup(server.creates_released.set)
                server.interrupted_step = "receive"
                pools: list[ThreadPoolExecutor] = []

                def interrupted_exit(pool: ThreadPoolExecutor, *_: object, pools: list[Any] = pools) -> None:
                    pools.append(pool)
                    raise KeyboardInterrupt

                with (
                    mock.patch.object(ThreadPoolExecutor, "__exit__", interrupted_exit),
                    self.assertRaises(KeyboardInterrupt) as ctx,
                ):
                    ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(stack, rollback_on_error=rollback)
                self.assertEqual(server.created, [])
                server.creates_released.set()
                pools[0].shutdown(wait=True)

                (made,) = [row["sandbox_id"] for row in server.created]
                self.assertEqual(server.destroyed_sandboxes, [made] if rollback else [])
                self._assert_boot_note(server, ctx.exception)

    def test_stack_up_interrupted_lookup(self) -> None:
        """An interrupt of the rollback leaves the note on the error that started it."""
        stack = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\n')
        server = _MockStackControlServer()
        self.addCleanup(server.close)
        server.lost_service = "web"

        with (
            mock.patch.object(ClonaClient, "list_sandboxes", side_effect=KeyboardInterrupt),
            self.assertRaises(KeyboardInterrupt) as ctx,
        ):
            ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(stack)

        self._assert_boot_note(server, ctx.exception.__context__)

    def test_stack_up_interrupted_destroy(self) -> None:
        """The next rollback destroys a sandbox whose destroy was interrupted. After the last one, the error has a note."""
        destroy = ClonaClient.destroy_sandbox
        for count in (1, 2):
            with self.subTest(interrupts=count):
                server = _MockStackControlServer()
                self.addCleanup(server.close)
                server.held_services = {"api"}
                interrupts = [KeyboardInterrupt() for _ in range(count)]

                def interrupted_destroy(client: ClonaClient, sandbox_id: str, interrupts: Any = interrupts) -> object:
                    if interrupts:
                        raise interrupts.pop()
                    return destroy(client, sandbox_id)

                with (
                    mock.patch.object(ClonaClient, "destroy_sandbox", interrupted_destroy),
                    self.assertRaises(KeyboardInterrupt) as ctx,
                ):
                    ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(
                        parse_stack_config(SAMPLE_STACK_TOML), poll_interval_secs=0.01
                    )

                made = [row["sandbox_id"] for row in server.created]
                self.assertEqual(len(made), 2)
                self.assertCountEqual(server.destroyed_sandboxes, made if count == 1 else [])
                if count == 1:
                    self.assertNotIn("__notes__", vars(ctx.exception))
                else:
                    self._assert_boot_note(server, ctx.exception.__context__)

    def test_stack_up_failed_destroy(self) -> None:
        """A failed destroy is tried once more, then the error has a note. One already gone counts as destroyed.

        An unanswered create beside it adds no second note.
        """
        for lost, failures, status, code, destroyed, has_note in (
            (None, 2, 503, "unavailable", 2, False),
            (None, 4, 503, "unavailable", 0, True),
            (None, 2, 404, "not_found", 0, False),
            ("cache", 9, 503, "unavailable", 0, True),
        ):
            with self.subTest(lost=lost, code=code, failures=failures):
                server = _MockStackControlServer()
                self.addCleanup(server.close)
                server.held_services = {"api"}
                server.lost_service = lost
                server.failed_destroys = failures
                server.destroy_error = (status, code, None)

                with self.assertRaises(ClonaError) as ctx:
                    ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(
                        parse_stack_config(SAMPLE_STACK_TOML), poll_interval_secs=0.01
                    )

                self.assertEqual(ctx.exception.code, "transport" if lost else "conflict")
                self.assertEqual(len(server.destroyed_sandboxes), destroyed)
                if has_note:
                    self._assert_boot_note(server, ctx.exception)
                else:
                    self.assertNotIn("__notes__", vars(ctx.exception))

    def test_stack_up_overridden_methods(self) -> None:
        """Each request of a boot goes through a public method of the client, which a program can override."""
        server = _MockStackControlServer()
        self.addCleanup(server.close)
        server.fail_exec_substr = "serve"
        client = ClonaClient("sk-test-key", endpoint=server.endpoint)
        stack = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.db]\ncommand = "serve"\n')
        with (
            mock.patch.object(client, "create_sandbox", side_effect=client.create_sandbox) as created,
            mock.patch.object(client, "get_sandbox", side_effect=client.get_sandbox) as polled,
            mock.patch.object(client, "exec_sandbox", side_effect=client.exec_sandbox) as executed,
            mock.patch.object(client, "destroy_sandbox", side_effect=client.destroy_sandbox) as destroyed,
            self.assertRaisesRegex(ClonaError, "startup command"),
        ):
            client.stack_up(stack, poll_interval_secs=0.01)

        self.assertEqual([method.call_count for method in (created, polled, executed, destroyed)], [1, 1, 1, 1])
        self.assertEqual(len(server.requested_paths), 4)

    def test_stack_up_interrupted_submit(self) -> None:
        """An interrupt while a wave is submitted creates nothing: its thread may be unknown to the pool."""
        server = _MockStackControlServer()
        self.addCleanup(server.close)
        submit = ThreadPoolExecutor.submit

        def interrupted_submit(pool: ThreadPoolExecutor, *args: Any) -> Future[Any]:
            submit(pool, *args)
            server.create_received.wait(0.5)
            raise KeyboardInterrupt

        with (
            mock.patch.object(ThreadPoolExecutor, "submit", interrupted_submit),
            self.assertRaises(KeyboardInterrupt),
        ):
            ClonaClient("sk-test-key", endpoint=server.endpoint).stack_up(parse_stack_config(SAMPLE_STACK_TOML))

        self.assertEqual(server.created, [])

    @unittest.skipUnless(hasattr(signal, "pthread_kill"), "needs a signal sent to a thread")
    def test_stack_up_interrupt(self) -> None:
        """An interrupted boot destroys the sandboxes this call made, the one being created included."""
        stack = parse_stack_config(
            '[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\nreplicas = 9\ncommand = "serve"\n'
        )
        cases = [("create", True), ("poll", True), ("exec", True), ("create", False), ("poll", False)]
        for step, rollback in cases:
            with self.subTest(step, rollback=rollback):
                server = _MockStackControlServer()
                self.addCleanup(server.close)
                server.interrupted_step = step
                client = ClonaClient("sk-test-key", endpoint=server.endpoint)
                started = time.monotonic()

                with self._pool_exit_patch(server), self.assertRaises(KeyboardInterrupt) as ctx:
                    client.stack_up(
                        stack,
                        timeout_secs=10,
                        poll_interval_secs=0.01,
                        rollback_on_error=rollback,
                    )

                self.assertLess(time.monotonic() - started, 5)
                made = [row["sandbox_id"] for row in server.created]
                self.assertIn(len(made), range(1, 9), "the ninth service waits for a thread")
                self.assertCountEqual(server.destroyed_sandboxes, made if rollback else [])
                self.assertEqual(bool(server.execs), step == "exec")
                self.assertNotIn("__notes__", vars(ctx.exception))

    def test_rejected_keys_and_sizes(self) -> None:
        cases = [
            (
                "legacy_stack_vcpus",
                '[stack]\nname = "legacy-dev"\nvcpus = 4\n[services.api]\nimage = "ubuntu"\n',
                "stack.vcpus",
            ),
            (
                "legacy_service_memory_mib",
                '[stack]\nname = "legacy-svc"\n[services.api]\nimage = "ubuntu"\nmemory_mib = 4096\n',
                "services.api.memory_mib",
            ),
            (
                "stack_auto_resize_max",
                '[stack]\nname = "auto-resize"\nauto_resize_max = "l"\n[services.api]\nsize = "m"\n',
                "stack.auto_resize_max",
            ),
            (
                "service_auto_resize_max",
                '[stack]\nname = "auto-resize"\n[services.api]\nsize = "m"\nauto_resize_max = "l"\n',
                "services.api.auto_resize_max",
            ),
            (
                "invalid_stack_size_xs",
                '[stack]\nname = "bad-size"\nsize = "xs"\n[services.api]\nimage = "ubuntu"\n',
                "stack.size",
            ),
            (
                "unknown_stack_key",
                '[stack]\nname = "app-dev"\n[stack.labels]\nteam = "a"\n[services.api]\n',
                "stack.labels is not supported",
            ),
            (
                "stack_services_key",
                '[stack]\nname = "app-dev"\nservices = 1\n[services.api]\n',
                "stack.services is not supported",
            ),
            (
                "unknown_service_key",
                '[stack]\nname = "app-dev"\n[services.api]\nlabels = {team = "a"}\n',
                "services.api.labels is not supported",
            ),
            (
                "service_name_key",
                '[stack]\nname = "app-dev"\n[services.api]\nname = "web"\n',
                "services.api.name is not supported",
            ),
            (
                "snapshot_name",
                '[stack]\nname = "app-dev"\n[services.api]\nsnapshot = "app-ready"\n',
                "services.api.snapshot must be a snapshot ID",
            ),
            (
                "dns_filter_table",
                '[dns_filter]\nenabled = true\n[stack]\nname = "app-dev"\n[services.api]\n',
                "[dns_filter] is not supported",
            ),
        ]
        for label, raw_toml, expected_field in cases:
            with self.subTest(label=label):
                with self.assertRaises(InvalidArgumentError) as ctx:
                    parse_stack_config(raw_toml)
                self.assertIn(expected_field, str(ctx.exception))

    def test_cpu_features(self) -> None:
        raw = """
[stack]
name = "features"
cpu_features = ["avx512"]

[services.db]
image = "postgres-16"

[services.api]
image = "ubuntu24"
cpu_features = ["avx2", "aes"]

[services.web]
image = "ubuntu24"
cpu_features = []
"""
        server = _MockStackControlServer()
        try:
            client = ClonaClient("sk-test-key", endpoint=server.endpoint)
            client.stack_up(parse_stack_config(raw), poll_interval_secs=0.01)
            created = {
                rec["env"]["CLONA_SERVICE"]: rec["body"]["cpu_features"] for rec in server.created
            }
        finally:
            server.close()
        self.assertEqual(created, {"db": ["avx512"], "api": ["avx2", "aes"], "web": []})

        service = '\n[services.api]\nimage = "ubuntu24"\n'
        sandbox = '\n[sandbox]\ncpu_features = ["aes"]\n'
        for own, expected in (("", ("aes",)), ("cpu_features = []", ()), ('cpu_features = ["amx"]', ("amx",))):
            with self.subTest(stack=own):
                plan = parse_stack_config(f'[stack]\nname = "s"\n{own}{service}{sandbox}').resolve()
                self.assertEqual(plan.waves[0][0].cpu_features, expected)

        arm = '\n[sandbox]\narch = "aarch64"\ncpu_features = ["sve2"]\n'
        for own, expected in (
            ("", ("aarch64", ("sve2",))),
            ('cpu_features = ["sve"]', ("aarch64", ("sve",))),
            ('arch = "x86_64"\ncpu_features = ["avx2"]', ("x86_64", ("avx2",))),
        ):
            with self.subTest(arm_sandbox=own):
                plan = parse_stack_config(f'[stack]\nname = "s"\n{own}{service}{arm}').resolve()
                resolved = plan.waves[0][0]
                self.assertEqual((resolved.arch, resolved.cpu_features), expected)

        bad = (
            (f'[stack]\nname = "s"{service}[sandbox]\narch = "riscv"\n', "sandbox.arch"),
            (f'[stack]\nname = "s"{service}[sandbox]\ncpu_features = "aes"\n', "sandbox.cpu_features"),
            (f'[stack]\nname = "s"\ncpu_features = "avx512"{service}', "stack.cpu_features"),
            (f'[stack]\nname = "s"{service}cpu_features = [1]\n', "services.api.cpu_features"),
        )
        for toml, field in bad:
            with self.subTest(field=field), self.assertRaisesRegex(InvalidArgumentError, field):
                parse_stack_config(toml)

    def test_cli_tables(self) -> None:
        """What only the CLI reads in `clona.toml` does not stop a stack from loading."""
        config = parse_stack_config(
            '[sandbox]\nimage = "ubuntu"\n[worktree]\nenabled = true\n[stack]\nname = "app-dev"\n[services.api]\n'
        )

        self.assertEqual(set(config.services), {"api"})

    def test_arch_inheritance_forwarding_and_rejection(self) -> None:
        """Stack arch is inherited by services, overridden per service, normalized, forwarded, and validated."""
        raw = """
[stack]
name = "multi-arch"
arch = "arm64"

[services.db]
image = "postgres-16"

[services.api]
image = "ubuntu24"
arch = "amd64"
depends_on = ["db"]
"""
        cfg = parse_stack_config(raw)
        plan = cfg.resolve()
        by_name = {svc.name: svc for svc in plan.services}
        self.assertEqual(cfg.arch, "aarch64")
        self.assertEqual(by_name["db"].arch, "aarch64")
        self.assertEqual(by_name["api"].arch, "x86_64")

        server = _MockStackControlServer()
        try:
            client = ClonaClient("sk-test-key", endpoint=server.endpoint)
            client.stack_up(cfg, poll_interval_secs=0.01)

            created_by_service = {
                rec["env"]["CLONA_SERVICE"]: rec["body"] for rec in server.created
            }
            self.assertEqual(created_by_service["db"]["arch"], "aarch64")
            self.assertEqual(created_by_service["api"]["arch"], "x86_64")
        finally:
            server.close()

        no_arch_cfg = parse_stack_config(
            '[stack]\nname = "default-arch"\n[services.web]\nimage = "ubuntu24"\n'
        )
        server_plain = _MockStackControlServer()
        try:
            client = ClonaClient("sk-test-key", endpoint=server_plain.endpoint)
            client.stack_up(no_arch_cfg, poll_interval_secs=0.01)

            self.assertNotIn("arch", server_plain.created[0]["body"])
        finally:
            server_plain.close()

        bad_cases: tuple[tuple[str, str, str], ...] = (
            (
                "invalid_stack_arch",
                '[stack]\nname = "bad-arch"\narch = "riscv64"\n[services.api]\nimage = "ubuntu24"\n',
                "stack.arch",
            ),
            (
                "invalid_service_arch",
                '[stack]\nname = "bad-svc-arch"\n[services.api]\nimage = "ubuntu24"\narch = "mips"\n',
                "services.api.arch",
            ),
        )
        for label, bad_toml, expected_field in bad_cases:
            with self.subTest(label=label), self.assertRaises(InvalidArgumentError) as ctx:
                parse_stack_config(bad_toml)
            self.assertIn(expected_field, str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
