"""An API in this process that keeps sandboxes, and a clock that nobody waits for."""

from __future__ import annotations

import contextlib
import json
import sys
import threading
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

Refusal = tuple[int, dict[str, Any]]
LOST = "lost"
CREATED_AT_SECS = 1_800_000_000


class Clock:
    """Stands for the ``time`` module: a sleep ends at once and moves the clock."""

    def __init__(self) -> None:
        self.now = 1_000.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, secs: float) -> None:
        self.sleeps.append(secs)
        self.now += secs


class FakeApi:
    """Creates, lists, runs commands in and destroys sandboxes. Its fields say what goes wrong."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        self.authorizations: list[str | None] = []
        self.sandboxes: dict[str, dict[str, Any]] = {}
        # What a create does: nothing special, an answer that never comes, or a refusal.
        self.create_outcome: str | Refusal | None = None
        # How many lists a new sandbox is missing from.
        self.hidden_lists = 0
        # What each read of a sandbox finds, the last one kept: a status, a status and its reason, or a refusal.
        self.reads: list[str | tuple[str, str] | Refusal] = ["requested", "running"]
        self.list_refusals: list[Refusal] = []
        self.destroy_refusals: list[Refusal] = []
        self.run_command: Callable[[str], dict[str, Any] | Refusal] = lambda command: {}
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length)) if length else None
                url = urlparse(self.path)
                api.requests.append((self.command, url.path, body))
                api.authorizations.append(self.headers.get("Authorization"))
                answer = api._answer(self.command, url.path, parse_qs(url.query), body)
                if answer == LOST:
                    self.close_connection = True
                    return
                status, content = answer
                kind = {"status": "ok", "data": content} if status == 200 else {"status": "error", "error": content}
                encoded = json.dumps({"version": 1, **kind}).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                # A client that was cancelled reads no answer.
                with contextlib.suppress(ConnectionError):
                    self.wfile.write(encoded)

            do_GET = do_POST = do_DELETE = _handle

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        # The synchronous client opens a connection for each request: one past the queue, of 5 by default, waits a second.
        self._server.socket.listen(128)
        self._thread = threading.Thread(target=self._server.serve_forever, args=(0.01,), daemon=True)
        self._thread.start()
        self.url = f"http://127.0.0.1:{self._server.server_port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join()

    def sent(self, method: str, suffix: str) -> list[Any]:
        """The bodies of the requests sent with ``method`` to a path that ends with ``suffix``."""
        return [body for sent_method, path, body in self.requests if sent_method == method and path.endswith(suffix)]

    @staticmethod
    def refusal(status: int, code: str, *, retryable: bool = False, details: dict[str, Any] | None = None) -> Refusal:
        return status, {"code": code, "message": f"no: {code}", "retryable": retryable, "details": details or {}}

    def _answer(self, method: str, path: str, query: dict[str, list[str]], body: Any) -> Any:
        if path == "/v1/sandboxes" and method == "POST":
            return self._create(body)
        if path == "/v1/sandboxes":
            return self._list(query)
        sandbox_id = path.split("/")[3]
        if path.endswith("/exec"):
            result = self.run_command(body["command"])
            if isinstance(result, tuple):
                return result
            fields = {"exit_code": 0, "stdout": "", "stderr": "", "duration_ms": 1, **result}
            return 200, {"sandbox_id": sandbox_id, **fields}
        if method == "DELETE":
            if self.destroy_refusals:
                return self.destroy_refusals.pop(0)
            del self.sandboxes[sandbox_id]
            return 200, {"sandbox_id": sandbox_id, "destroyed": True}
        found = self.reads.pop(0) if len(self.reads) > 1 else self.reads[0]
        if isinstance(found, str):
            return 200, {**self.sandboxes[sandbox_id], "status": found}
        if isinstance(found[0], int):
            return found
        return 200, {**self.sandboxes[sandbox_id], "status": found[0], "failure_reason": found[1]}

    def _create(self, body: Any) -> Any:
        if isinstance(self.create_outcome, tuple):
            return self.create_outcome
        sandbox_id = f"sbx_{len(self.sandboxes) + 1}"
        kept = {key: body[key] for key in ("image", "size", "labels") if key in body}
        self.sandboxes[sandbox_id] = {"size": "s", **kept, "sandbox_id": sandbox_id, "status": "requested"}
        if "max_lifetime_secs" in body:
            self.sandboxes[sandbox_id]["expires_at_secs"] = CREATED_AT_SECS + body["max_lifetime_secs"]
        if self.create_outcome == LOST:
            return LOST
        return 200, {"sandbox_id": sandbox_id, "status": "requested"}

    def _list(self, query: dict[str, list[str]]) -> Any:
        if self.list_refusals:
            return self.list_refusals.pop(0)
        if self.hidden_lists:
            self.hidden_lists -= 1
            return 200, {"sandboxes": []}
        wanted = dict(label.split("=", 1) for label in query.get("label", []))
        found = []
        for sandbox in self.sandboxes.values():
            if wanted.items() <= sandbox["labels"].items():
                found.append(sandbox)
        return 200, {"sandboxes": found}
