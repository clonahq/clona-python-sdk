"""Tests of what the asynchronous client does alone: its connections, and what a cancellation leaves."""

from __future__ import annotations

import asyncio
import contextlib
import gc
import json
import os
import re
import socket
import ssl
import subprocess
import sys
import tempfile
import unittest
from collections.abc import AsyncIterator, Awaitable, Callable, Generator
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

try:
    import anyio
    import httpx
except ImportError as error:
    raise unittest.SkipTest(f"needs clona[async]: {error}") from error

TESTS = str(Path(__file__).resolve().parent)
if TESTS not in sys.path:
    sys.path.insert(0, TESTS)

from harness import SDK_SRC, branch  # noqa: E402

from clona import (  # noqa: E402
    AsyncClonaClient,
    ClonaError,
    ConflictError,
    InvalidArgumentError,
    TransportError,
    parse_stack_config,
)
from clona._async_transport import Connections  # noqa: E402
from clona._steps.step import Call, Together  # noqa: E402
from clona._tasks import finish  # noqa: E402

TWO_SERVICES = '[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\nreplicas = 2\n'
Answer = dict[str, Any] | bytes | None


class _Api:
    """An API in the event loop of the test, whose ``answer`` gives the data of each request, or holds it."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, Any]] = []
        self.connections = 0
        self.closed_connections = 0
        self.connection_closed = asyncio.Event()
        self.under_way = 0
        self.most_under_way = 0
        self.answer: Callable[[str, str, Any], Awaitable[Answer]] = self._made
        self._made_sandboxes = 0

    async def _made(self, method: str, path: str, body: Any) -> dict[str, Any]:
        """The answers of an API where everything works at once."""
        if method == "DELETE":
            return {"destroyed": True, "stack": "app-dev", "destroyed_sandbox_ids": []}
        if path.endswith("/fork"):
            return {"source_stack": "app-dev", "target_stack": "app-pr", "services": []}
        if path == "/v1/sandboxes" and method == "POST":
            self._made_sandboxes += 1
            return {"sandbox_id": f"sbx_{self._made_sandboxes}", "status": "running"}
        if method == "GET":
            return {"sandboxes": []}
        return {"sandbox_id": "sbx_1", "exit_code": 0, "stdout": "", "stderr": "", "duration_ms": 1}

    @contextlib.asynccontextmanager
    async def serve(self) -> AsyncIterator[str]:
        """The address of the API while it serves."""
        server = await asyncio.start_server(self._serve_connection, "127.0.0.1", 0)
        try:
            yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        finally:
            server.close()

    async def _serve_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.connections += 1
        with contextlib.suppress(ConnectionError, asyncio.IncompleteReadError):
            while True:
                head = (await reader.readuntil(b"\r\n\r\n")).decode("latin-1")
                method, path, _ = head.split(" ", 2)
                length = re.search(r"content-length: (\d+)", head, re.IGNORECASE)
                body = json.loads(await reader.readexactly(int(length[1]))) if length else None
                self.requests.append((method, path, body))
                self.under_way += 1
                self.most_under_way = max(self.most_under_way, self.under_way)
                try:
                    answer = await self.answer(method, path, body)
                finally:
                    self.under_way -= 1
                if answer is None:
                    break
                if isinstance(answer, dict):
                    content = json.dumps({"version": 1, "status": "ok", "data": answer}).encode()
                    answer = b"HTTP/1.1 200 OK\r\nSet-Cookie: of=one\r\nContent-Length: %d\r\n\r\n%s" % (len(content), content)
                writer.write(answer)
                await writer.drain()
        self.closed_connections += 1
        self.connection_closed.set()
        writer.close()

    @staticmethod
    def refusal(status_code: int, code: str) -> bytes:
        """The answer that refuses a request with ``code``, which is its message too."""
        content = json.dumps({"version": 1, "status": "error", "error": {"code": code, "message": code}}).encode()
        return b"HTTP/1.1 %d Refused\r\nContent-Length: %d\r\n\r\n%s" % (status_code, len(content), content)

    def sent(self, method: str) -> list[str]:
        return [path for sent_method, path, _ in self.requests if sent_method == method]


class AsyncClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.api = _Api()
        self.endpoint = await self.enterAsyncContext(self.api.serve())
        self.client = await self.enterAsyncContext(AsyncClonaClient("sk-test-key", endpoint=self.endpoint))

    def _hold(self, held_method: str, held_path: str) -> tuple[asyncio.Event, asyncio.Event]:
        """Holds the answer to a request: the event that tells it came, and the one that lets it be answered."""
        came, released = asyncio.Event(), asyncio.Event()
        make = self.api.answer

        async def answer(method: str, path: str, body: Any) -> Answer:
            if method == held_method and re.fullmatch(held_path, path):
                came.set()
                await released.wait()
            return await make(method, path, body)

        self.api.answer = answer
        return came, released

    async def _closed(self, count: int) -> None:
        """Waits until ``count`` connections were closed."""
        async with asyncio.timeout(5):
            while self.api.closed_connections < count:
                self.api.connection_closed.clear()
                await self.api.connection_closed.wait()

    async def _open_connections(self, client: AsyncClonaClient, count: int) -> None:
        """Has ``client`` open ``count`` connections, which then wait for a request."""
        make = self.api.answer
        _, released = self._hold("GET", ".*")
        calls = [asyncio.create_task(client.list_sandboxes()) for _ in range(count)]
        async with asyncio.timeout(5):
            while self.api.under_way < count:
                await asyncio.sleep(0.01)
        released.set()
        await asyncio.gather(*calls)
        self.api.answer = make

    @staticmethod
    async def _reached(event: asyncio.Event) -> None:
        async with asyncio.timeout(5):
            await event.wait()

    @staticmethod
    def _held(owner: Any, name: str, run: Callable[..., Awaitable[Any]]) -> tuple[Any, asyncio.Event, asyncio.Event]:
        """A patch that holds ``run``, which is ``name`` of ``owner``: with the event of its call, and the one that lets it go on."""
        called, released = asyncio.Event(), asyncio.Event()

        async def run_later(*arguments: Any, **options: Any) -> Any:
            called.set()
            await released.wait()
            return await run(*arguments, **options)

        return mock.patch.object(owner, name, run_later), called, released

    def _refuse(self, method: str, refusal: Answer) -> None:
        """Gives ``refusal`` as the answer to each request sent with ``method``."""

        async def answer(sent_method: str, path: str, body: Any) -> Answer:
            return refusal if sent_method == method else await self.api._made(sent_method, path, body)

        self.api.answer = answer

    async def _cancel(self, task: asyncio.Task[Any]) -> None:
        """Cancels ``task`` and lets it react."""
        task.cancel()
        await asyncio.sleep(0.05)

    async def test_connections(self) -> None:
        """50 calls at once share the connections that the client may open, which it closes at its end."""

        async def answer(method: str, path: str, body: Any) -> dict[str, Any]:
            await asyncio.sleep(0.03)
            return {"sandbox_id": path.split("/")[3], "status": "running"}

        self.api.answer = answer
        async with AsyncClonaClient("sk-test-key", endpoint=self.endpoint, max_connections=4) as client:
            sandboxes = await asyncio.gather(*(client.get_sandbox(f"sbx_{number}") for number in range(50)))

        self.assertEqual([sandbox.sandbox_id for sandbox in sandboxes], [f"sbx_{number}" for number in range(50)])
        self.assertEqual((self.api.connections, self.api.most_under_way), (4, 4))
        await self._closed(4)

    async def test_idle_connections(self) -> None:
        """A request takes a connection that is open, and closes those that waited for longer than they are kept."""
        with mock.patch("clona._async_transport._KEPT_OPEN_SECS", 0.2):
            async with AsyncClonaClient("sk-test-key", endpoint=self.endpoint) as client:
                await self._open_connections(client, 3)
                await client.list_sandboxes()
                self.assertEqual((self.api.connections, self.api.closed_connections), (3, 0))

                await asyncio.sleep(0.3)
                await client.list_sandboxes()

                await self._closed(3)
                self.assertEqual((self.api.connections, self.api.closed_connections), (4, 3))

    async def test_closed_client(self) -> None:
        """A client that is closed ends the request under way, and refuses the next one."""
        came, _ = self._hold("GET", ".*")
        async with AsyncClonaClient("sk-test-key", endpoint=self.endpoint) as client:
            listing = asyncio.create_task(client.list_sandboxes())
            await came.wait()
        async with asyncio.timeout(5):
            with self.assertRaisesRegex(TransportError, "^no complete answer from "):
                await listing

        with self.assertRaises(ClonaError) as raised:
            await client.list_sandboxes()
        self.assertEqual(raised.exception.code, "client_closed")

    async def test_closed_meanwhile(self) -> None:
        """A request that has no open connection yet is not sent once its client is closed."""
        for label, kept_open_secs, owner, name, run in (
            ("closes an old one", -1, httpx.AsyncClient, "aclose", httpx.AsyncClient.aclose),
            ("opens one", 60, anyio, "connect_tcp", anyio.connect_tcp),
        ):
            with self.subTest(label), mock.patch("clona._async_transport._KEPT_OPEN_SECS", kept_open_secs):
                opened = self.api.connections
                client = AsyncClonaClient("sk-test-key", endpoint=self.endpoint)
                if owner is httpx.AsyncClient:
                    await client.list_sandboxes()
                self.api.requests.clear()
                patch, called, released = self._held(owner, name, run)
                with patch:
                    creation = asyncio.create_task(client.create_sandbox("ubuntu"))
                    await self._reached(called)
                    await asyncio.wait([asyncio.ensure_future(client.aclose())], timeout=5)
                    released.set()
                    with self.assertRaises(ClonaError) as raised:
                        await creation

                self.assertEqual((raised.exception.code, raised.exception.is_sandbox_not_created), ("client_closed", True))
                self.assertEqual(self.api.requests, [])
                self.assertEqual(self.api.connections, opened + 1)
                await self._closed(opened + 1)

    async def _cancel_close(self, play: Callable[[AsyncClonaClient], Awaitable[None]]) -> asyncio.CancelledError:
        """The error of ``play``, which is cancelled while it closes a client that has three connections."""
        client = AsyncClonaClient("sk-test-key", endpoint=self.endpoint)
        await self._open_connections(client, 3)
        patch, called, released = self._held(httpx.AsyncClient, "aclose", httpx.AsyncClient.aclose)
        with patch:
            closing = asyncio.ensure_future(play(client))
            await self._reached(called)
            closing.cancel()
            await asyncio.sleep(0.05)
            released.set()
            with self.assertRaises(asyncio.CancelledError) as raised:
                await closing
        return raised.exception

    async def test_cancelled_close(self) -> None:
        """A cancelled ``aclose`` closes all the connections of its client."""
        await self._cancel_close(AsyncClonaClient.aclose)

        await self._closed(3)

    async def test_cancelled_block_end(self) -> None:
        """A cancelled end of a client's block closes all the connections, and keeps the notes of what ended the block."""
        ended = KeyError("of the block")
        ended.add_note("what is left")

        async def play_block(client: AsyncClonaClient) -> None:
            async with client:
                raise ended

        cancellation = await self._cancel_close(play_block)

        self.assertEqual(cancellation.__notes__, ["what is left"])
        await self._closed(3)

    async def test_connection_wait(self) -> None:
        """A call that waits for a connection longer than its time limit is sent once it has one."""
        came, released = self._hold("POST", ".*/exec")
        async with AsyncClonaClient("sk-test-key", endpoint=self.endpoint, max_connections=1, timeout_secs=1) as client:
            command = asyncio.create_task(client.exec_sandbox("sbx_1", "make test", timeout_secs=60))
            await came.wait()
            listing = asyncio.create_task(client.list_sandboxes())
            await asyncio.sleep(1.2)
            released.set()

            self.assertEqual(await listing, [])
            self.assertEqual((await command).exit_code, 0)

    async def test_together(self) -> None:
        """The branches begin ``limit`` at a time, and none begins after an error."""
        begun: list[str] = []
        first_ended = asyncio.Event()

        async def begin(name: str, secs: float) -> str:
            begun.append(name)
            await asyncio.sleep(secs)
            return name

        async def refuse(name: str) -> None:
            begun.append(name)
            raise ValueError(name)

        def flow(limit: int, *runs: Callable[[], Any]) -> Generator[Together, Any, Any]:
            return (yield Together([branch(run) for run in runs], limit, lambda: branch(undo)))

        async def undo() -> None:
            first_ended.set()

        slow_and_quick = (partial(begin, "slow", 0.1), partial(begin, "quick", 0))
        self.assertEqual(await self.client._play(flow(2, *slow_and_quick)), ["slow", "quick"])

        begun.clear()
        with self.assertRaisesRegex(ValueError, "first"):
            await self.client._play(flow(1, partial(refuse, "first"), partial(begin, "second", 0)))
        self.assertEqual(begun, ["first"])
        self.assertTrue(first_ended.is_set())

        begun.clear()
        play = asyncio.create_task(self.client._play(flow(1, *slow_and_quick)))
        await asyncio.sleep(0.05)
        self.assertEqual(begun, ["slow"])
        self.assertEqual(await play, ["slow", "quick"])

    async def test_sandbox(self) -> None:
        """The block's sandbox is made when the block begins and destroyed when it ends, by an error too."""
        opening = self.client.sandbox("ubuntu")
        self.assertEqual(self.api.requests, [])
        with self.assertRaisesRegex(ValueError, "of the block"):
            async with opening as sandbox:
                self.assertEqual(sandbox.sandbox_id, "sbx_1")
                raise ValueError("of the block")
        self.assertEqual(self.api.sent("DELETE"), ["/v1/sandboxes/sbx_1"])

        kept = await self.client.sandbox("ubuntu")
        self.assertEqual(kept.sandbox_id, "sbx_2")
        self.assertEqual(len(self.api.sent("DELETE")), 1)

    async def test_cancelled_call(self) -> None:
        """A cancelled call ends at once, with its request still under way, and leaves its connection's place to the next."""
        came, _ = self._hold("POST", ".*/exec")
        async with AsyncClonaClient("sk-test-key", endpoint=self.endpoint, max_connections=1) as client:
            under_way, waiting = (asyncio.create_task(client.exec_sandbox("sbx_1", "sleep 60")) for _ in range(2))
            await came.wait()
            for call in (waiting, under_way):
                call.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(asyncio.shield(call), 5)

            self.assertEqual(await asyncio.wait_for(client.list_sandboxes(), 5), [])
        self.assertEqual(self.api.sent("POST"), ["/v1/sandboxes/sbx_1/exec"])

    async def test_cancelled_calls(self) -> None:
        """Calls that are cancelled together, at each turn of the loop after their start, leave every connection's place."""
        async with AsyncClonaClient("sk-test-key", endpoint=self.endpoint, max_connections=3) as client:
            for turns in range(25):
                calls = [asyncio.create_task(client.list_sandboxes()) for _ in range(9)]
                for _ in range(turns):
                    await asyncio.sleep(0)
                for call in calls:
                    call.cancel()
                await asyncio.gather(*calls, return_exceptions=True)

            self.assertEqual(await asyncio.wait_for(asyncio.gather(*(client.list_sandboxes() for _ in range(9))), 5), [[]] * 9)
        await self._closed(self.api.connections)

    async def test_copies(self) -> None:
        """A copy sends on the connections of its original, which alone closes them, with its own key and trace, and no cookie."""
        headers: list[str] = []
        read = asyncio.StreamReader.readuntil

        async def recorded(reader: asyncio.StreamReader, separator: bytes) -> bytes:
            head = await read(reader, separator)
            headers.append(head.decode("latin-1").lower())
            return head

        with mock.patch.object(asyncio.StreamReader, "readuntil", recorded):
            async with AsyncClonaClient("sk-one", endpoint=self.endpoint, traceparent="tp-one", max_connections=1) as client:
                for copy in (client.with_api_key("sk-two"), client.with_traceparent("tp-two"), client.with_api_key(None)):
                    async with copy:
                        await copy.list_sandboxes()
                await client.list_sandboxes()

        self.assertEqual(self.api.connections, 1)
        sent = [(re.findall(r"authorization: bearer (.*)\r", head), re.findall(r"traceparent: (.*)\r", head)) for head in headers]
        self.assertEqual(sent, [(["sk-two"], ["tp-one"]), (["sk-one"], ["tp-two"]), ([], ["tp-one"]), (["sk-one"], ["tp-one"])])
        self.assertNotIn("cookie: ", "".join(headers))
        for closed in (client, copy):
            with self.assertRaisesRegex(ClonaError, "the client is closed") as raised:
                await closed.create_sandbox("ubuntu")
            self.assertTrue(raised.exception.is_sandbox_not_created)

    async def test_error_freed(self) -> None:
        """A call that failed or was cancelled leaves nothing for the garbage collector."""

        async def refuse() -> None:
            raise ValueError("refused")

        async def refuse_later() -> None:
            await asyncio.sleep(0.02)
            raise ValueError("refused")

        async def wait() -> None:
            await asyncio.sleep(60)

        def handled() -> Generator[Call, Any, None]:
            with contextlib.suppress(ValueError):
                yield Call(refuse)

        def together(run: Callable[[], Any]) -> Generator[Together, Any, Any]:
            return (yield Together([branch(run), branch(run)], 2))

        # In debug mode, asyncio writes a line about each slow step, which leaves objects of its own.
        asyncio.get_running_loop().set_debug(False)
        self.addCleanup(gc.enable)
        for label, play in (
            ("raised", lambda: self.client._play(branch(refuse))),
            ("handled", lambda: self.client._play(handled())),
            ("branch", lambda: self.client._play(together(refuse))),
            ("cancelled", lambda: self.client._play(branch(wait))),
            ("cancelled branch", lambda: self.client._play(together(wait))),
            ("creation", lambda: self.client._open(refuse(), self.fail)),
            ("cancelled creation", lambda: self.client._open(refuse_later(), self.fail)),
            ("finished", lambda: finish(refuse())),
            ("cancelled finish", lambda: finish(asyncio.sleep(0.02))),
        ):
            with self.subTest(label):
                gc.collect()
                gc.disable()
                call = asyncio.create_task(play())
                await asyncio.sleep(0.01)
                call.cancel()
                # assertRaises would clear the frames that this test looks for.
                with contextlib.suppress(ValueError, asyncio.CancelledError):
                    await call
                del call
                await asyncio.sleep(0)

                self.assertEqual(gc.collect(), 0)

    async def test_cancelled_creation(self) -> None:
        """The sandbox of a block that is cancelled while it is made is destroyed once its creation is answered."""
        for label, opening in (("sandbox", self.client.sandbox("ubuntu")), ("stack", self.client.stack_from_toml(parse_stack_config(TWO_SERVICES)))):
            with self.subTest(label):
                self.api.requests.clear()
                self.api.answer = self.api._made
                came, released = self._hold("POST", "/v1/sandboxes")

                async def enter(opening: Any = opening) -> None:
                    async with opening:
                        self.fail("the block began")

                block = asyncio.create_task(enter())
                await came.wait()
                await asyncio.sleep(0.05)
                await self._cancel(block)
                self.assertFalse(block.done())
                self.assertEqual(self.api.sent("DELETE"), [])
                # Again, as a framework does that cancels until the task ends.
                await self._cancel(block)

                released.set()
                with self.assertRaises(asyncio.CancelledError):
                    await block

                created = len(self.api.sent("POST"))
                self.assertEqual(created, {"sandbox": 1, "stack": 2}[label])
                self.assertEqual(len(set(self.api.sent("DELETE"))), created)

    async def test_cancelled_block(self) -> None:
        """A sandbox is destroyed however its block is cancelled, and whatever is cancelled meanwhile."""

        async def cancel_task(block: Callable[[], Awaitable[None]], destroying: asyncio.Event, released: asyncio.Event) -> None:
            task = asyncio.ensure_future(block())
            await asyncio.sleep(0.05)
            await self._cancel(task)
            await self._reached(destroying)
            await self._cancel(task)
            self.assertFalse(task.done())
            released.set()
            with self.assertRaises(asyncio.CancelledError):
                await task

        async def cancel_with_timeout(block: Callable[[], Awaitable[None]], destroying: asyncio.Event, released: asyncio.Event) -> None:
            released.set()
            with self.assertRaises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await block()

        async def cancel_anyio_scope(block: Callable[[], Awaitable[None]], destroying: asyncio.Event, released: asyncio.Event) -> None:
            asyncio.get_running_loop().call_later(0.1, released.set)
            with mock.patch.object(asyncio, "wait", side_effect=asyncio.wait) as wait, anyio.move_on_after(0.05) as scope:
                await block()
            self.assertTrue(scope.cancelled_caught)
            # The scope cancels its task again at each turn of the loop.
            self.assertLess(wait.call_count, 20)

        for number, cancel in enumerate((cancel_task, cancel_with_timeout, cancel_anyio_scope), 1):
            with self.subTest(cancel.__name__):
                self.api.answer = self.api._made
                destroying, released = self._hold("DELETE", ".*")

                async def block() -> None:
                    async with self.client.sandbox("ubuntu"):
                        await asyncio.sleep(60)

                await cancel(block, destroying, released)

                self.assertEqual(self.api.sent("DELETE")[number - 1 :], [f"/v1/sandboxes/sbx_{number}"])

    def _openings(self) -> tuple[tuple[str, Callable[[], Any]], ...]:
        """What an ``async with`` can be entered with, by name."""
        config = parse_stack_config(TWO_SERVICES)
        return (
            ("sandbox", lambda: self.client.sandbox("ubuntu")),
            ("stack", lambda: self.client.stack_from_toml(config)),
            ("forked stack", lambda: self.client.forked_stack("app-dev", "app-pr")),
        )

    async def test_cancelled_end(self) -> None:
        """A block that is cancelled while it destroys what it made waits for the answer, then is cancelled."""
        for label, open_target in self._openings():
            with self.subTest(label):
                self.api.requests.clear()
                self.api.answer = self.api._made
                destroying, released = self._hold("DELETE", ".*")

                async def enter(open_target: Callable[[], Any] = open_target) -> None:
                    async with open_target():
                        pass

                block = asyncio.create_task(enter())
                await self._reached(destroying)
                for _ in range(2):
                    await self._cancel(block)
                    self.assertFalse(block.done())
                released.set()
                with self.assertRaises(asyncio.CancelledError):
                    await block

                self.assertEqual(len(self.api.sent("DELETE")), 1)

    async def test_cancelled_destroy(self) -> None:
        """A sandbox or a stack whose ``destroy`` was cancelled is destroyed when its block ends."""
        for label, open_target in self._openings():
            with self.subTest(label):
                self.api.requests.clear()
                self.api.answer = self.api._made
                async with open_target() as handle:
                    destroying, released = self._hold("DELETE", ".*")
                    destroy = asyncio.create_task(handle.destroy())
                    await self._reached(destroying)
                    await self._cancel(destroy)
                    self.assertTrue(destroy.cancelled())
                    released.set()

                self.assertEqual(len(self.api.sent("DELETE")), 2)
                self.assertEqual(len(set(self.api.sent("DELETE"))), 1)

    async def test_refused_destroy(self) -> None:
        """A destroy is sent once. Refused, it is the block's error, unless the block has one or its sandbox is gone."""

        async def answer(refusal: bytes, method: str, path: str, body: Any) -> dict[str, Any] | bytes:
            return refusal if method == "DELETE" else await self.api._made(method, path, body)

        for name, open_target in self._openings():
            for label, refusal, block_error, error in (
                ("refused", self.api.refusal(409, "conflict"), None, ConflictError),
                ("refused after an error", self.api.refusal(409, "conflict"), KeyError("of the block"), KeyError),
                ("gone", self.api.refusal(404, "not_found"), None, None),
            ):
                with self.subTest(name, destroy=label):
                    self.api.requests.clear()
                    self.api.answer = partial(answer, refusal)
                    raised = None
                    try:
                        async with open_target() as handle:
                            if block_error is not None:
                                raise block_error
                    except (ConflictError, KeyError) as exc:
                        raised = type(exc)
                    await handle.destroy()

                    self.assertIs(raised, error)
                    self.assertEqual(len(self.api.sent("DELETE")), 1)

    async def test_leftover(self) -> None:
        """What ends a cancelled block names what it could not destroy, however often the block is cancelled."""
        ignored: list[Any] = []
        asyncio.get_running_loop().set_exception_handler(lambda loop, context: ignored.append(context))
        lost, unavailable, conflict = None, self.api.refusal(503, "unavailable"), self.api.refusal(409, "conflict")
        for label, held, refusal, note, destroys in (
            ("creation lost", "POST", ("POST", lost), "^The outcome of the create is unknown .*list_sandboxes", 0),
            ("creation refused", "POST", ("POST", conflict), None, 0),
            ("destroy refused after the creation", "POST", ("DELETE", unavailable), "^Sandbox sbx_[0-9]+ was not destroyed .*unavailable", 1),
            ("destroy refused at the end", "DELETE", ("DELETE", unavailable), "^Sandbox sbx_[0-9]+ was not destroyed .*unavailable", 1),
        ):
            for cancellations in (1, 2):
                with self.subTest(label, cancellations=cancellations):
                    self.api.requests.clear()
                    self._refuse(*refusal)
                    came, released = self._hold(held, ".*")

                    async def enter() -> None:
                        async with self.client.sandbox("ubuntu"):
                            pass

                    block = asyncio.create_task(enter())
                    await came.wait()
                    for _ in range(cancellations):
                        await self._cancel(block)
                    released.set()
                    with self.assertRaises(asyncio.CancelledError) as raised:
                        await block

                    notes = vars(raised.exception).get("__notes__", [])
                    self.assertEqual(len(notes), int(note is not None))
                    if note is not None:
                        self.assertRegex(notes[0], note)
                    self.assertEqual(len(self.api.sent("DELETE")), destroys)
        gc.collect()
        self.assertEqual(ignored, [])

    async def test_leftover_after_error(self) -> None:
        """The error or the cancellation of a block names what its end could not destroy."""
        self._refuse("DELETE", self.api.refusal(503, "unavailable"))
        for name, open_target in self._openings():
            with self.subTest(name), self.assertRaises(KeyError) as raised:
                async with open_target():
                    raise KeyError("of the block")
            self.assertRegex(raised.exception.__notes__[0], r"^(Sandbox sbx_\d+|Stack app-(dev|pr)) was not destroyed .*unavailable.*: destroy it with `destroy_(sandbox|stack)\(\)`")

            with self.subTest(name, error="timeout"), self.assertRaises(TimeoutError) as raised:
                async with asyncio.timeout(None) as limit, open_target():
                    limit.reschedule(asyncio.get_running_loop().time())
                    await asyncio.sleep(60)
            cancellation = raised.exception.__cause__
            assert cancellation is not None
            self.assertIn("was not destroyed", cancellation.__notes__[0])

    async def test_leftover_of_inner_block(self) -> None:
        """The second cancellation of two blocks, one in the other, still names what the first could not destroy."""
        destroying, released = asyncio.Event(), asyncio.Event()

        async def answer(method: str, path: str, body: Any) -> Answer:
            if method == "DELETE" and path.endswith("sbx_2"):
                return self.api.refusal(403, "permission_denied")
            if method == "DELETE":
                destroying.set()
                await released.wait()
            return await self.api._made(method, path, body)

        self.api.answer = answer
        entered = asyncio.Event()

        async def play_blocks() -> None:
            async with self.client.sandbox("ubuntu"), self.client.sandbox("ubuntu"):
                entered.set()
                await asyncio.sleep(60)

        blocks = asyncio.create_task(play_blocks())
        await self._reached(entered)
        blocks.cancel()
        await self._reached(destroying)
        await self._cancel(blocks)
        released.set()
        with self.assertRaises(asyncio.CancelledError) as raised:
            await blocks

        self.assertEqual(len(raised.exception.__notes__), 1)
        self.assertIn("Sandbox sbx_2 was not destroyed", raised.exception.__notes__[0])
        self.assertEqual(len(self.api.sent("DELETE")), 2)

    async def test_cancelled_copy(self) -> None:
        """A cancelled copy waits for none of its parts, and removes its temporary files, whenever it is cancelled."""
        with tempfile.NamedTemporaryFile() as source:
            source.write(b"x" * 270_001)
            source.flush()
            for label, copy, held, remove in (
                ("upload", lambda: self.client.upload_file("sbx_1", source.name, "/workspace/file"), "printf ", "rm -rf "),
                ("upload that ends", lambda: self.client.upload_file("sbx_1", source.name, "/workspace/file"), "rm -rf ", "rm -rf "),
                ("read", lambda: self.client.read_file("sbx_1", "/workspace/file"), "if ", "rm -f "),
            ):
                with self.subTest(label):
                    self.api.requests.clear()
                    came, removing, released = asyncio.Event(), asyncio.Event(), asyncio.Event()

                    async def answer(method: str, path: str, body: Any, held: str = held, remove: str = remove) -> Answer:
                        command = body["command"]
                        if command.startswith(held):
                            came.set()
                        if command.startswith(remove):
                            removing.set()
                            await released.wait()
                        elif command.startswith(held):
                            await asyncio.sleep(60)
                        return await self.api._made(method, path, body)

                    self.api.answer = answer
                    task = asyncio.create_task(copy())
                    await came.wait()
                    task.cancel()
                    await asyncio.wait_for(removing.wait(), 5)
                    await self._cancel(task)
                    self.assertFalse(task.done())
                    released.set()
                    with self.assertRaises(asyncio.CancelledError):
                        await task

                    removals = [body["command"] for _, _, body in self.api.requests if body["command"].startswith(remove)]
                    self.assertEqual(len(removals), 1)

    async def test_failed_boot(self) -> None:
        """The boot of which one service fails destroys the others, and tells what failed."""

        async def answer(method: str, path: str, body: Any) -> Answer:
            if method == "POST" and len(self.api.sent("POST")) == 2:
                return self.api.refusal(409, "conflict")
            return await self.api._made(method, path, body)

        self.api.answer = answer
        with self.assertRaises(ConflictError):
            await self.client.stack_up(parse_stack_config(TWO_SERVICES))

        self.assertEqual(self.api.sent("DELETE"), ["/v1/sandboxes/sbx_1"])

    async def test_cancelled_rollback(self) -> None:
        """The rollback of a boot goes on when it is cancelled, for the services created after the failure too."""
        config = parse_stack_config(TWO_SERVICES.replace("2", "4"))
        unknown_create = "^The outcome of a create is unknown: .*list_sandboxes"
        for label, refusal, held, note in (
            ("refused", self.api.refusal(409, "conflict"), "POST", None),
            ("lost", None, "POST", unknown_create),
            ("lost, then looked for", None, "GET", unknown_create),
        ):
            with self.subTest(label):
                self.api.requests.clear()
                holding, released = asyncio.Event(), asyncio.Event()

                async def answer(method: str, path: str, body: Any, refusal: Answer = refusal, held: str = held) -> Answer:
                    if method == "POST" and len(self.api.sent("POST")) == 4:
                        return refusal
                    if method == held:
                        holding.set()
                        await released.wait()
                    return await self.api._made(method, path, body)

                self.api.answer = answer
                boot = asyncio.create_task(self.client.stack_up(config))
                await holding.wait()
                await asyncio.sleep(0.05)
                await self._cancel(boot)
                self.assertFalse(boot.done())
                released.set()
                with self.assertRaises(asyncio.CancelledError) as raised:
                    await boot

                self.assertEqual(len(set(self.api.sent("DELETE"))), 3)
                notes = vars(raised.exception).get("__notes__", [])
                self.assertEqual(len(notes), int(note is not None))
                if note is not None:
                    self.assertRegex(notes[0], note)

    async def test_boot_stop(self) -> None:
        """A service that waits to run stops waiting as soon as the boot is cancelled."""

        async def answer(method: str, path: str, body: Any) -> Answer:
            made = await self.api._made(method, path, body)
            if method == "POST":
                made["status"] = "restoring"
            return made

        self.api.answer = answer
        boot = asyncio.create_task(self.client.stack_up(parse_stack_config(TWO_SERVICES), poll_interval_secs=30))
        while len(self.api.sent("POST")) < 2:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.05)
        boot.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(asyncio.shield(boot), 5)

        self.assertEqual(sorted(self.api.sent("DELETE")), ["/v1/sandboxes/sbx_1", "/v1/sandboxes/sbx_2"])

    async def test_lost_answer(self) -> None:
        """A request whose answer is lost is sent once, and the error says what may be left."""

        async def lose(method: str, path: str, body: Any) -> None:
            return None

        # A connection that was used, as most are.
        await self.client.list_sandboxes()
        self.api.answer = lose
        with self.assertRaisesRegex(TransportError, "no complete answer .*A sandbox may exist: look for it with list_sandboxes") as raised:
            await self.client.create_sandbox("ubuntu")

        self.assertTrue(raised.exception.retryable)
        self.assertEqual(self.api.sent("POST"), ["/v1/sandboxes"])

    async def test_closed_connection(self) -> None:
        """A connection that the API closed after its answer is not used again."""

        async def answer_and_close(method: str, path: str, body: Any) -> bytes:
            asyncio.get_running_loop().call_later(0.01, writers.pop().close)
            return b'HTTP/1.1 200 OK\r\nContent-Length: 60\r\n\r\n{"version": 1, "status": "ok", "data": {"sandboxes": []}}   '

        writers: list[asyncio.StreamWriter] = []
        serve = self.api._serve_connection

        async def recorded(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            writers.append(writer)
            await serve(reader, writer)

        with mock.patch.object(self.api, "_serve_connection", recorded):
            async with self.api.serve() as endpoint, AsyncClonaClient("sk-test-key", endpoint=endpoint) as client:
                self.api.answer = answer_and_close
                for _ in range(3):
                    self.assertEqual(await client.list_sandboxes(), [])
                    await asyncio.sleep(0.05)

        self.assertEqual(self.api.connections, 3)

    async def test_no_answer(self) -> None:
        """The errors of a request that never left, that has no whole answer in time, and that is sent elsewhere."""
        with socket.create_server(("127.0.0.1", 0)) as closed:
            closed_endpoint = f"http://127.0.0.1:{closed.getsockname()[1]}"
        self._hold("GET", ".*")

        answers = {
            "redirect": b"HTTP/1.1 302 Found\r\nLocation: http://elsewhere.test/\r\nContent-Length: 0\r\n\r\n",
            "cut refusal": b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 9\r\n\r\nBad",
        }
        for label, endpoint, timeout_secs, message, status_code in (
            ("unsent", closed_endpoint, 5, "^request to .* failed: ", None),
            ("bad address", "http://999.1.1.1", 5, "^request to .* failed: ", None),
            ("late", self.endpoint, 0.2, "^no complete answer from .*: ReadTimeout", None),
            ("redirect", self.endpoint, 5, r"^refused redirect \(302\)", 302),
            ("cut refusal", self.endpoint, 1, r"^no complete answer from .* \(HTTP 502\)", 502),
        ):
            if label in answers:
                self._refuse("GET", answers[label])
            with self.subTest(label), self.assertRaisesRegex(TransportError, message) as raised:
                async with AsyncClonaClient("sk-test-key", endpoint=endpoint, timeout_secs=timeout_secs) as client:
                    await client.list_sandboxes()
            self.assertEqual(raised.exception.status_code, status_code)

    async def test_proxied(self) -> None:
        """A request goes through the proxy of the environment."""
        with mock.patch.dict(os.environ, {"http_proxy": self.endpoint}, clear=True):
            async with AsyncClonaClient("sk-test-key", endpoint="http://api.clona.test") as client:
                self.assertEqual(await client.list_sandboxes(), [])

        self.assertEqual(self.api.sent("GET"), ["http://api.clona.test/v1/sandboxes"])

    async def test_refused_proxy(self) -> None:
        """A proxy that httpx cannot use is an error of the request, which was not sent."""
        for proxy in ("socks5://127.0.0.1:1", "ftp://user:secret@127.0.0.1:1", "http://127.0.0.1:80a", "http://127.0.0.1:65536"):
            with self.subTest(proxy), mock.patch.dict(os.environ, {"http_proxy": proxy}, clear=True):
                async with AsyncClonaClient("sk-test-key", endpoint="http://clona.test") as client:
                    with self.assertRaisesRegex(TransportError, "^request to http://clona.test/v1/sandboxes failed: ") as raised:
                        await client.create_sandbox("ubuntu")
                self.assertTrue(raised.exception.is_sandbox_not_created)
                self.assertNotIn("secret", str(raised.exception))

    async def test_keepalive(self) -> None:
        """A connection has the keepalive options."""
        async with (
            self.client._transport._connections.take() as http,
            http.stream("GET", f"{self.endpoint}/v1/sandboxes") as answer,
        ):
            connection = answer.extensions["network_stream"].get_extra_info("socket")
            self.assertTrue(connection.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE))
            self.assertEqual(connection.getsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL), 15)


class AsyncSettingsTests(unittest.TestCase):
    def test_missing_httpx(self) -> None:
        """Without httpx, the package is imported and the client says what to install."""
        program = "import sys; sys.modules['httpx'] = None; sys.path.insert(0, sys.argv[1]); import clona; clona.AsyncClonaClient('sk-test-key')"
        played = subprocess.run([sys.executable, "-c", program, str(SDK_SRC)], capture_output=True, text=True, check=False, timeout=60)

        self.assertEqual(played.returncode, 1)
        self.assertTrue(played.stderr.endswith("ImportError: AsyncClonaClient needs httpx: pip install 'clona[async]'\n"), played.stderr)

    def test_authorities(self) -> None:
        """The authorities trusted for TLS are the machine's, as for the synchronous client."""
        machine_store = ssl.create_default_context()
        with mock.patch.object(ssl, "create_default_context", return_value=machine_store) as create_context:
            connection = AsyncClonaClient("sk-test-key")._transport._connections._new()

        # httpx names its own list of authorities here.
        create_context.assert_called_once_with()
        self.assertIs(connection._transport._pool._ssl_context, machine_store)

    def test_settings(self) -> None:
        """A copy keeps each setting but the one it changes, and the place where the key was found."""
        with mock.patch.dict(os.environ, {"CLONA_API_KEY": "sk-one"}, clear=True):
            client = AsyncClonaClient(endpoint="http://clona.test", timeout_secs=5, traceparent="tp-one")
        for copy, api_key, key_source, traceparent in (
            (client, "sk-one", "CLONA_API_KEY", "tp-one"),
            (client.with_api_key("sk-two"), "sk-two", "api_key", "tp-one"),
            (client.with_traceparent("tp-two"), "sk-one", "CLONA_API_KEY", "tp-two"),
        ):
            given = (copy.api_key, copy.key_source, copy.traceparent, copy.endpoint, copy.timeout_secs)
            self.assertEqual(given, (api_key, key_source, traceparent, "http://clona.test", 5))

        with self.assertRaises(InvalidArgumentError):
            AsyncClonaClient("sk-one", max_connections=0)

    def test_proxy(self) -> None:
        """The proxy is the one that the synchronous client takes from the environment."""
        for environment, proxy in (
            ({}, None),
            ({"https_proxy": "http://proxy.test:3128"}, "http://proxy.test:3128"),
            ({"https_proxy": "proxy.test:3128"}, "http://proxy.test:3128"),
            ({"http_proxy": "http://proxy.test:3128"}, None),
            ({"https_proxy": "http://proxy.test:3128", "no_proxy": "clona.test"}, None),
        ):
            with self.subTest(environment=environment), mock.patch.dict(os.environ, environment, clear=True):
                self.assertEqual(Connections._proxy("https://api.clona.test:8443/base"), proxy)


if __name__ == "__main__":
    unittest.main()
