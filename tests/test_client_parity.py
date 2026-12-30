"""The asynchronous client against the synchronous one: the same members, arguments, requests, results and errors."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import inspect
import json
import math
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import unittest
from collections.abc import Callable, Iterator
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

try:
    import httpx  # noqa: F401
except ImportError as error:
    raise unittest.SkipTest(f"needs clona[async]: {error}") from error

TESTS = str(Path(__file__).resolve().parent)
if TESTS not in sys.path:
    sys.path.insert(0, TESTS)

from harness import MockControlServer  # noqa: E402

import clona  # noqa: E402
from clona import (  # noqa: E402
    AsyncClonaClient,
    AutoResizePolicy,
    ClonaClient,
    StackSnapshot,
    StackSnapshotEntry,
    async_handles,
    handles,
    parse_stack_config,
)
from clona._async_transport import HttpxTransport  # noqa: E402
from clona._steps import file_commands  # noqa: E402
from clona._steps.boot_stack import StackBoot  # noqa: E402
from clona._transport import UrllibTransport  # noqa: E402
from clona._wire import Request  # noqa: E402

Row = Callable[[Any], Any]

SBX = "sbx_01TESTSANDBOX0000000000000"
SNP = "snp_01TESTSNAP0000000000000000"
CONFIG = parse_stack_config('[stack]\nname = "app-dev"\nimage = "ci-runner"\n[services.web]\nreplicas = 1\n')
WARM_STACK = StackSnapshot("app-dev", (StackSnapshotEntry("web", SBX, SNP),))
PAIRS = (
    (ClonaClient, AsyncClonaClient),
    (handles.SandboxHandle, async_handles.AsyncSandboxHandle),
    (handles.ManagedStackHandle, async_handles.AsyncManagedStackHandle),
    (handles.StackHandle, async_handles.AsyncStackHandle),
)
# What the asynchronous side has alone.
ASYNC_METHODS = {"aclose"}
ASYNC_ARGUMENTS = {"max_connections", "owns_client"}
# The names that a file's copy and a boot choose anew each time.
CHOSEN_NAME = re.compile(r"(?:(?<=\.clona-cp\.)|(?<=\.clona-cp-dl\.)|(?<=boot\.id\": \")|(?<=boot\.id': '))[0-9a-f]{32}")


# The rows of a method give each of its arguments a value that is not its default. Some arguments exclude others.
def created(create: Callable[..., Any]) -> Any:
    return create(
        "ubuntu",
        arch="x86_64",
        cpu_features=["avx2"],
        size="s",
        auto_resize=AutoResizePolicy(max_size="m", enabled=False),
        labels={"a": "b"},
        name="web-1",
        stack="app-dev",
        service="web",
        env={"A": "b"},
        extra_hosts={"db": "10.0.0.2"},
        max_lifetime_secs=600,
        auto_stop_ttl_secs=900,
    )


def created_from_snapshot(create: Callable[..., Any]) -> Any:
    return create("ubuntu", from_snapshot=SNP, env_json='{"A": "b"}', no_auto_stop=True)


def forked_stack(fork: Callable[..., Any]) -> Any:
    return fork(
        "app-dev", "app-pr", snapshot=WARM_STACK, max_lifetime_secs=600, auto_stop_ttl_secs=900, labels={"a": "b"}, timeout_secs=70
    )


def booted(boot: Callable[..., Any]) -> Any:
    return boot(CONFIG, name="app-pr", timeout_secs=60, poll_interval_secs=2, rollback_on_error=False, auto_stop_ttl_secs=900)


def client_rows(folder: Path) -> tuple[Row, ...]:
    return (
        lambda client: client.healthz(),
        lambda client: created(client.create_sandbox),
        lambda client: created_from_snapshot(client.create_sandbox),
        lambda client: created(client.sandbox),
        lambda client: created_from_snapshot(client.sandbox),
        lambda client: client.get_sandbox("sbx/odd name", include_placement=True),
        lambda client: client.list_sandboxes(limit=2, live=True, labels={"a": "b c"}, arch="arm64"),
        lambda client: client.resize_sandbox(SBX, "m", reason="more"),
        lambda client: client.exec_sandbox(SBX, "echo é", timeout_secs=5, check=True),
        lambda client: client.exec_sandbox(SBX, "serve", detach=True, log_file="/tmp/serve.log"),
        lambda client: client.upload_file(SBX, os.devnull, "/workspace/file", timeout_secs=600),
        lambda client: client.write_file(SBX, "/workspace/file", "é", mode=0o600, timeout_secs=600),
        lambda client: client.read_file(SBX, "/workspace/file", timeout_secs=600),
        lambda client: client.download_file(SBX, "/workspace/file", folder / "downloaded", timeout_secs=600),
        lambda client: client.ps(SBX, sort="cpu", limit=2),
        lambda client: client.screenshot(SBX, display=":1", save_to=folder / "screen.png"),
        lambda client: client.snapshot_sandbox(SBX, label="warm"),
        lambda client: client.restore_sandbox(
            SNP, name="copy", size="s", extra_hosts={"db": "10.0.0.2"}, labels={"a": "b"}, max_lifetime_secs=600, auto_stop_ttl_secs=900
        ),
        lambda client: client.restore_sandbox(SNP, allow_cold_start=True, no_auto_stop=True),
        lambda client: client.fork_sandbox(
            SBX, count=2, extra_hosts={"db": "10.0.0.2"}, labels={"a": "b"}, max_lifetime_secs=600, auto_stop_ttl_secs=900
        ),
        lambda client: client.fork_sandbox(SBX, snapshot_id=SNP, no_auto_stop=True),
        lambda client: client.destroy_sandbox(SBX),
        lambda client: client.stop_sandbox(SBX),
        lambda client: client.resume_sandbox(SBX, auto_stop_ttl_secs=600),
        lambda client: client.resume_sandbox(SBX, no_auto_stop=True),
        lambda client: client.extend_sandbox(SBX, hours=2),
        lambda client: client.extend_sandbox(SBX, auto_stop_ttl_secs=600),
        lambda client: client.extend_sandbox(SBX, no_auto_stop=True),
        lambda client: client.list_events(sandbox_id=SBX, kind="sandbox.resized", limit=3),
        lambda client: client.create_network_policy(
            "web", selector={"a": "b"}, egress_allow=["pypi.org"], egress_deny=["example.com"], allow_default_egress=False
        ),
        lambda client: client.create_network_policy("web", all_sandboxes=True),
        lambda client: client.list_network_policies(),
        lambda client: client.delete_network_policy("npol_01test"),
        lambda client: client.create_secret_binding("key", "API_KEY", "value", selector={"a": "b"}),
        lambda client: client.create_secret_binding("key", "API_KEY", "value", all_sandboxes=True),
        lambda client: client.list_secret_bindings(),
        lambda client: client.delete_secret_binding("sbind_01test"),
        lambda client: client.list_stacks(),
        lambda client: client.snapshot_stack("app-dev", label="warm", timeout_secs=70),
        lambda client: forked_stack(client.fork_stack),
        lambda client: client.fork_stack("app-dev", "app-pr", no_auto_stop=True),
        lambda client: forked_stack(client.forked_stack),
        lambda client: client.forked_stack("app-dev", "app-pr", no_auto_stop=True),
        lambda client: client.destroy_stack("app-dev"),
        lambda client: booted(client.stack_up),
        lambda client: client.stack_up(CONFIG, no_auto_stop=True),
        lambda client: booted(client.stack_from_toml),
        lambda client: client.stack_from_toml(CONFIG, no_auto_stop=True),
        lambda client: client.list_snapshots(limit=2, arch="amd64"),
        lambda client: client.get_snapshot(SNP),
        lambda client: client.delete_snapshot(SNP),
        lambda client: client.list_images(limit=2, arch="amd64"),
        lambda client: client.register_image("mine", "/kernel", "/rootfs", arch="x86_64", digest=f"sha256:{'a' * 64}"),
        lambda client: client.list_runner_pools(repo="acme/my-app"),
        lambda client: client.create_runner_pool(
            "ci-pool",
            "acme/my-app",
            ["fast"],
            "ubuntu",
            snapshot_id=SNP,
            max_concurrency=2,
            size="s",
            extra_hosts={"db": "10.0.0.2"},
        ),
        lambda client: client.set_runner_pool_warm_snapshot("ci-pool", SNP),
        lambda client: client.clear_runner_pool_warm_snapshot("ci-pool"),
        lambda client: client.delete_runner_pool("ci-pool"),
        lambda client: client.mcp_request("tools/list", {"cursor": "a"}, request_id=7),
        lambda client: client.mcp_list_tools(),
        lambda client: client.mcp_call_tool("clona_list_sandboxes", {"limit": 1}),
    )


def sandbox_rows(folder: Path) -> tuple[Row, ...]:
    return (
        lambda sandbox: sandbox.refresh(include_placement=True),
        lambda sandbox: sandbox.exec("true", timeout_secs=5, check=True),
        lambda sandbox: sandbox.exec("serve", detach=True, log_file="/tmp/serve.log"),
        lambda sandbox: sandbox.upload(os.devnull, "/workspace/file", timeout_secs=600),
        lambda sandbox: sandbox.download("/workspace/file", folder / "downloaded", timeout_secs=600),
        lambda sandbox: sandbox.write_file("/workspace/file", "é", mode=0o600, timeout_secs=600),
        lambda sandbox: sandbox.read_file("/workspace/file", timeout_secs=600),
        lambda sandbox: sandbox.ps(sort="mem", limit=1),
        lambda sandbox: sandbox.screenshot(display=":1", save_to=folder / "screen.png"),
        lambda sandbox: sandbox.resize("m", reason="more"),
        lambda sandbox: sandbox.snapshot(label="warm"),
        lambda sandbox: sandbox.fork(
            count=2, extra_hosts={"db": "10.0.0.2"}, labels={"a": "b"}, max_lifetime_secs=600, auto_stop_ttl_secs=900
        ),
        lambda sandbox: sandbox.fork(snapshot_id=SNP, no_auto_stop=True),
        lambda sandbox: sandbox.stop(),
        lambda sandbox: sandbox.resume(auto_stop_ttl_secs=600),
        lambda sandbox: sandbox.resume(no_auto_stop=True),
        lambda sandbox: sandbox.extend(hours=1),
        lambda sandbox: sandbox.extend(auto_stop_ttl_secs=600),
        lambda sandbox: sandbox.extend(no_auto_stop=True),
        lambda sandbox: sandbox.destroy(),
    )


def forked_stack_rows(folder: Path) -> tuple[Row, ...]:
    return (
        lambda stack: stack.snapshot(label="warm"),
        lambda stack: stack.fork("app-pr"),
        lambda stack: stack.destroy(),
    )


def stack_rows(folder: Path) -> tuple[Row, ...]:
    return (
        lambda stack: stack.exec("web", "true", timeout_secs=5, check=True),
        lambda stack: stack.exec("web", "serve", detach=True, log_file="/tmp/serve.log"),
        lambda stack: stack.ps("web", sort="mem", limit=1),
        lambda stack: stack.screenshot("web", display=":1", save_to=folder / "screen.png"),
        *forked_stack_rows(folder),
    )


class ParityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.server = MockControlServer()
        self.addCleanup(self.server.close)
        self.server.run_command = self._run_command
        self.traceparent = f"00-{'a' * 32}-{'b' * 16}-01"
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    @staticmethod
    def _run_command(command: str) -> dict[str, Any]:
        """Answers the commands that read a file, which holds ``hello``."""
        if "head -c" in command:
            return {"stdout": f"{hashlib.sha256(b'hello').hexdigest()}  -\n5\n9\n640\nAbCdEf\n"}
        return {"stdout": "aGVsbG8=\n"} if command.startswith("dd ") else {}

    def _open_sync(self, open_target: Row) -> Any:
        return open_target(ClonaClient("sk-test-key", endpoint=self.server.url, traceparent=self.traceparent))

    def _play_async(self, play: Row) -> Any:
        """What ``play``, which can be awaited, gives for an asynchronous client."""

        async def run() -> Any:
            async with AsyncClonaClient("sk-test-key", endpoint=self.server.url, traceparent=self.traceparent) as client:
                return await play(client)

        return asyncio.run(run())

    @staticmethod
    def _sync_text(text: str) -> str:
        """``text`` of the asynchronous side in the words of the synchronous one."""
        return re.sub(r"AsyncHandleContext\[(\w+)\]", r"\1", text).replace("Async", "")

    def _assert_same_signature(self, sync_function: Any, async_function: Any) -> None:
        signature = inspect.signature(async_function)
        shared = [argument for name, argument in signature.parameters.items() if name not in ASYNC_ARGUMENTS]
        self.assertEqual(self._sync_text(str(signature.replace(parameters=shared))), str(inspect.signature(sync_function)))

    def test_signatures(self) -> None:
        """No public member is on one side alone, and each has the arguments, the defaults, the result and the text of the other."""
        for sync_class, async_class in PAIRS:
            self._assert_same_signature(sync_class.__init__, async_class.__init__)
            names = {name for name in vars(sync_class) if not name.startswith("_")}
            self.assertEqual({name for name in vars(async_class) if not name.startswith("_")} - ASYNC_METHODS, names)
            for name in names:
                sync_member, async_member = vars(sync_class)[name], vars(async_class)[name]
                if isinstance(async_member, property):
                    sync_member, async_member = sync_member.fget, async_member.fget
                with self.subTest(sync_class.__name__, name=name):
                    self._assert_same_signature(sync_member, async_member)
                    # What stops a boot is an interrupt on one side and a cancellation on the other.
                    if name != "stack_up":
                        self.assertTrue(self._sync_text(str(async_member.__doc__)).startswith(str(sync_member.__doc__).rstrip()))

        self._assert_same_signature(clona.run, clona.async_run)
        self._assert_same_signature(clona.sandbox, clona.async_sandbox)

    def test_requests(self) -> None:
        """Each call sends the requests of its synchronous twin, with its time limits, and gives the same result."""
        targets: tuple[Row, ...] = (
            lambda client: client,
            lambda client: client.sandbox("ubuntu"),
            lambda client: client.stack_from_toml(CONFIG),
            lambda client: client.forked_stack("app-dev", "app-pr"),
        )
        tables = (client_rows, sandbox_rows, stack_rows, forked_stack_rows)
        for (_, async_class), open_target, table in zip(PAIRS, targets, tables, strict=True):
            rows = table(self.folder)
            self._assert_all_given(async_class, rows)
            for number, row in enumerate(rows):
                with self.subTest(async_class.__name__, row=number):
                    self._assert_same(open_target, row)

    def _assert_all_given(self, async_class: type, rows: tuple[Row, ...]) -> None:
        """Each method that sends a request has rows, which give each of its arguments."""
        given: dict[str, set[str]] = {}
        for row in rows:
            recorder = mock.MagicMock()
            row(recorder)
            [(name, arguments, options)] = recorder.method_calls
            signature = inspect.signature(vars(async_class)[name])
            bound = signature.bind(None, *arguments, **options).arguments
            names = given.setdefault(name, set())
            names.update(argument for argument, value in bound.items() if value != signature.parameters[argument].default)

        plain = {"service_host", "with_api_key", "with_traceparent"}
        if async_class is not AsyncClonaClient:
            plain.add("sandbox")
        expected: dict[str, set[str]] = {}
        for name, member in vars(async_class).items():
            if inspect.isfunction(member) and not name.startswith("_") and name not in plain | ASYNC_METHODS:
                expected[name] = set(inspect.signature(member).parameters)
        self.assertEqual(given, expected)

    def _assert_same(self, open_target: Row, row: Row) -> None:
        async def play(client: AsyncClonaClient) -> Any:
            target = open_target(client)
            if inspect.isawaitable(target):
                target = await target
            return await row(target)

        self.server.requests.clear()
        with mock.patch.object(StackBoot, "from_config", side_effect=StackBoot.from_config) as boots:
            with self._time_limits(UrllibTransport) as sync_limits:
                expected = row(self._open_sync(open_target))
            expected_played = self._played(sync_limits, boots)
            self.assertTrue(expected_played[0])

            with self._time_limits(HttpxTransport) as async_limits:
                result = self._play_async(play)
            played = self._played(async_limits, boots)

        self.assertEqual(played, expected_played)
        if type(result) is not type(expected):
            # A handle, of which both sides hold the same record.
            result, expected = (
                {name: value for name, value in vars(handle).items() if name not in {"_client", "_owns_client"}} for handle in (result, expected)
            )
        self.assertEqual(CHOSEN_NAME.sub("ANY", repr(result)), CHOSEN_NAME.sub("ANY", repr(expected)))

    @staticmethod
    @contextlib.contextmanager
    def _time_limits(transport: type) -> Iterator[list[int]]:
        """The seconds that each request sent by ``transport`` meanwhile waits for its answer, rounded up."""
        send = vars(transport)["send"]
        limits: list[int] = []

        def measured_send(self: Any, request: Request) -> Any:
            limits.append(math.ceil(request.effective_timeout_secs(60)))
            return send(self, request)

        with mock.patch.object(transport, "send", measured_send):
            yield limits

    def _played(self, time_limits: list[int], boots: mock.Mock) -> tuple[Any, ...]:
        """What was sent, how long each answer was waited for, how stacks were booted and which files were written."""
        requests = []
        for request in self.server.requests:
            headers = {name: request.headers.get(name) for name in ("accept", "authorization", "content-type", "traceparent")}
            requests.append((request.method, request.path, request.query, headers, request.body))
        self.server.requests.clear()

        options = [call.kwargs for call in boots.call_args_list]
        boots.reset_mock()

        files = []
        for path in sorted(self.folder.iterdir()):
            files.append((path.name, path.stat().st_mode, path.read_bytes()))
            path.unlink()
        return json.loads(CHOSEN_NAME.sub("ANY", json.dumps(requests))), time_limits, options, files

    def test_properties(self) -> None:
        """What a client or a handle holds is what its synchronous twin does."""
        targets: tuple[tuple[Row, tuple[Row, ...]], ...] = (
            (lambda client: client, ()),
            (lambda client: client.sandbox("ubuntu", arch="x86_64", cpu_features=["avx2"]), ()),
            (lambda client: client.stack_from_toml(CONFIG), (lambda stack: stack.service_host("web"), lambda stack: stack.sandbox("web"))),
            (lambda client: client.forked_stack("app-dev", "app-pr"), (lambda stack: stack.service_host("web"),)),
        )
        for (sync_class, async_class), (open_target, reads) in zip(PAIRS, targets, strict=True):

            async def open_async(client: AsyncClonaClient, open_target: Row = open_target) -> Any:
                target = open_target(client)
                return await target if inspect.isawaitable(target) else target

            sync_target, async_target = self._open_sync(open_target), self._play_async(open_async)
            for name, member in vars(async_class).items():
                if isinstance(member, property) and name != "client":
                    with self.subTest(async_class.__name__, name=name):
                        value, expected = member.__get__(async_target), vars(sync_class)[name].__get__(sync_target)
                        self.assertEqual(CHOSEN_NAME.sub("ANY", repr(value)), CHOSEN_NAME.sub("ANY", repr(expected)))
            for read in reads:
                self.assertEqual(CHOSEN_NAME.sub("ANY", repr(read(async_target))), CHOSEN_NAME.sub("ANY", repr(read(sync_target))))

    def test_refusals(self) -> None:
        """What the synchronous client refuses or raises, the asynchronous one does with the same words."""

        def refuse() -> None:
            self.server.next_error = (409, "conflict", "no", False)

        def cut() -> None:
            self.server.next_cut_status = 500

        rows: tuple[tuple[str, Row, Callable[[], None]], ...] = (
            ("argument", lambda client: client.exec_sandbox(SBX, "true", timeout_secs=0), lambda: None),
            ("check and detach", lambda client: client.exec_sandbox(SBX, "true", detach=True, check=True), lambda: None),
            ("empty id", lambda client: client.stop_sandbox(" "), lambda: None),
            ("copy in no time", lambda client: client.write_file(SBX, "/workspace/file", "", timeout_secs=0), lambda: None),
            ("read in less", lambda client: client.read_file(SBX, "/workspace/file", timeout_secs=-1), lambda: None),
            ("upload in a NaN", lambda client: client.upload_file(SBX, os.devnull, "/workspace/file", timeout_secs=math.nan), lambda: None),
            ("refused", lambda client: client.resize_sandbox(SBX, "m"), refuse),
            ("cut", lambda client: client.create_sandbox("ubuntu"), cut),
        )
        for label, row, prepare in rows:
            with self.subTest(label):
                prepare()
                expected = self._raised(lambda row=row: self._open_sync(row))
                prepare()
                raised = self._raised(lambda row=row: self._play_async(row))

                self.assertEqual(raised, expected)

    def test_leftover(self) -> None:
        """A block whose destroy is refused names what is left, in a note of the error that it raises."""

        def end_sync(open_target: Row, block_error: Exception | None, client: Any) -> None:
            with open_target(client):
                self.server.next_error = (403, "permission_denied", "no", False)
                if block_error is not None:
                    raise block_error

        async def end_async(open_target: Row, block_error: Exception | None, client: Any) -> None:
            async with open_target(client):
                self.server.next_error = (403, "permission_denied", "no", False)
                if block_error is not None:
                    raise block_error

        for open_target, what, method in (
            (lambda client: client.sandbox("ubuntu"), "Sandbox sbx_01TESTSANDBOX0000000000000", "destroy_sandbox"),
            (lambda client: client.stack_from_toml(CONFIG), "Stack app-dev", "destroy_stack"),
            (lambda client: client.forked_stack("app-dev", "app-pr"), "Stack app-pr", "destroy_stack"),
        ):
            for play, end in ((self._open_sync, end_sync), (self._play_async, end_async)):
                for expected in (KeyError, clona.PermissionDeniedError):
                    with self.subTest(what, client=play.__name__, raised=expected.__name__):
                        block_error = KeyError("of the block") if expected is KeyError else None

                        with self.assertRaises(expected) as raised:
                            play(partial(end, open_target, block_error))

                        self.assertEqual(raised.exception.__notes__, [f"{what} was not destroyed (no): destroy it with `{method}()`."])

    def test_copy_timeout(self) -> None:
        """A copy ends at its time limit while the API is silent, and a note names the temporary files that it could not remove."""
        there = self.folder / "there"
        there.write_bytes(b"content")
        remote = str(self.folder / "remote")

        def read(client: Any) -> Any:
            return client.read_file(SBX, str(there), timeout_secs=0.5)

        def upload(client: Any) -> Any:
            return client.upload_file(SBX, there, remote, timeout_secs=0.5)

        for label, copy, silent, note in (
            ("read", read, ("dd if=",), None),
            ("upload", upload, ("printf ",), None),
            ("removal after a read", read, ("dd if=", "rm "), "/tmp/.clona-cp-dl."),
            ("removal after an upload", upload, ("printf ", "rm "), "/tmp/.clona-cp."),
        ):
            for play in (self._open_sync, self._play_async):
                with self.subTest(label, client=play.__name__), self._silent(silent) as commands:
                    began = time.monotonic()

                    with self.assertRaises(clona.TimeoutError) as raised:
                        play(copy)

                    # The wait of one request alone is over a minute.
                    self.assertLess(time.monotonic() - began, 20)
                    self.assertEqual(raised.exception.code, "timeout")
                    self.assertTrue(commands[-1].startswith("rm "))
                    notes = vars(raised.exception).get("__notes__", [])
                    self.assertEqual(len(notes), 0 if note is None else 1)
                    if note is not None:
                        self.assertIn(note, notes[0])

    def test_copy_removal_timeout(self) -> None:
        """A copy that has arrived is no error when the API is silent at the removal of its temporary files."""
        there = self.folder / "there"
        for play in (self._open_sync, self._play_async):
            with self.subTest(play.__name__), self._silent(("rm ",)):
                play(lambda client: client.write_file(SBX, str(there), "content", timeout_secs=30))

                self.assertEqual(there.read_text(), "content")
                there.unlink()

    def test_copy_connection_timeout(self) -> None:
        """The time of a copy counts while its connection opens: the addresses of the API share it, and the answer has what is left."""
        with self._full_listener() as full, self._silent(("mkdir ", "rm ")):
            for label, address, count, resolution_secs, timeout_secs, most_secs in (
                ("addresses that drop packets", full, 8, 0, 1, 5),
                ("slow name resolution", self.server.server.server_address, 1, 2, 2.5, 4),
            ):
                for client_class in PAIRS[0]:
                    places = [(socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", address)] * count
                    # The removal of the files resolves the name again, at once.
                    resolver = mock.Mock(side_effect=self._slow_first(resolution_secs, places))
                    with self.subTest(label, client=client_class.__name__), mock.patch.object(socket, "getaddrinfo", resolver):
                        began = time.monotonic()

                        with self.assertRaises(clona.TimeoutError):
                            self._write_file(client_class, f"http://localhost:{address[1]}", timeout_secs)

                        self.assertLess(time.monotonic() - began, most_secs)
                        resolver.assert_called()

    @staticmethod
    def _slow_first(secs: float, answer: Any) -> Callable[..., Any]:
        """A function that gives ``answer``, after ``secs`` the first time."""
        delays = iter((secs,))

        def give(*_: Any, **__: Any) -> Any:
            time.sleep(next(delays, 0))
            return answer

        return give

    def test_copy_place_timeout(self) -> None:
        """The time of a copy counts while the other calls of an asynchronous client have all its connections."""

        async def write_beside(commands: list[str]) -> None:
            async with AsyncClonaClient("sk-test-key", endpoint=self.server.url, max_connections=1) as client:
                held = asyncio.create_task(client.exec_sandbox(SBX, "hold"))
                while not commands:
                    await asyncio.sleep(0.01)

                with self.assertRaises(clona.TimeoutError) as raised:
                    await client.write_file(SBX, "/workspace/file", "content", timeout_secs=0.5)

                self.assertEqual(len(vars(raised.exception)["__notes__"]), 1)
                held.cancel()

        with self._silent(("hold", "rm ")) as commands:
            began = time.monotonic()
            asyncio.run(write_beside(commands))

        self.assertLess(time.monotonic() - began, 20)
        self.assertEqual(commands, ["hold"])

    def test_copy_retry_timeout(self) -> None:
        """A command that is sent again has the time that is left then, and not that of its first try."""
        for play in (self._open_sync, self._play_async):
            asked: list[int] = []

            def refuse_late(command: str, asked: list[int] = asked) -> Any:
                asked.append(self.server.requests[-1].body["timeout_secs"])
                if len(asked) > 1:
                    return {"stdout": ""}
                time.sleep(1.2)
                return 503, {"code": "unavailable", "message": "try again", "retryable": True}

            with self.subTest(play.__name__), mock.patch.object(self.server, "run_command", refuse_late):
                play(lambda client: client.write_file(SBX, "/workspace/file", "content", timeout_secs=30))

                self.assertEqual(asked[0], 30)
                self.assertLess(asked[1], 30)

    @staticmethod
    def _write_file(client_class: type, endpoint: str, timeout_secs: float) -> None:
        async def write() -> None:
            async with AsyncClonaClient("sk-test-key", endpoint=endpoint) as client:
                await client.write_file(SBX, "/workspace/file", "content", timeout_secs=timeout_secs)

        if client_class is AsyncClonaClient:
            asyncio.run(write())
        else:
            ClonaClient("sk-test-key", endpoint=endpoint).write_file(SBX, "/workspace/file", "content", timeout_secs=timeout_secs)

    @contextlib.contextmanager
    def _full_listener(self) -> Iterator[tuple[str, int]]:
        """An address that drops the packets of a new connection: its queue is full."""
        with contextlib.ExitStack() as opened:
            listener = opened.enter_context(socket.create_server(("127.0.0.1", 0), backlog=0))
            address = listener.getsockname()
            for _ in range(100):
                waiting = opened.enter_context(socket.socket())
                waiting.settimeout(0.2)
                try:
                    waiting.connect(address)
                except TimeoutError:
                    yield address
                    return
            self.skipTest("this system drops no connection")

    @contextlib.contextmanager
    def _silent(self, silent: tuple[str, ...]) -> Iterator[list[str]]:
        """The commands sent meanwhile. This machine's shell runs them, and those that begin with one of ``silent`` have no answer."""
        released = threading.Event()
        commands: list[str] = []

        def run_command(command: str) -> dict[str, Any]:
            commands.append(command)
            if command.startswith(silent):
                released.wait(60)
                return {}
            done = subprocess.run(["sh", "-c", command], capture_output=True, text=True, timeout=30, check=False)
            return {"exit_code": done.returncode, "stdout": done.stdout, "stderr": done.stderr}

        self.server.run_command = run_command
        # Short only where the removal is silent: a slow machine has its time for the others.
        cleanup_secs = 0.3 if "rm " in silent else 10
        try:
            with mock.patch.object(file_commands, "_CLEANUP_TIMEOUT_SECS", cleanup_secs):
                yield commands
        finally:
            released.set()
            self.server.run_command = None

    def test_key_refused(self) -> None:
        """A key that no header can carry is refused when the client is made, by an error that names its place and never holds it."""
        for client_class in PAIRS[0]:
            made = client_class("sk-test-key", endpoint=self.server.url)
            for label, blank in (("blank", " "), ("line break", "\n"), ("tab", "\t"), ("not ASCII", "é")):
                key = f"sk-first{blank}second"
                for source, make in (
                    ("api_key", lambda key=key: client_class(key)),
                    ("api_key", lambda key=key: made.with_api_key(key)),
                    ("CLONA_API_KEY", client_class),
                ):
                    with (
                        self.subTest(client_class.__name__, key=label, source=source),
                        mock.patch.dict(os.environ, {"CLONA_API_KEY": key}),
                        self.assertRaisesRegex(clona.InvalidArgumentError, f"^{source} holds a blank, ") as raised,
                    ):
                        make()

                    error = raised.exception
                    self.assertIsNone(error.__cause__)
                    self.assertIsNone(error.__context__)
                    said = f"{error!r} {error.details} {''.join(traceback.format_exception_only(error))}"
                    self.assertNotIn("first", said)
                    self.assertNotIn("second", said)

            self.assertEqual(client_class("  sk-test-key\n", endpoint=self.server.url).api_key, "sk-test-key")

    def _raised(self, call: Callable[[], Any]) -> tuple[type, str, str, int | None, bool]:
        """What ``call`` raises. The words of the two HTTP libraries differ after the first colon."""
        with self.assertRaises(clona.ClonaError) as raised:
            call()
        error = raised.exception
        return type(error), str(error).split(": ")[0], error.code, error.status_code, error.is_sandbox_not_created


if __name__ == "__main__":
    unittest.main()
