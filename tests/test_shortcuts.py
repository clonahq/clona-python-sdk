"""``clona.run`` and ``clona.sandbox``, and their asynchronous twins: what they choose, and that no sandbox outlives an error."""

from __future__ import annotations

import contextlib
import io
import os
import pickle
import re
import sys
import unittest
import warnings
from functools import partial
from pathlib import Path
from typing import Any
from unittest import mock

TESTS = str(Path(__file__).resolve().parent)
if TESTS not in sys.path:
    sys.path.insert(0, TESTS)

from fake_api import LOST, Clock, FakeApi  # noqa: E402
from live_shortcuts import LiveAsyncShortcuts  # noqa: E402

import clona  # noqa: E402
from clona import (  # noqa: E402
    ClonaClient,
    ClonaError,
    CommandFailedError,
    ConflictError,
    ExecResult,
    InternalError,
    InvalidArgumentError,
    NotFoundError,
    PermissionDeniedError,
    TimeoutError,
    TransportError,
    UnauthenticatedError,
)

NOWHERE = "http://127.0.0.1:9"
README = Path(__file__).resolve().parents[1] / "README.md"


class ShortcutsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.api = FakeApi()
        self.addCleanup(self.api.close)
        self.clock = Clock()
        environment = {"CLONA_API_KEY": "sk-test", "CLONA_ENDPOINT": self.api.url}
        for patch in (
            mock.patch.dict(os.environ, environment, clear=True),
            mock.patch("clona.client.time", self.clock),
            mock.patch("clona._steps.start_sandbox.time", self.clock),
            mock.patch("clona._steps.wait_running.time", self.clock),
        ):
            patch.start()
            self.addCleanup(patch.stop)

    def _methods(self) -> list[str]:
        return [method for method, _, _ in self.api.requests]

    def test_run(self) -> None:
        """One command needs nothing but the key: its sandbox is made, waited for and destroyed."""
        self.api.run_command = lambda command: {"stdout": f"ran {command}"}

        result = clona.run("python3 --version")

        self.assertEqual(result.stdout, "ran python3 --version")
        self.assertEqual(self._methods(), ["POST", "GET", "GET", "POST", "DELETE"])
        self.assertEqual(self.api.sandboxes, {})
        created = self.api.requests[0][2]
        self.assertEqual(set(created), {"image", "labels", "max_lifetime_secs"})
        self.assertEqual((created["image"], created["max_lifetime_secs"]), ("ci-runner", 360))

    def test_readme(self) -> None:
        """The first two examples of the README run as they are, with a key and nothing else."""
        examples = re.findall(r"```python\n(.*?)```", README.read_text(encoding="utf-8"), re.DOTALL)
        commands: list[str] = []

        def run_command(command: str) -> dict[str, Any]:
            commands.append(command)
            return {"stdout": "printed"} if command.startswith("python3 ") else {}

        self.api.run_command = run_command
        for example, command in zip(examples[:2], ("python3 --version", "python3 /workspace/app.py"), strict=True):
            with self.subTest(command), contextlib.redirect_stdout(io.StringIO()) as printed:
                exec(compile(example, str(README), "exec"), {})  # noqa: S102
                self.assertEqual(printed.getvalue(), "printed\n")
                self.assertEqual(commands[-1], command)
                self.assertEqual(self.api.sandboxes, {})

    def test_run_arguments(self) -> None:
        clona.run("true", image="ubuntu", size="m", env={"A": "b"}, timeout_secs=600)

        created, command = (body for method, _, body in self.api.requests if method == "POST")
        self.assertEqual((created["image"], created["size"], created["env_json"]), ("ubuntu", "m", '{"A": "b"}'))
        self.assertEqual(created["max_lifetime_secs"], 900)
        self.assertEqual(command, {"command": "true", "timeout_secs": 600})

    def test_key_and_endpoint(self) -> None:
        """The key and the endpoint given are used in place of those of the environment."""
        for label, call in (("run", partial(clona.run, "true")), ("sandbox", clona.sandbox)):
            with self.subTest(label), mock.patch.dict(os.environ, {"CLONA_ENDPOINT": NOWHERE}):
                self.api.authorizations.clear()
                call(api_key="sk-given", endpoint=self.api.url)
                self.assertEqual(set(self.api.authorizations), {"Bearer sk-given"})

    def test_run_rejected(self) -> None:
        """A command that would be refused is, before a sandbox is made for it."""
        for command, timeout_secs in ((" ", None), ("true", 0), ("true", 1_801)):
            with self.subTest(command=command, timeout_secs=timeout_secs), self.assertRaises(InvalidArgumentError):
                clona.run(command, timeout_secs=timeout_secs)
        self.assertEqual(self.api.requests, [])

    def test_run_failed(self) -> None:
        """The sandbox is destroyed after a command that failed or that the API did not run."""
        for label, answer, error in (
            ("exit code", {"exit_code": 3}, CommandFailedError),
            ("refused", FakeApi.refusal(500, "internal"), InternalError),
        ):
            with self.subTest(label):
                self.api.run_command = lambda command, answer=answer: answer
                with self.assertRaises(error):
                    clona.run("false", check=True)
                self.assertEqual(self.api.sandboxes, {})

    def test_run_not_destroyed(self) -> None:
        """A result is not lost when its sandbox could not be destroyed: a warning names the sandbox and its end."""
        self.api.destroy_refusals = [FakeApi.refusal(503, "unavailable", retryable=True)] * 3
        self.api.run_command = lambda command: {"stdout": "done"}

        with self.assertWarnsRegex(RuntimeWarning, "sbx_1 .* 360 seconds") as warned:
            result = clona.run("true")

        self.assertEqual(warned.filename, __file__)
        self.assertEqual(result.stdout, "done")
        self.assertEqual(self._methods().count("DELETE"), 3)

    def test_run_already_destroyed(self) -> None:
        """A sandbox that is gone when it is to be destroyed is no matter for a warning."""
        self.api.destroy_refusals = [FakeApi.refusal(404, "not_found")]
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            self.assertEqual(clona.run("true").exit_code, 0)

    def test_sandbox(self) -> None:
        """The handle holds what was chosen, its block uses a sandbox that runs, and its end destroys it."""
        with clona.sandbox() as sbx:
            self.assertEqual((sbx.status, sbx.sandbox.image, sbx.sandbox.size), ("running", "ci-runner", "s"))
            self.assertEqual(sbx.sandbox.expires_at_secs, 1_800_086_400)
            self.assertEqual((sbx.client.key_source, sbx.client.endpoint), ("CLONA_API_KEY", self.api.url))
            self.assertEqual(len(self.api.sandboxes), 1)
        self.assertEqual(self.api.sandboxes, {})

    def test_sandbox_arguments(self) -> None:
        clona.sandbox(
            "ubuntu", name="api", labels={"team": "a"}, arch="x86_64", cpu_features=["avx2"], extra_hosts={"db": "10.0.0.2"}
        )

        created = self.api.requests[0][2]
        boot_id = created["labels"].pop("clona.boot.id")
        self.assertRegex(boot_id, r"\A[0-9a-f]{32}\Z")
        self.assertEqual(
            created,
            {
                "image": "ubuntu",
                "name": "api",
                "labels": {"team": "a"},
                "arch": "x86_64",
                "cpu_features": ["avx2"],
                "extra_hosts": {"db": "10.0.0.2"},
                "max_lifetime_secs": 86_400,
            },
        )

    def test_sandbox_end(self) -> None:
        """A sandbox given no time lives a day. Any time given replaces that, and no auto-stop is ever added."""
        given: tuple[tuple[dict[str, Any], dict[str, Any]], ...] = (
            ({}, {"max_lifetime_secs": 86_400}),
            ({"max_lifetime_secs": 600}, {"max_lifetime_secs": 600}),
            ({"auto_stop_ttl_secs": 600}, {"auto_stop_ttl_secs": 600}),
            ({"no_auto_stop": True}, {"auto_stop_ttl_secs": None}),
        )
        for arguments, expected in given:
            with self.subTest(arguments=arguments):
                self.api.requests.clear()
                clona.sandbox(**arguments)
                created = self.api.requests[0][2]
                times = {name: secs for name, secs in created.items() if name.endswith("_secs")}
                self.assertEqual(times, expected)

    def test_no_key(self) -> None:
        """Without a key, the error says where one is looked for and where to get one, and nothing is sent."""
        for label, environment in (("unset", {}), ("blank", {"CLONA_API_KEY": " "})):
            for call in (clona.sandbox, lambda: clona.run("true")):
                with self.subTest(label), mock.patch.dict(os.environ, {"CLONA_ENDPOINT": self.api.url, **environment}, clear=True):
                    with self.assertRaises(UnauthenticatedError) as raised:
                        call()
                    said = str(raised.exception)
                    for place in ("the api_key argument", "CLONA_API_KEY", "https://clonahq.com/dashboard/api-keys"):
                        self.assertIn(place, said)
        self.assertEqual(self.api.requests, [])

    def test_key_source(self) -> None:
        """The client names the place of its key, a copy with another trace included."""
        for environment, argument, source in (
            ({"CLONA_API_KEY": "sk-a", "CLONA_TOKEN": "sk-b"}, None, "CLONA_API_KEY"),
            ({"CLONA_TOKEN": "sk-b"}, None, "CLONA_TOKEN"),
            ({"CLONA_API_KEY": "sk-a"}, "sk-c", "api_key"),
            ({"CLONA_API_KEY": "sk-a"}, "", None),
            ({}, None, None),
        ):
            with self.subTest(source=source), mock.patch.dict(os.environ, environment, clear=True):
                client = ClonaClient(argument)
                self.assertEqual(client.key_source, source)
                self.assertEqual(client.with_traceparent(None).key_source, source)

    def test_create_unanswered(self) -> None:
        """A sandbox whose create had no answer is looked for by the label of this call alone, also after a list that failed."""
        self.api.sandboxes["sbx_other"] = {"sandbox_id": "sbx_other", "status": "running", "labels": {"clona.boot.id": "other"}}
        self.api.create_outcome = LOST
        self.api.list_refusals = [FakeApi.refusal(503, "unavailable")]
        self.api.hidden_lists = 1

        with self.assertRaises(TransportError) as raised:
            clona.sandbox(name="mine")

        self.assertEqual(list(self.api.sandboxes), ["sbx_other"])
        self.assertEqual(self._methods(), ["POST", "GET", "GET", "GET", "DELETE"])
        self.assertIn(self.api.requests[0][2]["labels"]["clona.boot.id"], raised.exception.__notes__[0])

    def test_create_never_found(self) -> None:
        """The search ends, and the error holds the call that finds the sandbox later."""
        self.api.create_outcome = LOST
        self.api.hidden_lists = 99

        with self.assertRaises(TransportError) as raised:
            clona.sandbox()

        self.assertEqual(sum(self.clock.sleeps), 10)
        self.assertRegex(raised.exception.__notes__[0], r"list_sandboxes\(live=True, labels=\{'clona\.boot\.id': '[0-9a-f]{32}'\}\)")

    def test_create_search_limit(self) -> None:
        """Lists that take long end the search before its last one."""
        self.api.create_outcome = LOST
        self.api.hidden_lists = 99
        list_sandboxes = ClonaClient.list_sandboxes

        def list_slowly(client: ClonaClient, **arguments: Any) -> Any:
            self.clock.now += 15
            return list_sandboxes(client, **arguments)

        with mock.patch.object(ClonaClient, "list_sandboxes", list_slowly), self.assertRaises(TransportError):
            clona.sandbox()

        self.assertEqual(self._methods(), ["POST", "GET", "GET"])

    def test_create_refused(self) -> None:
        """No sandbox is looked for when none was made."""
        for label, outcome in (
            ("refused", FakeApi.refusal(429, "quota_exceeded")),
            ("no room", FakeApi.refusal(503, "unavailable", details={"sandbox_created": False})),
        ):
            with self.subTest(label):
                self.api.requests.clear()
                self.api.create_outcome = outcome
                with self.assertRaises(ClonaError) as raised:
                    clona.sandbox()
                self.assertTrue(raised.exception.is_sandbox_not_created)
                self.assertEqual(self._methods(), ["POST"])

        with self.subTest("not sent"), self.assertRaises(TransportError) as raised:
            clona.sandbox(endpoint=NOWHERE)
        self.assertTrue(raised.exception.is_sandbox_not_created)
        self.assertEqual(self.clock.sleeps, [])

    def test_create_not_json(self) -> None:
        """An argument that JSON cannot hold is refused at once: nothing was sent, so no sandbox is looked for."""
        for arguments in ({"env": {"A": Path("/x")}}, {"labels": {"A": Path("/x")}}):
            with self.subTest(arguments=arguments), self.assertRaisesRegex(InvalidArgumentError, "JSON"):
                clona.sandbox(**arguments)
        self.assertEqual((self.api.requests, self.clock.sleeps), ([], []))

    def test_start_failed(self) -> None:
        """A sandbox that does not reach ``running`` is destroyed, and the error says what it reached."""
        busy = FakeApi.refusal(503, "unavailable", retryable=True)
        for label, reads, error, code, said in (
            ("failed", [busy, ("failed", "guest_image_missing")], ClonaError, "start_failed", "failed .guest_image_missing"),
            ("suspended", ["suspended"], ClonaError, "start_failed", "suspended"),
            ("slow", ["requested"], TimeoutError, "timeout", r"\Atimed out waiting for sandbox sbx_1 to run\Z"),
            ("unread", [busy], TimeoutError, "timeout", "to run: the last read of its state failed .no: unavailable"),
            ("gone", [FakeApi.refusal(404, "not_found")], NotFoundError, "not_found", "not_found"),
        ):
            with self.subTest(label):
                self.clock.sleeps.clear()
                self.api.reads = list(reads)
                with self.assertRaisesRegex(error, said) as raised:
                    clona.sandbox()
                self.assertEqual(raised.exception.code, code)
                self.assertEqual(self.api.sandboxes, {})
                self.assertAlmostEqual(sum(self.clock.sleeps), {"failed": 0.2, "slow": 90, "unread": 90}.get(label, 0), places=1)

    def test_created_then_refused(self) -> None:
        """The refusal of a later request does not say that no sandbox was made."""
        refused = FakeApi.refusal(403, "permission_denied")
        for label, reads, answer in (("start", [refused], {}), ("command", ["running"], refused)):
            with self.subTest(label):
                self.api.reads = list(reads)
                self.api.run_command = lambda command, answer=answer: answer
                with self.assertRaises(PermissionDeniedError) as raised:
                    clona.run("true")
                self.assertFalse(raised.exception.is_sandbox_not_created)

    def test_interrupted(self) -> None:
        """An interrupt at any step leaves no sandbox."""
        create_sandbox = ClonaClient.create_sandbox

        def create_and_interrupt(client: ClonaClient, *arguments: Any, **options: Any) -> Any:
            create_sandbox(client, *arguments, **options)
            raise KeyboardInterrupt

        for label, interrupted in (
            ("create", mock.patch.object(ClonaClient, "create_sandbox", create_and_interrupt)),
            ("start", mock.patch.object(self.clock, "sleep", side_effect=[KeyboardInterrupt])),
            ("command", mock.patch.object(ClonaClient, "exec_sandbox", side_effect=KeyboardInterrupt)),
        ):
            with self.subTest(label), interrupted:
                self.api.requests.clear()
                self.api.reads = ["requested", "running"]
                with self.assertRaises(KeyboardInterrupt) as raised:
                    clona.run("true")
                self.assertEqual(self.api.sandboxes, {})
                notes = vars(raised.exception).get("__notes__", [])
                self.assertEqual([self.api.requests[0][2]["labels"]["clona.boot.id"] in note for note in notes], [True] * (label == "create"))

    def test_search_interrupted(self) -> None:
        """An interrupt while the sandbox of an unanswered create is looked for says how to find it."""
        self.api.create_outcome = LOST
        for label, interrupted in (
            ("list", mock.patch.object(ClonaClient, "list_sandboxes", side_effect=KeyboardInterrupt)),
            ("pause", mock.patch.object(self.clock, "sleep", side_effect=KeyboardInterrupt)),
        ):
            with self.subTest(label), interrupted:
                self.api.requests.clear()
                with self.assertRaises(KeyboardInterrupt) as raised:
                    clona.sandbox()
                self.assertIn(self.api.requests[0][2]["labels"]["clona.boot.id"], raised.exception.__notes__[0])

    def test_destroy_interrupted(self) -> None:
        """An interrupt while a sandbox is destroyed names it, after a command that ran and after a start that failed."""
        for label, reads in (("ran", ["running"]), ("failed", [("failed", "no reason")])):
            with self.subTest(label), mock.patch.object(ClonaClient, "destroy_sandbox", side_effect=KeyboardInterrupt):
                self.api.sandboxes.clear()
                self.api.reads = list(reads)
                with self.assertRaises(KeyboardInterrupt) as raised:
                    clona.run("true")
                self.assertRegex(raised.exception.__notes__[0], "sbx_1 may still run")

    def test_start_not_destroyed(self) -> None:
        """The error of a start names the sandbox that could not be destroyed."""
        self.api.reads = [("failed", "no reason")]
        self.api.destroy_refusals = [FakeApi.refusal(403, "permission_denied")]

        with self.assertRaises(ClonaError) as raised:
            clona.sandbox()

        self.assertRegex(raised.exception.__notes__[0], "sbx_1 was not destroyed")


class LiveShortcutsTest(unittest.TestCase):
    def test_example_count(self) -> None:
        """The live check starts two sandboxes at once, or refuses the README."""
        readme = (Path(__file__).resolve().parents[1] / "README.md").read_text(encoding="utf-8")
        with contextlib.closing(FakeApi()) as api, mock.patch.dict(os.environ, {"CLONA_API_KEY": "sk-test", "CLONA_ENDPOINT": api.url}):
            self.assertIn("range(2)", LiveAsyncShortcuts(readme)._tasks_example)
            with self.assertRaisesRegex(ValueError, "range"):
                LiveAsyncShortcuts(readme.replace("range(20)", "range(30)"))


class CommandErrorsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.api = FakeApi()
        self.addCleanup(self.api.close)
        self.api.reads = ["running"]
        self.client = ClonaClient("sk-test", endpoint=self.api.url)
        self.sandbox = self.client.sandbox("ubuntu")

    def test_check(self) -> None:
        """``check=True`` raises for a command that failed, with its code and the end of its output."""
        for label, answer, said in (
            ("exit code", {"exit_code": 2, "stderr": "no such file\n"}, "the command failed with exit code 2\nstderr: no such file"),
            ("both streams", {"exit_code": 1, "stdout": "a", "stderr": "b"}, "the command failed with exit code 1\nstderr: b\nstdout: a"),
            ("time limit", {"exit_code": 0, "timed_out": True}, "the command was ended at its time limit"),
            ("long output", {"exit_code": 1, "stdout": "x" * 2_000 + "end"}, f"the command failed with exit code 1\nstdout: {'x' * 997}end"),
        ):
            with self.subTest(label):
                self.api.run_command = lambda command, answer=answer: answer
                result = self.sandbox.exec("false")
                self.assertEqual((result.exit_code, result.has_failed), (answer["exit_code"], True))

                with self.assertRaises(CommandFailedError) as raised:
                    self.sandbox.exec("false", check=True)

                self.assertEqual(str(raised.exception), said)
                self.assertEqual((raised.exception.code, raised.exception.result.exit_code), ("command_failed", answer["exit_code"]))

        self.api.run_command = lambda command: {"stdout": "fine"}
        result = self.sandbox.exec("true", check=True)
        self.assertEqual((result.stdout, result.has_failed), ("fine", False))

    def test_check_detached(self) -> None:
        self.api.requests.clear()
        with self.assertRaises(InvalidArgumentError):
            self.sandbox.exec("true", detach=True, check=True)
        self.assertEqual(self.api.requests, [])

    def test_failed_command_pickle(self) -> None:
        """The error crosses to another process with its result and its notes."""
        error = CommandFailedError(ExecResult("sbx_a", 2, "out", "err", 1))
        error.add_note("sbx_a was not destroyed")

        copy = pickle.loads(pickle.dumps(error))

        self.assertEqual((str(copy), copy.result, copy.code), (str(error), error.result, "command_failed"))
        self.assertEqual(copy.__notes__, ["sbx_a was not destroyed"])

    def test_lifetime_exceeded(self) -> None:
        """A command that fails because its sandbox reached its maximum lifetime says so, and would fail again."""
        for label, answer in (
            ("refused", FakeApi.refusal(409, "conflict")),
            ("gone", FakeApi.refusal(404, "not_found")),
            ("server error", FakeApi.refusal(500, "internal")),
            ("not run", {"exit_code": -1, "stderr": "vm_gone"}),
            ("no end", FakeApi.refusal(504, "timeout")),
        ):
            with self.subTest(label):
                self.api.run_command = lambda command, answer=answer: answer
                self.api.reads = [("terminated", "max_lifetime_exceeded")]
                with self.assertRaisesRegex(ConflictError, "maximum lifetime.*max_lifetime_secs") as raised:
                    self.sandbox.exec("true")
                self.assertEqual(raised.exception.code, "max_lifetime_exceeded")
                self.assertFalse(raised.exception.is_transient)

    def test_lifetime_not_exceeded(self) -> None:
        """Any other failure keeps its own error or result, also when the sandbox cannot be read."""
        for label, reads in (("runs", ["running"]), ("stopped", ["suspended"]), ("unread", [FakeApi.refusal(500, "internal")])):
            with self.subTest(label):
                self.api.reads = list(reads)
                self.api.run_command = lambda command: FakeApi.refusal(409, "conflict")
                with self.assertRaises(ConflictError) as raised:
                    self.sandbox.exec("true")
                self.assertEqual(raised.exception.code, "conflict")

                self.api.run_command = lambda command: {"exit_code": -1}
                self.assertEqual(self.sandbox.exec("true").exit_code, -1)

    def test_sandbox_not_created(self) -> None:
        """Only a refusal, an error that says so or a request never sent tell that no sandbox was made."""
        for error, is_certain in (
            (InternalError("no", status_code=500, details={"sandbox_created": False}), True),
            (InternalError("no", status_code=500), False),
            (ConflictError("no", status_code=409, details={"sandbox_created": True}), False),
            (InternalError("no", status_code=500, details={"sandbox_created": None}), False),
            (ClonaError("a code this version does not know", status_code=503), False),
            (ConflictError("no", status_code=409), True),
            (TransportError("a refusal with no envelope", status_code=429), True),
            (TransportError("a cut answer", status_code=201), False),
            (TransportError("no answer"), False),
            (InvalidArgumentError("refused before it was sent"), True),
        ):
            with self.subTest(error=repr(error)):
                self.assertIs(error.is_sandbox_not_created, is_certain)


if __name__ == "__main__":
    warnings.simplefilter("error", ResourceWarning)
    unittest.main()
