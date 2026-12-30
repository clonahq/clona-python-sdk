"""Checks of ``clona.run`` and ``clona.sandbox``, and of the same for asyncio, against an API that runs sandboxes.

    CLONA_API_KEY=... CLONA_ENDPOINT=... python live_shortcuts.py [sync | async]

tests the installed package and needs no other file: both parts, or the one that is named. ``async`` alone needs the extra
``async`` of the package. It prints a line per check, ``CHECK name | what was read``, and exits with 0 when every check
holds. No other program may start a sandbox on the account meanwhile: the last check is that none is left.

Not checked here: the address of a port that a sandbox serves, an API over TLS, and the snapshot of a sandbox.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import io
import platform
import random
import re
import runpy
import stat
import sys
import tempfile
import time
from contextlib import redirect_stdout
from importlib.metadata import metadata
from pathlib import Path
from typing import Any, TypeAlias

import clona

COPY_BYTES = 3 * 1024 * 1024
TEXT = "it's 5 €, \"$HOME\" `id`\n\n"
_EXAMPLE = re.compile(r"```python\n(.*?)```", re.DOTALL)

AnyHandle: TypeAlias = "clona.SandboxHandle | clona.AsyncSandboxHandle"


class Checks:
    """The checks of one play, and the sandboxes that were live before it."""

    def __init__(self) -> None:
        self.failed: list[str] = []
        self._client = clona.ClonaClient()
        self._before = self._live_ids()

    def add(self, name: str, read: str, is_good: bool) -> None:
        print(f"CHECK {name} | {read}", flush=True)
        if not is_good:
            self.failed.append(name)

    def add_terminated(self, name: str, sbx: AnyHandle) -> None:
        status = self._client.get_sandbox(sbx.sandbox_id).status
        self.add(name, f"{sbx.sandbox_id} {status}", status == "terminated")

    def add_copy(self, name: str, source: Path, kept: str, copy: Path) -> None:
        """A file sent, whose SHA-256 the sandbox says to be ``kept``, and what was downloaded of it."""
        sent = hashlib.sha256(source.read_bytes()).hexdigest()
        received = hashlib.sha256(copy.read_bytes()).hexdigest()
        mode = stat.S_IMODE(copy.stat().st_mode)
        self.add(f"SHA-256 of {name} sent", f"{sent} here, {kept} in the sandbox", sent == kept)
        self.add(f"SHA-256 of {name} once downloaded", f"{received}, mode {mode:o}", received == sent and mode == 0o750)

    def add_times(self, name: str, started_at: float, uploaded_at: float, downloaded_at: float) -> None:
        upload_secs, download_secs = uploaded_at - started_at, downloaded_at - uploaded_at
        self.add(name, f"{COPY_BYTES} bytes: upload {upload_secs:.1f} s, download {download_secs:.1f} s", True)

    def add_left(self, name: str) -> None:
        left = self._live_ids() - self._before
        self.add(name, ", ".join(sorted(left)) or "none", not left)

    def _live_ids(self) -> set[str]:
        return {sandbox.sandbox_id for sandbox in self._client.list_sandboxes(live=True)}

    @staticmethod
    def write_source(folder: str) -> Path:
        """A file to send, with permission bits of its own."""
        source = Path(folder) / "source"
        source.write_bytes(random.Random(1).randbytes(COPY_BYTES))
        source.chmod(0o750)
        return source

    @staticmethod
    def play_example(example: str) -> tuple[str, dict[str, Any]]:
        """What the example prints, and the names it leaves."""
        printed = io.StringIO()
        with tempfile.TemporaryDirectory() as folder:
            program = Path(folder) / "example.py"
            program.write_text(example, encoding="utf-8")
            with redirect_stdout(printed):
                names = runpy.run_path(str(program))
        return printed.getvalue(), names


class LiveShortcuts:
    """Plays the first two examples of ``readme`` word for word, then what they leave out, with the environment's key."""

    def __init__(self, readme: str) -> None:
        self._run_example, self._sandbox_example = _EXAMPLE.findall(readme)[:2]
        self._checks = Checks()

    def play(self) -> list[str]:
        """The names of the checks that do not hold, once all are printed. An error of the SDK ends the play."""
        self._play_examples()
        self._play_sandbox()
        self._play_error_in_block()
        self._checks.add_left("sandboxes left")
        return self._checks.failed

    def _play_examples(self) -> None:
        printed, _ = self._checks.play_example(self._run_example)
        self._checks.add("first example", repr(printed), printed.startswith("Python 3."))

        printed, names = self._checks.play_example(self._sandbox_example)
        self._checks.add("second example", repr(printed), printed.split() == ["hello"])
        self._checks.add_terminated("second example's sandbox", names["sbx"])

    def _play_sandbox(self) -> None:
        with clona.sandbox() as sbx:
            chosen = sbx.sandbox
            hours = ((chosen.expires_at_secs or 0) - time.time()) / 3600
            read = f"image {chosen.image}, size {chosen.size}, {sbx.status}, destroyed in {hours:.1f} h at the latest"
            self._checks.add("choices", read, chosen.image == "ci-runner" and sbx.status == "running" and 23.5 < hours < 24.5)

            self._check_failed_command(sbx)
            self._check_text(sbx)
            self._check_copy(sbx)
        self._checks.add_terminated("end of the block", sbx)

    def _play_error_in_block(self) -> None:
        raised = "nothing"
        sbx = clona.sandbox()
        try:
            with sbx:
                raise LookupError("an error of the caller")
        except LookupError as error:
            raised = str(error)
        self._checks.add("error in the block", raised, raised == "an error of the caller")
        self._checks.add_terminated("end of the block that raised", sbx)

    def _check_failed_command(self, sbx: clona.SandboxHandle) -> None:
        try:
            result = sbx.exec("echo 'no such order' >&2; exit 3", check=True)
        except clona.CommandFailedError as error:
            is_told = error.result.exit_code == 3 and "no such order" in str(error)
            self._checks.add("failed command", repr(str(error)), is_told)
        else:
            self._checks.add("failed command", f"no error, exit code {result.exit_code}", False)

    def _check_text(self, sbx: clona.SandboxHandle) -> None:
        sbx.write_file("/workspace/notes/a text.txt", TEXT)
        printed = sbx.exec("cat '/workspace/notes/a text.txt'", check=True).stdout
        content = sbx.read_file("/workspace/notes/a text.txt")
        self._checks.add("text written and read", repr(content.decode()), content.decode() == printed == TEXT)

    def _check_copy(self, sbx: clona.SandboxHandle) -> None:
        with tempfile.TemporaryDirectory() as folder:
            source, copy = self._checks.write_source(folder), Path(folder) / "copy"
            started_at = time.monotonic()
            sbx.upload(source, "/workspace/data/copy")
            uploaded_at = time.monotonic()
            sbx.download("/workspace/data/copy", copy)
            downloaded_at = time.monotonic()

            kept = sbx.exec("sha256sum < /workspace/data/copy", check=True).stdout.split()[0]
            self._checks.add_copy("a file", source, kept, copy)
        self._checks.add_times("time", started_at, uploaded_at, downloaded_at)


class LiveAsyncShortcuts:
    """The same for asyncio: the two examples of its section of ``readme``, the second with two sandboxes at once."""

    def __init__(self, readme: str) -> None:
        self._shortcuts_example, tasks_example = _EXAMPLE.findall(readme.partition("\n## Asyncio\n")[2])[:2]
        if "range(20)" not in tasks_example:
            raise ValueError("the second example of asyncio has no `range(20)`: it would not start two sandboxes")
        self._tasks_example = tasks_example.replace("range(20)", "range(2)")
        self._checks = Checks()

    def play(self) -> list[str]:
        """The names of the checks that do not hold, once all are printed. An error of the SDK ends the play."""
        self._play_examples()
        asyncio.run(self._play_sandbox())
        asyncio.run(self._play_cancelled_calls())
        self._checks.add_left("async: sandboxes left")
        return self._checks.failed

    def _play_examples(self) -> None:
        printed, _ = self._checks.play_example(self._shortcuts_example)
        self._checks.add("async: first example", repr(printed), printed.startswith("Python 3.") and printed.endswith("\nhello\n\n"))

        try:
            printed, _ = self._checks.play_example(self._tasks_example)
        except ExceptionGroup as errors:
            # The error of one of its tasks: the caller tells an API with no room by it.
            raise errors.exceptions[0] from errors
        self._checks.add("async: second example", repr(printed), sorted(printed.split()) == ["0", "1", "part", "part"])

    async def _play_sandbox(self) -> None:
        async with clona.async_sandbox() as sbx:
            await sbx.write_file("/workspace/notes/a text.txt", TEXT)
            content = await sbx.read_file("/workspace/notes/a text.txt")
            self._checks.add("async: text written and read", repr(content.decode()), content.decode() == TEXT)

            with tempfile.TemporaryDirectory() as folder:
                source, copy = self._checks.write_source(folder), Path(folder) / "copy"
                started_at = time.monotonic()
                await sbx.upload(source, "/workspace/data/copy")
                uploaded_at = time.monotonic()
                await sbx.download("/workspace/data/copy", copy)
                downloaded_at = time.monotonic()

                kept = (await sbx.exec("sha256sum < /workspace/data/copy", check=True)).stdout.split()[0]
                self._checks.add_copy("a file (async)", source, kept, copy)
            self._checks.add_times("async: time", started_at, uploaded_at, downloaded_at)
        self._checks.add_terminated("async: end of the block", sbx)

    async def _play_cancelled_calls(self) -> None:
        """A call that is cancelled ends long before its command would, and its sandbox is destroyed."""
        # The create of a sandbox takes longer than the first.
        for limit_secs in (0.05, 15):
            started_at = time.monotonic()
            outcome = "not cancelled"
            try:
                async with asyncio.timeout(limit_secs):
                    await clona.async_run("sleep 300", timeout_secs=600)
            except TimeoutError:
                outcome = "cancelled"
            secs = time.monotonic() - started_at
            name = f"async: cancelled after {limit_secs} s"
            self._checks.add(name, f"{outcome}, ended after {secs:.1f} s", outcome == "cancelled" and secs < 120)
            self._checks.add_left(f"{name}: sandboxes left")


def main() -> int:
    parser = argparse.ArgumentParser(description="Checks the installed package against an API that runs sandboxes.")
    parser.add_argument("part", nargs="?", choices=("sync", "async"), help="the part to play, both without it")
    part = parser.parse_args().part

    package = metadata("clona")
    print(f"CHECK package | clona {package['Version']}, Python {platform.python_version()}", flush=True)
    failed = []
    if part != "async":
        failed += LiveShortcuts(package["Description"]).play()
    if part != "sync":
        failed += LiveAsyncShortcuts(package["Description"]).play()
    if failed:
        print(f"these checks do not hold: {', '.join(failed)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
