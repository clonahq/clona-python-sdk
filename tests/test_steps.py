"""Tests of how the client plays the steps of a flow, with no request."""

from __future__ import annotations

import contextlib
import gc
import os
import signal
import sys
import threading
import time
import unittest
from collections.abc import Generator
from functools import partial
from pathlib import Path
from typing import Any

TESTS = str(Path(__file__).resolve().parent)
if TESTS not in sys.path:
    sys.path.insert(0, TESTS)

from harness import branch  # noqa: E402

from clona import ClonaClient, InvalidArgumentError, TimeoutError, UnavailableError  # noqa: E402
from clona._steps.retry import call_with_retries  # noqa: E402
from clona._steps.step import Call, Pause, Together  # noqa: E402


class StepTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = ClonaClient("sk-test-key", endpoint="http://127.0.0.1:1")
        # A run started with SIGINT ignored, as a script's background job is, has no handler that raises.
        self.addCleanup(signal.signal, signal.SIGINT, signal.signal(signal.SIGINT, signal.default_int_handler))

    def test_pause_ended(self) -> None:
        """A pause ends as soon as its event is set."""
        ended = threading.Event()
        ended.set()

        def flow() -> Generator[Pause, Any, None]:
            yield Pause(5, ended)

        started = time.monotonic()
        self.client._play(flow())

        self.assertLess(time.monotonic() - started, 2)

    def test_retry_deadline(self) -> None:
        """A call is made again only when its deadline leaves the time for it. Without one, the last error is the call's own."""
        passing = UnavailableError("no", code="unavailable", retryable=True)
        refused = InvalidArgumentError("no", code="invalid_argument")
        for label, error, delays_secs, left_secs, raised in (
            ("time left", passing, (0.25,), 60, None),
            ("no time for the delay", passing, (0.25,), 0.1, TimeoutError),
            ("last call, time over", passing, (), 0, TimeoutError),
            ("last call, time left", passing, (), 60, UnavailableError),
            ("cannot pass", refused, (0.25,), 0, InvalidArgumentError),
        ):
            with self.subTest(label):
                flow = call_with_retries(lambda: None, delays_secs, time.monotonic() + left_secs)
                next(flow)
                if raised is None:
                    self.assertEqual(flow.throw(error), Pause(0.25))
                    continue

                with self.assertRaises(raised) as caught:
                    flow.throw(error)

                self.assertIs(caught.exception if raised is not TimeoutError else caught.exception.__cause__, error)

    def test_together_order(self) -> None:
        """The results are in the order of the branches, whichever ends first."""
        second_ended = threading.Event()

        def flow() -> Generator[Together, Any, Any]:
            first = branch(partial(second_ended.wait, 10), lambda: "first")
            second = branch(lambda: "second", lambda: second_ended.set() or "second")
            return (yield Together([first, second], 2))

        self.assertEqual(self.client._play(flow()), ["first", "second"])

    @unittest.skipUnless(os.name == "posix", "needs a signal sent to a thread")
    def test_together_error(self) -> None:
        """After an error, a branch that waits for its turn never begins, and ``on_error`` is played before the end of the others."""
        on_error_played = threading.Event()
        begun: list[str] = []
        main_thread = threading.get_ident()

        def interrupt_once(number: int, frame: Any) -> None:
            signal.signal(signal.SIGINT, signal.SIG_IGN)
            raise KeyboardInterrupt

        def interrupt() -> None:
            # Sent again until it is seen: a signal that comes just before a thread waits does not wake it.
            for _ in range(200):
                signal.pthread_kill(main_thread, signal.SIGINT)
                if on_error_played.wait(0.05):
                    return

        def flow() -> Generator[Together, Any, Any]:
            first = branch(partial(begun.append, "first"), interrupt, lambda: begun.append(str(on_error_played.wait(10))))
            second = branch(partial(begun.append, "second"))
            yield Together([first, second], 1, lambda: branch(on_error_played.set))

        signal.signal(signal.SIGINT, interrupt_once)
        with self.assertRaises(KeyboardInterrupt):
            self.client._play(flow())

        self.assertEqual(begun, ["first", "True"])

    def test_error_freed(self) -> None:
        """A flow that had an error, handled or not, leaves nothing for the garbage collector."""

        def refuse() -> None:
            raise ValueError("refused")

        def handled() -> Generator[Call, Any, None]:
            with contextlib.suppress(ValueError):
                yield Call(refuse)

        def in_branch() -> Generator[Together, Any, Any]:
            return (yield Together([branch(refuse), branch(refuse)], 2))

        self.addCleanup(gc.enable)
        for label, flow in (("raised", partial(branch, refuse)), ("handled", handled), ("branch", in_branch)):
            with self.subTest(label):
                gc.collect()
                gc.disable()
                # assertRaises would clear the frames that this test looks for.
                with contextlib.suppress(ValueError):
                    self.client._play(flow())

                self.assertEqual(gc.collect(), 0)


if __name__ == "__main__":
    unittest.main()
