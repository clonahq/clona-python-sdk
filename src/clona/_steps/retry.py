"""A call that is made again after an error that can pass."""

from __future__ import annotations

import math
import time
from collections.abc import Callable, Sequence
from typing import Any

from clona._steps.step import Call, Pause, Steps
from clona.errors import ClonaError
from clona.errors import TimeoutError as ClonaTimeoutError


def call_with_retries(run: Callable[[], Any], delays_secs: Sequence[float], deadline: float = math.inf) -> Steps[Any]:
    """Calls ``run``, and again after each of ``delays_secs`` while its error can pass. Raises the last error.

    It raises ``TimeoutError`` in place of an error that can pass once ``deadline``, of the monotonic clock, leaves no time
    for another call.
    """
    for delay_secs in (*delays_secs, None):
        try:
            return (yield Call(run, deadline))
        except ClonaError as error:
            if not error.is_transient:
                raise
            if time.monotonic() + (delay_secs or 0.0) >= deadline:
                raise ClonaTimeoutError(f"the time is over: {error}", code="timeout", retryable=True) from error
            if delay_secs is None:
                raise
        yield Pause(delay_secs)
