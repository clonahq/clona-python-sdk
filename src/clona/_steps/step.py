"""A step: what a flow of several requests asks its client to do before it goes on.

A flow is a generator. It yields a step, is sent the result of it or thrown its error, and returns the result of the flow.
It neither sends nor waits itself, so that one text serves every client.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Generator, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, TypeAlias, TypeVar

from clona._operations.operation import Operation

if TYPE_CHECKING:
    from clona.async_client import AsyncClonaClient
    from clona.client import ClonaClient

T = TypeVar("T")

AnyClient: TypeAlias = "ClonaClient | AsyncClonaClient"


class StopSignal(Protocol):
    """What tells the branches of a flow to stop: ``threading.Event``, or the same for tasks, whose ``wait`` is awaited."""

    def is_set(self) -> bool: ...

    def set(self) -> None: ...

    def wait(self, secs: float, /) -> Any: ...


@dataclass(frozen=True, slots=True)
class Call:
    """Runs ``run``, a method of the client with its arguments: one that a subclass overrides is the one that runs.

    No request of it waits for its answer past ``deadline``, of the monotonic clock.
    """

    run: Callable[[], Any]
    deadline: float = math.inf


@dataclass(frozen=True, slots=True)
class Pause:
    """Waits ``secs``, or less when ``until`` is set meanwhile."""

    secs: float
    until: StopSignal | None = None


@dataclass(frozen=True, slots=True)
class Together:
    """Plays ``branches`` at once, ``limit`` of them at a time, and answers with their results in the same order.

    The first error, in that order, is the step's own. A branch that has not begun by then never does. ``on_error`` is
    played before the branches that have begun are waited for.
    """

    branches: Sequence[Steps[Any]]
    limit: int
    on_error: Callable[[], Steps[None]] | None = None


@dataclass(frozen=True, slots=True)
class Finish:
    """Plays ``steps``, which undo what a flow has made: a cancellation of the call waits for their end.

    ``error`` is what ended the flow. A cancellation that comes meanwhile ends the call in its place, with its notes.
    """

    steps: Steps[Any]
    error: BaseException | None = None


Step: TypeAlias = Operation[Any] | Call | Pause | Together | Finish
Steps: TypeAlias = Generator[Step, Any, T]
