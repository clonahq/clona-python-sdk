"""What a cancelled task still has to do."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Sequence
from typing import TypeVar

T = TypeVar("T")


async def finish(work: Awaitable[T], error: BaseException | None = None) -> T:
    """Waits for the end of ``work``, then raises the last cancellation that came meanwhile, if one did.

    ``error`` is what ended the caller. The cancellation is raised in its place, with its notes and those of the error of
    ``work``: they name what may be left. When only a scope of anyio was cancelled, this returns, and the scope cancels the
    task at its next wait.
    """
    # Imported here, so that `import clona` needs no anyio.
    import anyio

    task = asyncio.ensure_future(work)
    cancellation: asyncio.CancelledError | None = None
    try:
        # A cancelled scope cancels its task again at each turn of the loop, unless it is shielded.
        with anyio.CancelScope(shield=True):
            while not task.done():
                try:
                    await asyncio.wait([task])
                except asyncio.CancelledError as latest:
                    cancellation = latest

        if cancellation is None:
            return task.result()
        add_notes(cancellation, error)
        if not task.cancelled():
            add_notes(cancellation, task.exception())
        raise cancellation
    finally:
        # Each holds an error, whose traceback holds this frame.
        del task, cancellation, error


def add_notes(target: BaseException, source: BaseException | None) -> None:
    """Gives ``target`` the notes of ``source``."""
    for note in _notes(source):
        target.add_note(note)


def _notes(error: BaseException | None) -> Sequence[str]:
    if error is None:
        return ()
    try:
        return tuple(error.__notes__)
    except AttributeError:
        return ()
