"""Keep background work alive until completion and observe exceptions."""
import asyncio
import logging

_pending: set[asyncio.Task] = set()


def _finished(task: asyncio.Task) -> None:
    _pending.discard(task)
    if not task.cancelled() and (error := task.exception()) is not None:
        logging.getLogger(__name__).error("Background task failed", exc_info=error)


def spawn(coro):
    task = asyncio.create_task(coro)
    _pending.add(task)
    task.add_done_callback(_finished)
    return task
