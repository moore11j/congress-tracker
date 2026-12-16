"""Cooperative acquisition of gates shared with synchronous request handlers."""
import asyncio
from collections import deque
import threading
import time

_queues: dict[threading.Semaphore, deque[object]] = {}
_queue_lock = threading.Lock()


async def acquire_without_blocking(semaphore, timeout: float, *, max_waiters: int | None = None) -> bool:
    deadline = time.monotonic() + max(timeout, 0)
    # Queue only admission attempts. The original semaphore owns capacity.
    # Never hold the registry lock during a wait or request.
    with _queue_lock:
        if semaphore not in _queues and semaphore.acquire(blocking=False):
            return True
        if timeout <= 0 or (max_waiters is not None and len(_queues.get(semaphore, ())) >= max_waiters):
            return False
        queue = _queues.setdefault(semaphore, deque())
        ticket = object()
        queue.append(ticket)
    try:
        while True:
            with _queue_lock:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                if queue[0] is ticket and semaphore.acquire(blocking=False):
                    return True
            await asyncio.sleep(min(0.01, remaining))
    finally:
        with _queue_lock:
            queue.remove(ticket)
            if not queue:
                del _queues[semaphore]
