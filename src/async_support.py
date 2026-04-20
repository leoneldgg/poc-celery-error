"""
Copia exacta del run_async() del proyecto invbroker-hexgonal.

Tres estrategias en orden:
  1. anyio.from_thread.run()        → AnyIO worker thread (FastAPI eager mode)
  2. run_coroutine_threadsafe()     → asyncio loop corriendo (fallback eager)
  3. asyncio.run()                  → Worker Celery real (sin loop corriendo)
"""

from __future__ import annotations

import asyncio
from concurrent.futures import Future
from typing import Any, Coroutine, TypeVar

T = TypeVar("T")


def run_async(coro: Coroutine[Any, Any, T]) -> T:
    # ── Strategy 1: AnyIO worker thread ───────────────────────────────────────
    try:
        from anyio.from_thread import run as _anyio_run

        async def _awaiter() -> T:
            return await coro

        return _anyio_run(_awaiter)
    except RuntimeError:
        pass

    # ── Strategy 2: asyncio running loop ─────────────────────────────────────
    try:
        loop = asyncio.get_running_loop()
        if loop.is_running():
            future: Future[T] = asyncio.run_coroutine_threadsafe(coro, loop)
            return future.result()
    except RuntimeError:
        pass

    # ── Strategy 3: Real Celery worker — no running loop ─────────────────────
    return asyncio.run(coro)
