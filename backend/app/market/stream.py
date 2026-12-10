"""GET /api/stream/prices: change-driven SSE over the whole PriceCache (PLAN §6, §8)."""
from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

POLL_SECONDS = 0.5
PING_SECONDS = 15.0


async def price_events(cache: PriceCache, is_disconnected: Callable[[], Awaitable[bool]], *,
                       poll: float = POLL_SECONDS, ping: float = PING_SECONDS) -> AsyncIterator[str]:
    """The SSE frames, as a plain async generator so tests can drive it without HTTP."""
    yield "retry: 1000\n\n"
    last_version, last_sent = -1, time.monotonic()      # -1: a new client gets state at once
    while not await is_disconnected():
        version, prices = cache.snapshot()
        if version != last_version:
            last_version = version
            payload = {t: u.to_dict() for t, u in prices.items()}
            yield f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"
            last_sent = time.monotonic()
        elif time.monotonic() - last_sent >= ping:
            yield ": ping\n\n"
            last_sent = time.monotonic()
        await asyncio.sleep(poll)


def create_stream_router(get_cache: Callable[[], PriceCache]) -> APIRouter:
    """`get_cache` is a callable because the cache is created in the lifespan, after import."""
    router = APIRouter()

    @router.get("/api/stream/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        return StreamingResponse(
            price_events(get_cache(), request.is_disconnected),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "Connection": "keep-alive",
                     "X-Accel-Buffering": "no"},
        )

    return router
