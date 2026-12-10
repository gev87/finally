"""FinAlly FastAPI app — market-data slice.

The DB build step (PLAN §13 step 1) replaces `InMemoryStore` with real queries exposing the same
three methods; the portfolio/watchlist/chat routers are added in later steps.
"""
from __future__ import annotations

from contextlib import asynccontextmanager

from dotenv import find_dotenv, load_dotenv

# before anything reads MASSIVE_API_KEY; real env vars win (PLAN §5)
load_dotenv(find_dotenv(usecwd=True), override=False)

from fastapi import FastAPI, Request  # noqa: E402

from app.market import (DEFAULT_TICKERS, PriceCache, create_market_data_source,  # noqa: E402
                        create_stream_router)
from app.services.tracking import TickerTracking  # noqa: E402


class InMemoryStore:
    """Stand-in for the DB layer: watchlist = defaults, no positions."""

    def __init__(self) -> None:
        self.watch: set[str] = set(DEFAULT_TICKERS)
        self.pos: set[str] = set()

    async def is_watched(self, ticker: str) -> bool:
        return ticker in self.watch

    async def has_position(self, ticker: str) -> bool:
        return ticker in self.pos

    async def tracked_tickers(self) -> set[str]:
        return self.watch | self.pos


@asynccontextmanager
async def lifespan(app: FastAPI):
    store = InMemoryStore()
    cache = PriceCache()
    source = create_market_data_source(cache)
    await source.start(await store.tracked_tickers())
    app.state.price_cache, app.state.market_source = cache, source
    app.state.tracking = TickerTracking(source, cache, store)
    try:
        yield
    finally:
        await source.stop()


app = FastAPI(title="FinAlly", lifespan=lifespan)
app.include_router(create_stream_router(lambda: app.state.price_cache))   # before static (PLAN §11)


@app.get("/api/health")
async def health(request: Request) -> dict:
    s = request.app.state
    return {"status": "ok", "market_source": s.market_source.name,
            "tickers_cached": len(s.price_cache), "db": "ok"}
