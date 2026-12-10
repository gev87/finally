"""The tracked-set rule (PLAN §6): tracked == watchlist ∪ open positions. One place, one function.

Every mutation of the watchlist or of positions ends with `await tracking.sync(ticker)` in a
`finally`, success or failure, so a rejected trade or a 409 can never leave a stray ticker
tracked (REVIEW.md #3). Syncs for one ticker are serialized, so the last one to run reads the
latest committed DB state and wins.
"""
from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import Iterable
from typing import Protocol

from app.market import MarketDataError, MarketDataSource, PriceCache, PriceUpdate, TickerError

log = logging.getLogger(__name__)

QUOTE_TIMEOUT = 2.0   # PLAN §8: an untracked ticker gets at most 2 s to produce a first price


class TrackedSetStore(Protocol):
    """The two DB questions the rule needs. Implemented by the DB layer (build step 1)."""
    async def is_watched(self, ticker: str) -> bool: ...
    async def has_position(self, ticker: str) -> bool: ...


class TickerTracking:
    def __init__(self, source: MarketDataSource, cache: PriceCache, store: TrackedSetStore) -> None:
        self._source, self._cache, self._store = source, cache, store
        self._locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def sync(self, ticker: str) -> None:
        """Make the source agree with the DB for one ticker. Never raises for market errors:
        tracking is best-effort, and the next sync for the ticker retries."""
        async with self._locks[ticker]:
            wanted = await self._store.is_watched(ticker) or await self._store.has_position(ticker)
            tracked = ticker in self._source.get_tickers()
            try:
                if wanted and not tracked:
                    await self._source.add_ticker(ticker)
                elif tracked and not wanted:
                    await self._source.remove_ticker(ticker)
            except (TickerError, MarketDataError) as e:
                log.warning("could not start tracking %s: %s", ticker, e)

    async def sync_many(self, tickers: Iterable[str]) -> None:
        await asyncio.gather(*(self.sync(t) for t in set(tickers)))

    async def quote_for_trade(self, ticker: str, timeout: float = QUOTE_TIMEOUT) -> PriceUpdate | None:
        """Start tracking if needed and return a price, all within ONE deadline (REVIEW.md #2).
        None on timeout. Raises UnknownTickerError / MarketDataError from the source.
        The caller MUST `await sync(ticker)` afterwards, whatever happens."""
        try:
            async with asyncio.timeout(timeout):
                await self._source.add_ticker(ticker)          # no-op when already tracked
                return await self._cache.wait_for_price(ticker)
        except TimeoutError:
            return None
