"""MarketDataSource: the contract both the simulator and Massive implement."""
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable

from .cache import PriceCache


class MarketDataSource(ABC):
    """Produces prices for a dynamic set of tickers into a PriceCache.

    Sources only know WHICH tickers to track, never why. The "watchlist ∪ open positions" rule
    lives in app/services/tracking.py, which is the only caller of add_ticker/remove_ticker
    besides the watchlist-add validation step.
    """

    def __init__(self, cache: PriceCache) -> None:
        self.cache = cache

    @property
    @abstractmethod
    def name(self) -> str:
        """`market_source` in /api/health: "simulator" | "massive" | "massive-eod"."""

    @abstractmethod
    async def start(self, tickers: Iterable[str]) -> None:
        """Begin tracking `tickers` and launch the background task. Returns promptly.
        Called once, from the FastAPI lifespan."""

    @abstractmethod
    async def stop(self) -> None:
        """Cancel background work and release resources. Idempotent."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Track a normalised ticker. Idempotent; concurrent calls for one symbol share one lookup.
        On normal return a price is in the cache. Raises UnknownTickerError if the source can
        prove the symbol has no quote (the ticker is then NOT tracked), MarketDataError if it
        cannot find out right now. Callers bound it with their own timeout."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking and drop from the cache. Idempotent. Any in-flight lookup or poll result
        for the ticker that lands afterwards is discarded."""

    @abstractmethod
    def get_tickers(self) -> set[str]:
        """Copy of the currently tracked set."""
