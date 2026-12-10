"""PriceCache: the only state shared between market-data producers and every consumer."""
from __future__ import annotations

import asyncio
import math
import threading
import time

from .models import PriceUpdate


class PriceCache:
    """Latest price per ticker, a per-process "open" baseline, and a version counter.

    Thread-safe. Every method is O(1) or O(tickers). No I/O, no knowledge of where prices come from.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._prices: dict[str, PriceUpdate] = {}
        self._open: dict[str, float] = {}   # NOT cleared by remove(): baseline survives re-adds
        self._version = 0

    # ---- writes (data sources only) ---------------------------------------------------------
    def update(self, ticker: str, price: float, *, timestamp: float | None = None,
               open_price: float | None = None) -> PriceUpdate:
        """Record a price. `open_price`, when given, (re)sets the baseline: Massive passes the
        previous close on every write so it rolls daily. The simulator passes None, so the first
        price ever seen for the ticker sticks ("since the backend started")."""
        price = float(price)
        if not math.isfinite(price) or price <= 0:
            raise ValueError(f"refusing non-positive/non-finite price for {ticker}: {price!r}")
        price = round(price, 2)
        with self._lock:
            prev = self._prices.get(ticker)
            if open_price:
                self._open[ticker] = round(float(open_price), 2)
            else:
                self._open.setdefault(ticker, price)
            upd = PriceUpdate(
                ticker=ticker,
                price=price,
                previous_price=prev.price if prev else price,
                open_price=self._open[ticker],
                timestamp=time.time() if timestamp is None else float(timestamp),
            )
            self._prices[ticker] = upd
            self._version += 1
            return upd

    def remove(self, ticker: str) -> None:
        with self._lock:
            if self._prices.pop(ticker, None) is not None:
                self._version += 1          # so SSE emits a map without it

    # ---- reads (everyone) -------------------------------------------------------------------
    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker)

    def get_price(self, ticker: str) -> float | None:
        upd = self.get(ticker)
        return upd.price if upd else None

    def get_all(self) -> dict[str, PriceUpdate]:
        """Shallow copy: safe to iterate while sources keep writing."""
        with self._lock:
            return dict(self._prices)

    def snapshot(self) -> tuple[int, dict[str, PriceUpdate]]:
        """(version, prices) read atomically: what the SSE loop uses."""
        with self._lock:
            return self._version, dict(self._prices)

    @property
    def version(self) -> int:
        return self._version

    def __len__(self) -> int:
        return len(self._prices)

    def __contains__(self, ticker: object) -> bool:
        return ticker in self._prices

    async def wait_for_price(self, ticker: str, *, poll: float = 0.05) -> PriceUpdate:
        """Wait until `ticker` has a price. No timeout of its own: the caller bounds the WHOLE
        operation (registration + wait) with one `asyncio.timeout` (see TickerTracking)."""
        while (upd := self.get(ticker)) is None:
            await asyncio.sleep(poll)
        return upd
