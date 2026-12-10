"""Default market source: correlated GBM with jumps, in-process, no network, no key."""
from __future__ import annotations

import asyncio
import logging
import math
from collections.abc import Iterable

import numpy as np

from .cache import PriceCache
from .interface import MarketDataSource
from .seed_prices import SECTOR_LOADINGS, params_for

log = logging.getLogger(__name__)

TICK_SECONDS = 0.5                              # wall-clock cadence (PLAN §6)
TIME_SCALE = 200.0                              # simulated seconds per real second
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600     # 5,896,800
EVENT_PROB = 0.0005                             # per ticker per tick -> ~1 event / 100 s on 10 names
EVENT_MIN, EVENT_MAX = 0.02, 0.05               # 2-5 % jumps (PLAN §6)


class GBMSimulator:
    """Correlated GBM with jumps over a dynamic ticker set. Pure: no I/O, no clock, no asyncio.

    S(t+dt) = S(t) * exp((mu - sigma^2/2) dt + sigma sqrt(dt) Z + J)
    Z_i     = a_i M + b_i S_sector(i) + sqrt(1 - a_i^2 - b_i^2) eps_i   (one-factor-per-level model)
    J_i     = log(1 +/- U(2%, 5%)) with probability `event_prob`, else 0
    """

    def __init__(self, tickers: Iterable[str] = (), *, seed: int | None = None,
                 time_scale: float = TIME_SCALE, tick_seconds: float = TICK_SECONDS,
                 event_prob: float = EVENT_PROB) -> None:
        self._rng = np.random.default_rng(seed)
        self._dt = tick_seconds * time_scale / TRADING_SECONDS_PER_YEAR
        self._event_prob = event_prob
        self._sectors = [s for s in SECTOR_LOADINGS if s is not None]
        self._order: list[str] = []
        self._retired: dict[str, float] = {}          # last price of removed tickers
        self._prices = np.empty(0)
        self._rebuild()
        for t in tickers:
            self.add(t)

    @property
    def dt(self) -> float:
        """Tick length in years of trading time."""
        return self._dt

    # ------------------------------------------------------------------ ticker set
    @property
    def tickers(self) -> list[str]:
        return list(self._order)

    def __contains__(self, ticker: object) -> bool:
        return ticker in self._order

    def price(self, ticker: str) -> float:
        return float(self._prices[self._order.index(ticker)])

    def prices(self) -> dict[str, float]:
        return dict(zip(self._order, self._prices.tolist()))

    def add(self, ticker: str) -> float:
        """Track `ticker`; return its current price. Idempotent. A re-added ticker resumes
        from its last price instead of jumping back to its seed."""
        if ticker in self._order:
            return self.price(ticker)
        start = self._retired.pop(ticker, None) or params_for(ticker).price
        self._order.append(ticker)
        self._prices = np.append(self._prices, start)
        self._rebuild()
        return start

    def remove(self, ticker: str) -> None:
        if ticker not in self._order:
            return
        i = self._order.index(ticker)
        self._retired[ticker] = float(self._prices[i])
        del self._order[i]
        self._prices = np.delete(self._prices, i)
        self._rebuild()

    def _rebuild(self) -> None:
        """Recompute per-ticker parameter vectors. Runs on add/remove only, never per tick."""
        params = [params_for(t) for t in self._order]
        mu = np.array([p.drift for p in params], dtype=float)
        sigma = np.array([p.volatility for p in params], dtype=float)
        loadings = [SECTOR_LOADINGS.get(p.sector, SECTOR_LOADINGS[None]) for p in params]
        self._a = np.array([a for a, _ in loadings], dtype=float)
        self._b = np.array([b for _, b in loadings], dtype=float)
        self._c = np.sqrt(1.0 - self._a**2 - self._b**2)
        # sector slot per ticker; tickers with b == 0 point at slot 0, which their b zeroes out
        self._sector_idx = np.array(
            [self._sectors.index(p.sector) if p.sector in self._sectors else 0 for p in params],
            dtype=int)
        self._drift_term = (mu - 0.5 * sigma**2) * self._dt       # Ito-corrected drift
        self._vol_term = sigma * math.sqrt(self._dt)

    # ------------------------------------------------------------------ the model
    def step(self) -> dict[str, float]:
        """Advance one tick. Returns {ticker: new_price} at full precision."""
        n = len(self._order)
        if n == 0:
            return {}
        rng = self._rng
        market = rng.standard_normal()
        sector = rng.standard_normal(len(self._sectors))
        z = self._a * market + self._b * sector[self._sector_idx] + self._c * rng.standard_normal(n)
        log_ret = self._drift_term + self._vol_term * z

        events = rng.random(n) < self._event_prob
        if events.any():
            k = int(events.sum())
            moves = rng.uniform(EVENT_MIN, EVENT_MAX, k) * rng.choice((-1.0, 1.0), k)
            log_ret[events] += np.log1p(moves)
            for t, m in zip(np.array(self._order)[events], moves):
                log.info("event: %s %+.1f%%", t, m * 100)

        self._prices = self._prices * np.exp(log_ret)
        return self.prices()


class SimulatorDataSource(MarketDataSource):
    """Ticks a GBMSimulator into the PriceCache every `tick_seconds`."""

    def __init__(self, cache: PriceCache, *, tick_seconds: float = TICK_SECONDS,
                 seed: int | None = None, **sim_kwargs) -> None:
        super().__init__(cache)
        self._tick = tick_seconds
        self._sim = GBMSimulator(seed=seed, tick_seconds=tick_seconds, **sim_kwargs)
        self._task: asyncio.Task | None = None

    @property
    def name(self) -> str:
        return "simulator"

    async def start(self, tickers: Iterable[str]) -> None:
        for t in tickers:
            self.cache.update(t, self._sim.add(t))   # seeded synchronously: first SSE event is full
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="market-simulator")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    async def add_ticker(self, ticker: str) -> None:
        if ticker not in self._sim:
            self.cache.update(ticker, self._sim.add(ticker))   # price available immediately

    async def remove_ticker(self, ticker: str) -> None:
        self._sim.remove(ticker)
        self.cache.remove(ticker)

    def get_tickers(self) -> set[str]:
        return set(self._sim.tickers)

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self._tick)
            try:
                for ticker, price in self._sim.step().items():
                    self.cache.update(ticker, price)
            except Exception:                       # a bad tick must never kill the feed
                log.exception("simulator tick failed")
