# Market Simulator — Approach & Code Structure

The default market data source: realistic-looking, correlated, occasionally dramatic stock prices,
generated in-process with no network and no API key. It implements `MarketDataSource` from
`MARKET_INTERFACE.md` and fulfils PLAN.md §6 ("Simulator (Default)" and "Unknown tickers").

---

## 1. Goals and non-goals

| Goal | How it's met |
|---|---|
| Prices look like stocks: positive, multiplicative, volatility scales with price | Geometric Brownian motion (GBM) |
| Visibly alive at 500 ms ticks, about 0.1% tick-to-tick noise | Time compression: each tick advances ~100 s of "market time" (§3.2) |
| Tech names move together, banks move together, everything moves a bit with the market | Factor model: market factor + sector factor + idiosyncratic noise (§4) |
| Occasional drama | Random 2–5% jumps (§5) |
| Realistic starting points | Seed table for the 10 defaults (§6) |
| Any `^[A-Z]{1,5}$` symbol works, and starts at the same price every run | Price derived from a SHA-256 of the symbol (§7) |
| Unit-testable, reproducible | Pure synchronous `GBMSimulator` with an injectable seed, wrapped by a thin async source (§8) |

Non-goals: realistic intraday seasonality, bid/ask spreads, volume, mean reversion to "fair value",
market hours. It runs around the clock, which is the point of having a demo source.

---

## 2. Files

```
backend/app/market/
├── seed_prices.py   # TickerParams, SEED_PARAMS, SECTOR_LOADINGS, default params, hash price
└── simulator.py     # GBMSimulator (pure math) + SimulatorDataSource (async MarketDataSource)
```

`simulator.py` imports `numpy`. Nothing in the simulator touches the network, the database or FastAPI.

---

## 3. The price model — GBM

### 3.1 The update rule

For each ticker *i*, on each tick:

```
S_i(t+Δt) = S_i(t) · exp( (μ_i − σ_i²/2)·Δt  +  σ_i·√Δt · Z_i  +  J_i )
```

| Symbol | Meaning |
|---|---|
| `μ_i` | annual drift (e.g. 0.08 = +8%/yr) |
| `σ_i` | annual volatility (e.g. 0.25 = 25%/yr) |
| `Δt` | tick length in **years** of trading time (§3.2) |
| `Z_i` | standard normal shock, **correlated across tickers** (§4) |
| `J_i` | log-jump, 0 on almost every tick (§5) |

This is the exact solution of the GBM SDE `dS = μS dt + σS dW`, not an Euler approximation.
Prices therefore stay strictly positive and the log-returns are exactly normal. The `−σ²/2` term
(Itô correction) makes the *expected* price grow at `μ`, which matters for high-volatility names
like TSLA. Without it they would drift visibly downward over a session.

### 3.2 Time compression — choosing Δt

With real time, a 500 ms tick is `0.5 / (252 × 6.5 × 3600) ≈ 8.5e-8` years. For σ = 25% that gives
`σ√Δt ≈ 0.007%` per tick, which is far too small to show up at cent precision. Prices would sit
still for seconds at a time and the demo would look dead.

So simulated time runs faster than wall-clock time:

```python
TICK_SECONDS = 0.5                              # wall-clock cadence (PLAN §6)
TIME_SCALE = 200                                # simulated seconds per real second
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600     # 5,896,800
DT = TICK_SECONDS * TIME_SCALE / TRADING_SECONDS_PER_YEAR   # ≈ 1.70e-5 years per tick
```

What that produces with σ = 25%:

| Horizon (wall-clock) | Typical move (1 s.d.) |
|---|---|
| one tick (0.5 s) | ≈ 0.10% (matches PLAN §6: "~0.1% noise") |
| 1 minute | ≈ 1.1% |
| 1 hour | ≈ 8.7% |
| a 4-hour demo | ≈ 17% |

That is lively without being absurd. `TIME_SCALE` is a constructor argument, so a calmer or wilder
market is a one-number change, and tests can set it independently of wall-clock time.

---

## 4. Correlation — a factor model, not a covariance matrix

The usual textbook approach is to build an N×N correlation matrix, Cholesky-factor it, and multiply
by a vector of independent normals. That works for a fixed universe. **Ours is not fixed**: the user
and the LLM add and remove tickers at runtime, including symbols we know nothing about. Re-factoring a
matrix every time, and keeping it positive-definite while doing so, is unnecessary complexity.

A **one-market, one-sector factor model** gives the same effect and handles any ticker set:

```
Z_i = a_i · M  +  b_i · S_sector(i)  +  c_i · ε_i          with  c_i = √(1 − a_i² − b_i²)

M          ~ N(0,1)   one draw per tick, shared by every ticker     (market factor)
S_k        ~ N(0,1)   one draw per tick per sector                  (sector factor)
ε_i        ~ N(0,1)   one draw per tick per ticker                  (idiosyncratic)
```

Each `Z_i` still has unit variance, so `σ_i` keeps its meaning. The implied correlations are:

- same sector: `corr(Z_i, Z_j) = a_i·a_j + b_i·b_j`
- different sectors: `corr(Z_i, Z_j) = a_i·a_j`

Loadings per sector:

| Sector | Members (defaults) | `a` (market) | `b` (sector) | Same-sector corr | Corr with other sectors |
|---|---|---|---|---|---|
| `tech` | AAPL, GOOGL, MSFT, AMZN, META, NVDA, NFLX | 0.50 | 0.60 | 0.61 | 0.25 |
| `finance` | JPM, V | 0.50 | 0.50 | 0.50 | 0.25 |
| `auto` | TSLA | 0.40 | 0.00 | n/a | 0.20 |
| *(none)* | any unknown symbol | 0.50 | 0.00 | n/a | 0.25 |

TSLA trades more on its own news than with the sector, so it has no sector loading and a lower market
loading. This puts most of its 55% volatility in its own noise, which makes it the "drama" name.
Unknown symbols load only on the market factor. That is the "default drift/volatility with
cross-sector correlation" PLAN §6 asks for: they move with the tape, but not in lockstep with tech.

---

## 5. Random events (jumps)

On every tick, each ticker independently has a small chance of a sudden move:

```python
EVENT_PROB = 0.0005                   # per ticker per tick
EVENT_MIN, EVENT_MAX = 0.02, 0.05     # 2–5 %  (PLAN §6)

if rng.random() < EVENT_PROB:
    J_i = log(1 + sign · U(EVENT_MIN, EVENT_MAX))      # sign = ±1 with equal probability
```

With 10 tickers at 2 ticks per second, that is `10 × 2 × 0.0005 = 0.01` events per second, so about **one
every 100 seconds** somewhere on the board. That is often enough that every demo sees a couple, and
rare enough that they stay notable. The jump is a single-tick step, so the frontend flashes it
once and the sparkline shows a clean gap. The jump is applied in log space (`log1p`) so a −5% event
is exactly −5%. It is logged at `INFO` (`"event: NVDA +3.8%"`), which helps when narrating a demo.

---

## 6. Seed parameters — `seed_prices.py`

```python
from __future__ import annotations

import hashlib
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TickerParams:
    price: float        # starting price, USD
    drift: float        # μ, annualised
    volatility: float   # σ, annualised
    sector: str | None  # key into SECTOR_LOADINGS; None → market factor only


SEED_PARAMS: dict[str, TickerParams] = {
    "AAPL":  TickerParams(190.00, 0.08, 0.25, "tech"),
    "GOOGL": TickerParams(175.00, 0.08, 0.28, "tech"),
    "MSFT":  TickerParams(420.00, 0.08, 0.24, "tech"),
    "AMZN":  TickerParams(185.00, 0.09, 0.30, "tech"),
    "TSLA":  TickerParams(250.00, 0.05, 0.55, "auto"),
    "NVDA":  TickerParams(130.00, 0.15, 0.50, "tech"),
    "META":  TickerParams(500.00, 0.10, 0.35, "tech"),
    "JPM":   TickerParams(200.00, 0.06, 0.20, "finance"),
    "V":     TickerParams(280.00, 0.06, 0.18, "finance"),
    "NFLX":  TickerParams(650.00, 0.08, 0.38, "tech"),
}

# (market loading a, sector loading b);  a² + b² must be < 1
SECTOR_LOADINGS: dict[str | None, tuple[float, float]] = {
    "tech":    (0.50, 0.60),
    "finance": (0.50, 0.50),
    "auto":    (0.40, 0.00),
    None:      (0.50, 0.00),
}

DEFAULT_DRIFT = 0.05
DEFAULT_VOLATILITY = 0.35
HASH_PRICE_MIN, HASH_PRICE_MAX = 20.0, 400.0


def hash_price(ticker: str) -> float:
    """Deterministic starting price in [$20, $400) for a symbol with no seed entry (PLAN §6)."""
    digest = hashlib.sha256(ticker.encode("ascii")).digest()
    fraction = int.from_bytes(digest[:8], "big") / 2**64          # uniform in [0, 1)
    return round(HASH_PRICE_MIN + fraction * (HASH_PRICE_MAX - HASH_PRICE_MIN), 2)


def params_for(ticker: str) -> TickerParams:
    return SEED_PARAMS.get(ticker) or TickerParams(hash_price(ticker), DEFAULT_DRIFT, DEFAULT_VOLATILITY, None)
```

> **Do not use Python's built-in `hash()` here.** String hashing is salted per process
> (`PYTHONHASHSEED`), so `hash("PYPL")` gives a different number every time the container starts. That
> would break the "same ticker, same starting price" guarantee the E2E tests depend on (PLAN §6, §12).
> SHA-256 is stable across processes, machines and Python versions.

Seed prices are round numbers on purpose. The table makes no claim to be today's quotes. It only
needs to be plausible and stable for tests.

---

## 7. Lifecycle of a ticker inside the simulator

| Event | Behaviour |
|---|---|
| `start(tickers)` / `add_ticker(t)`, first time this process | Starts at `params_for(t).price` |
| `remove_ticker(t)` | Leaves the simulation. Its **last price is remembered** in `_retired` |
| `add_ticker(t)` again later | **Resumes from the remembered price**, not from the seed |
| Process restart | Everything starts again from the seeds (no persistence, PLAN §2) |

Resuming matters for the UI. If a user un-watches AAPL after it drifted to $205 and then watches it
again, a restart at $190 would look like a −7% crash and fire a red flash. The cache keeps the "Chg %"
baseline across removal (MARKET_INTERFACE.md §4), so a resumed price stays consistent with it.

---

## 8. Code structure — `simulator.py`

There are two classes with one job each:

- **`GBMSimulator`** is pure and synchronous. It holds per-ticker state and advances it with `step()`.
  It knows nothing about asyncio, the cache or time, so every statistical property can be tested
  by calling `step()` in a loop.
- **`SimulatorDataSource`** is the `MarketDataSource` adapter. It owns the asyncio task that calls
  `step()` every `TICK_SECONDS` and writes the results to the `PriceCache`.

```python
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

TICK_SECONDS = 0.5
TIME_SCALE = 200.0
TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600
EVENT_PROB = 0.0005
EVENT_MIN, EVENT_MAX = 0.02, 0.05


class GBMSimulator:
    """Correlated GBM with jumps over a dynamic ticker set. Pure: no I/O, no clock."""

    def __init__(self, tickers: Iterable[str] = (), *, seed: int | None = None,
                 time_scale: float = TIME_SCALE, tick_seconds: float = TICK_SECONDS,
                 event_prob: float = EVENT_PROB) -> None:
        self._rng = np.random.default_rng(seed)
        self._dt = tick_seconds * time_scale / TRADING_SECONDS_PER_YEAR
        self._event_prob = event_prob
        self._sectors = [s for s in SECTOR_LOADINGS if s is not None]
        self._order: list[str] = []
        self._retired: dict[str, float] = {}
        self._prices = np.empty(0)
        for t in tickers:
            self.add(t)

    # ------------------------------------------------------------------ ticker set
    @property
    def tickers(self) -> list[str]:
        return list(self._order)

    def __contains__(self, ticker: str) -> bool:
        return ticker in self._order

    def price(self, ticker: str) -> float:
        return float(self._prices[self._order.index(ticker)])

    def prices(self) -> dict[str, float]:
        return dict(zip(self._order, self._prices.tolist()))

    def add(self, ticker: str) -> float:
        """Track `ticker`; return its starting price. Idempotent."""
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
        """Recompute per-ticker parameter vectors. Runs only on add/remove, never per tick."""
        params = [params_for(t) for t in self._order]
        mu = np.array([p.drift for p in params])
        sigma = np.array([p.volatility for p in params])
        loadings = [SECTOR_LOADINGS.get(p.sector, SECTOR_LOADINGS[None]) for p in params]
        self._a = np.array([a for a, _ in loadings])
        self._b = np.array([b for _, b in loadings])
        self._c = np.sqrt(1.0 - self._a**2 - self._b**2)
        # sector index per ticker; tickers with b == 0 point at slot 0, which their b zeroes out
        self._sector_idx = np.array([self._sectors.index(p.sector) if p.sector in self._sectors else 0
                                     for p in params], dtype=int)
        self._drift_term = (mu - 0.5 * sigma**2) * self._dt
        self._vol_term = sigma * math.sqrt(self._dt)

    # ------------------------------------------------------------------ the model
    def step(self) -> dict[str, float]:
        """Advance one tick. Returns {ticker: new_price} (full precision)."""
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
    """MarketDataSource that ticks a GBMSimulator into the PriceCache every TICK_SECONDS."""

    name = "simulator"

    def __init__(self, cache: PriceCache, *, tick_seconds: float = TICK_SECONDS,
                 seed: int | None = None, **sim_kwargs) -> None:
        super().__init__(cache)
        self._tick = tick_seconds
        self._sim = GBMSimulator(seed=seed, tick_seconds=tick_seconds, **sim_kwargs)
        self._task: asyncio.Task | None = None

    async def start(self, tickers: Iterable[str]) -> None:
        for t in tickers:
            self.cache.update(t, self._sim.add(t))         # seeded synchronously → first SSE event is full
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
            except Exception:                               # a bad tick must not kill the feed
                log.exception("simulator tick failed")
```

### Implementation notes

- **Full precision inside, cents outside.** The simulator keeps unrounded floats, so sub-cent moves add up
  correctly over time. `PriceCache.update` rounds to 2 dp on the way in, and `direction` compares the
  rounded values. A cheap stock can therefore show the occasional `"flat"` tick, which looks realistic.
- **`add`/`remove` rebuild the parameter vectors** in O(n). They happen a few times per session,
  while `step()` (twice per second) only does vector arithmetic on cached arrays. At 10–50 tickers
  either approach would be fast, but this keeps `step()` simple.
- **Concurrency.** Everything runs on the event loop: `_run`, `add_ticker` and `remove_ticker` are all
  coroutines and none of them awaits partway through changing state. No lock is needed around the
  simulator itself.
- **`sleep` then `step`.** The cadence drifts slightly, by the duration of each step (microseconds).
  Nothing depends on exact 500 ms spacing, because the SSE loop samples the cache version separately.
- **No `open_price` argument.** The cache records the first price it sees as the baseline, so
  "Chg %" means "since the backend started" under the simulator, as PLAN §6 specifies.

---

## 9. Testing — `backend/tests/market/test_simulator.py`

All statistical tests use a fixed `seed` and enough steps for tight tolerances. They run in well
under a second because `GBMSimulator` has no clock.

| Test | Assertion |
|---|---|
| Seeds | `GBMSimulator(["AAPL"]).price("AAPL") == 190.00`; every default ticker starts at its seed |
| Hash price | `hash_price("PYPL")` is identical across calls **and** in a subprocess with a different `PYTHONHASHSEED`; values lie in `[20, 400)`; distinct symbols usually differ |
| Positivity | 100k steps with `time_scale=10_000` (extreme vol): all prices `> 0` and finite |
| GBM moments | With `event_prob=0`, log-returns of a single ticker over 50k steps: mean ≈ `(μ−σ²/2)Δt`, std ≈ `σ√Δt` (within 2–3%) |
| Correlation | With `event_prob=0`, 50k steps: corr(AAPL, MSFT) ≈ 0.61, corr(AAPL, JPM) ≈ 0.25, corr(JPM, V) ≈ 0.50, corr(AAPL, PYPL) ≈ 0.25 (±0.03) |
| Events | `event_prob=1.0`, `σ`≈0 via `time_scale=1e-9`: every tick moves each price by 2–5% in magnitude |
| Event rate | Default prob over 200k ticker-ticks: count ≈ 100 (Poisson tolerance) |
| Determinism | Two simulators with the same seed and same add/remove sequence produce identical paths |
| Dynamic set | `add` is idempotent; `remove` then `add` resumes from the last price; removing an unknown ticker is a no-op; `step()` on an empty set returns `{}` |
| Loadings | For every `SECTOR_LOADINGS` entry, `a² + b² < 1` |

Source-level tests (`test_source_contract.py`, shared with Massive, see MARKET_INTERFACE.md §10):
`start` fills the cache before returning, `add_ticker` makes a price available with no await on time,
`remove_ticker` drops it from the cache, and `stop` cancels the task cleanly. Use `tick_seconds=0.01` to
watch a few ticks land within a test.

---

## 10. Tuning cheat-sheet

| Want | Change |
|---|---|
| Calmer board | `TIME_SCALE` 200 → 50 (per-tick noise halves) |
| More events | `EVENT_PROB` 0.0005 → 0.002 (≈ one every 25 s with 10 tickers) |
| Stronger "tech moves together" | `tech` loadings → `(0.5, 0.75)` (same-sector corr 0.81) |
| A new seeded ticker | Add one row to `SEED_PARAMS` (and a sector to `SECTOR_LOADINGS` if needed) |
| Reproducible demo run | `SimulatorDataSource(cache, seed=42)` |
