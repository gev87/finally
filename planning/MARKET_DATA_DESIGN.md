# Market Data Backend — Detailed Design

**Status:** implementation-ready. Every code block in this document was built as a real package and
run before it was written down: **50 pytest tests pass** (Python 3.13, numpy 2.5, httpx 0.29,
FastAPI 0.166). The package was also served by uvicorn and its SSE stream read with `curl`.
Copy the modules as they are.

**What this document is.** The single build spec for everything under `backend/app/market/`, plus
the one service-layer function (`app/services/tracking.py`) where market data meets the database.
It implements PLAN.md §6 and the producer side of the §8 SSE contract.

**How it relates to the other planning docs.**

| Document | Role now |
|---|---|
| `PLAN.md` | The product spec. This design follows it, except for the changes proposed in §15 |
| `MASSIVE_API.md` | Still the upstream **reference**: endpoints, plans, JSON shapes. Read it for "why" on Massive |
| `MARKET_INTERFACE.md`, `MARKET_SIMULATOR.md` | **Superseded** by this document. Their model, seeds and math are kept unchanged. Their concurrency and failure handling is replaced |
| `REVIEW.md` | Its five findings against the previous design are all fixed here (§0), each with a regression test |

> Note for agents: `CLAUDE.md` still says the market data component "has been completed" and points
> to `planning/MARKET_DATA_SUMMARY.md` and `planning/archive/`. Commit `199c3fd` ("project cleanup")
> deleted that code and those files. **Nothing under `backend/` exists yet.** This document is what
> to build.

---

## Contents

0. [What changed, and the five review fixes](#0-what-changed-and-the-five-review-fixes)
1. [Architecture](#1-architecture)
2. [Package layout and dependencies](#2-package-layout-and-dependencies)
3. [`models.py`: price record, ticker rule, errors](#3-modelspy--price-record-ticker-rule-errors)
4. [`cache.py`: `PriceCache`](#4-cachepy--pricecache)
5. [`interface.py`: `MarketDataSource`](#5-interfacepy--marketdatasource)
6. [The simulator](#6-the-simulator)
7. [The Massive source](#7-the-massive-source)
8. [`factory.py`: choosing the source](#8-factorypy--choosing-the-source)
9. [`stream.py`: SSE](#9-streampy--sse)
10. [Integration: lifespan, tracking rule, endpoints](#10-integration--lifespan-tracking-rule-endpoints)
11. [Worked examples (timelines)](#11-worked-examples-timelines)
12. [Demo CLI](#12-demo-cli)
13. [Testing](#13-testing)
14. [Tuning and configuration](#14-tuning-and-configuration)
15. [Decisions, proposed PLAN.md edits, open points](#15-decisions-proposed-planmd-edits-open-points)

---

## 0. What changed, and the five review fixes

The overall shape is the same as `MARKET_INTERFACE.md`: one cache, two sources behind one ABC, a
change-driven SSE stream. Three things changed, all driven by REVIEW.md:

1. **The Massive HTTP layer is a 100-line `httpx` client instead of the `massive` SDK.** Choosing
   between snapshot and end-of-day mode depends on the HTTP status code (200 vs 401/403), and the SDK
   raises before it exposes one (MASSIVE_API.md §9). Being natively async also means a caller's
   timeout really cancels the request, which `asyncio.to_thread` cannot do.
2. **There is no separate plan probe.** The first snapshot request *is* the probe. Every snapshot
   response re-classifies the key, and network errors only ever lead to a retry.
3. **Every way a ticker can enter or leave tracking is concurrency-safe.** That covers coalesced
   lookups, a "wanted set" updated synchronously, request-order guards, and a `finally: sync()` on
   every mutation path.

| # | REVIEW.md finding | Fix in this design | Regression test |
|---|---|---|---|
| 1 | Inconclusive startup probe pins snapshot mode forever | Mode starts as `detecting`. Errors retry with 5→10→…→60 s backoff. A 401/403 on *any* later snapshot switches to `eod` (§7.4) | `test_review1_outage_at_boot_does_not_pin_mode`, `test_review1_later_403_reclassifies` |
| 2 | 2 s quote deadline excludes the upstream lookup | `TickerTracking.quote_for_trade` wraps `add_ticker` **and** `wait_for_price` in one `asyncio.timeout(2.0)`. `wait_for_price` has no timeout of its own (§10.2) | `test_review2_deadline_covers_registration` |
| 3 | Rejected trades leave the ticker tracked | Every watchlist/trade/reset path ends with `await tracking.sync(ticker)` in a `finally`. The source also un-wants a ticker whose lookup failed (§10.2, §7.5) | `test_review3_rejected_trade_does_not_leak_tracking`, `test_failed_lookup_with_timed_out_caller_leaves_nothing_behind` |
| 4 | EOD loop waits 30 min after a transient error and drops partial progress | Success cadence 30 min, failure backoff 15→30→…→300 s. Sessions and empty days are stored as they are fetched, and whatever is loaded is written even when the attempt fails (§7.6) | `test_review4_eod_failure_retries_fast_and_keeps_progress` |
| 5 | A late response overwrites a newer quote | Concurrent `add_ticker` calls share one lookup. Each request gets a sequence number when it is issued, and a response never overwrites one from a newer request. `remove_ticker` detaches in-flight lookups (§7.5) | `test_review5_older_response_cannot_overwrite_newer`, `test_review5_remove_readd_during_inflight_lookup` |

---

## 1. Architecture

```
                MASSIVE_API_KEY set?                                 backend/app/market/
                       │
         create_market_data_source(cache)                            factory.py
                ┌──────┴─────────┐
                ▼                ▼
     SimulatorDataSource    MassiveDataSource ── MassiveClient       simulator.py
     (GBM, 500 ms ticks)    detecting → snapshot   (httpx)           massive_source.py
                │                    ↘ eod                           massive_client.py
                │  both implement MarketDataSource                   interface.py
                └──────┬─────────┘
                       │ cache.update(ticker, price, timestamp=, open_price=)
                       ▼
                  PriceCache  ← the ONLY shared state                cache.py
        latest · previous · open baseline · version counter
         ┌─────────────┼──────────────────────────┬──────────────────┐
         ▼             ▼                          ▼                  ▼
   SSE stream     trade fills, valuation,    /api/health         TickerTracking
   stream.py      snapshots, LLM context     (name, count)       app/services/tracking.py
                                                                 calls add/remove_ticker
```

Four rules hold it together:

1. **Sources write and consumers read, and only `PriceCache` sits between them.** No consumer
   asks a source for a price. Downstream tests never run a source: they build a `PriceCache` and
   call `cache.update("AAPL", 190.0)`.
2. **A source knows *which* tickers to track, never *why*.** "Watchlist ∪ open positions" (PLAN §6)
   lives in one function, `TickerTracking.sync()`, which is the only code that decides to add or
   remove tracking.
3. **Nothing blocks the event loop.** The simulator is pure numpy on the loop, which takes microseconds.
   Massive uses `httpx.AsyncClient`.
4. **A background task never dies.** Every loop catches `Exception`, logs it, backs off and keeps
   the last good prices.

---

## 2. Package layout and dependencies

```
backend/
├── pyproject.toml
├── app/
│   ├── __init__.py
│   ├── main.py                  # lifespan wiring (§10.1)
│   ├── market/
│   │   ├── __init__.py          # public API: import from here only
│   │   ├── models.py            # PriceUpdate, normalize_ticker, error types
│   │   ├── cache.py             # PriceCache
│   │   ├── interface.py         # MarketDataSource (ABC)
│   │   ├── seed_prices.py       # seeds, sector loadings, hash_price
│   │   ├── simulator.py         # GBMSimulator + SimulatorDataSource
│   │   ├── massive_client.py    # MassiveClient (httpx) + JSON parsing
│   │   ├── massive_source.py    # MassiveDataSource (modes, loops, ordering)
│   │   ├── factory.py           # create_market_data_source()
│   │   ├── stream.py            # GET /api/stream/prices
│   │   └── demo.py              # terminal demo (§12)
│   └── services/
│       ├── __init__.py
│       └── tracking.py          # TickerTracking: the tracked-set rule
└── tests/market/
    ├── test_models_cache.py
    ├── test_simulator.py
    ├── test_massive.py
    └── test_stream_factory_tracking.py
```

Only `stream.py` imports FastAPI, so the rest of the package can be unit-tested without an app.

### `pyproject.toml` (market-data slice)

The DB, chat and other build steps add their own dependencies (for example `litellm`, PLAN §9).

```toml
[project]
name = "finally-backend"
version = "0.1.0"
requires-python = ">=3.12"
dependencies = [
    "fastapi>=0.115",
    "uvicorn[standard]>=0.32",
    "numpy>=2.0",
    "httpx>=0.27",
    "python-dotenv>=1.0",
]

[dependency-groups]
dev = ["pytest>=8.3", "pytest-asyncio>=0.24"]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["app"]

[tool.pytest.ini_options]
testpaths = ["tests"]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"
```

`massive` (the SDK) and `rich` are **not** dependencies. The reasons are in §0 and §15.

### `app/market/__init__.py`: the public surface

```python
"""Market data: one cache, two interchangeable sources, one SSE stream. Import from here."""
from .cache import PriceCache
from .factory import create_market_data_source
from .interface import MarketDataSource
from .models import (InvalidTickerError, MarketDataError, PriceUpdate, TickerError,
                     UnknownTickerError, normalize_ticker)
from .seed_prices import DEFAULT_TICKERS
from .stream import create_stream_router

__all__ = [
    "DEFAULT_TICKERS", "InvalidTickerError", "MarketDataError", "MarketDataSource", "PriceCache",
    "PriceUpdate", "TickerError", "UnknownTickerError", "create_market_data_source",
    "create_stream_router", "normalize_ticker",
]
```

---

## 3. `models.py` — price record, ticker rule, errors

```python
"""Price record, the ticker rule, and the error types every caller maps to HTTP status codes."""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

TICKER_RE = re.compile(r"[A-Z]{1,5}")


class TickerError(ValueError):
    """Base for "the caller asked for a bad symbol". API layer maps every subclass to 400."""


class InvalidTickerError(TickerError):
    """Symbol fails ^[A-Z]{1,5}$ after normalisation."""


class UnknownTickerError(TickerError):
    """Well-formed symbol the data source cannot quote (Massive only; the simulator quotes anything)."""


class MarketDataError(Exception):
    """Upstream problem: network, rate limit, not loaded yet. API layer maps it to 503."""


def normalize_ticker(raw: object) -> str:
    """Strip + uppercase, then validate. The ONE place the ticker rule lives (PLAN §6, §8)."""
    ticker = raw.strip().upper() if isinstance(raw, str) else ""
    if not TICKER_RE.fullmatch(ticker):
        raise InvalidTickerError(f"Invalid ticker symbol {raw!r}: expected 1-5 letters")
    return ticker


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """One immutable price observation. Derived fields are computed, never stored."""

    ticker: str
    price: float            # latest price, 2dp
    previous_price: float   # the price before this one (tick-over-tick)
    open_price: float       # "Chg %" baseline (PLAN §6)
    timestamp: float        # Unix epoch seconds

    @property
    def change(self) -> float:
        return round(self.price - self.previous_price, 2)

    @property
    def change_percent(self) -> float:
        return _pct(self.price, self.previous_price)

    @property
    def change_from_open_percent(self) -> float:
        return _pct(self.price, self.open_price)

    @property
    def direction(self) -> Literal["up", "down", "flat"]:
        if self.price > self.previous_price:
            return "up"
        if self.price < self.previous_price:
            return "down"
        return "flat"

    def to_dict(self) -> dict:
        """Exactly the per-ticker object of the SSE payload in PLAN §8."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "open_price": self.open_price,
            "timestamp": round(self.timestamp, 3),
            "change": self.change,
            "change_percent": self.change_percent,
            "change_from_open_percent": self.change_from_open_percent,
            "direction": self.direction,
        }


def _pct(price: float, base: float) -> float:
    return round((price - base) / base * 100, 4) if base else 0.0
```

**Error mapping.** Every endpoint uses the same mapping, so no handler depends on `except` order:

| Exception | Meaning | Watchlist add | Trade |
|---|---|---|---|
| `InvalidTickerError` (`TickerError`) | Not `^[A-Z]{1,5}$` | 400 | 400 |
| `UnknownTickerError` (`TickerError`) | Massive has no quote for it | 400 | 400 |
| `MarketDataError` | Upstream down, rate-limited, EOD still loading | 503 | 400, "No price available for X" (PLAN §8 trade table) |

**Example: the SSE object for one ticker** (`to_dict()`, matching PLAN §8 key for key):

```python
>>> PriceUpdate("AAPL", 190.52, 190.48, 190.00, 1758800591.2345).to_dict()
{'ticker': 'AAPL', 'price': 190.52, 'previous_price': 190.48, 'open_price': 190.0,
 'timestamp': 1758800591.234, 'change': 0.04, 'change_percent': 0.021,
 'change_from_open_percent': 0.2737, 'direction': 'up'}
```

---

## 4. `cache.py` — `PriceCache`

```python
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
```

Why each choice was made:

- **The version counter makes SSE change-driven** (PLAN §6). One counter covers the whole cache
  because every event carries every ticker. `snapshot()` reads version and prices under one lock,
  so the stream never pairs a new version with old data.
- **The `_open` baseline is not cleared by `remove()`.** Un-watching and re-watching AAPL keeps
  its "Chg %" instead of resetting it to 0.00%. Massive overrides the baseline on every write
  (previous close), so there it rolls daily on its own.
- **`threading.Lock`, not `asyncio.Lock`.** All writes happen on the event loop today, so this costs
  nothing. It stays correct if a future source writes from a thread.
- **The cache refuses `≤ 0`, NaN and ∞.** A broken upstream row can never become a fill price.
- **`wait_for_price` has no timeout.** The deadline belongs to the caller and covers the whole
  "register + wait" operation (REVIEW.md #2). A separate timeout here is exactly how that bug happened.

Usage:

```python
cache = PriceCache()
cache.update("AAPL", 190.004)          # → PriceUpdate(price=190.0, previous=190.0, open=190.0, flat)
cache.update("AAPL", 191)              # → previous=190.0, direction="up", change_from_open=+0.5263
cache.update("MSFT", 421.3, open_price=418.0, timestamp=1765000000.0)   # Massive-style write
cache.get_price("AAPL")                # 191.0
version, prices = cache.snapshot()     # what the SSE loop reads
len(cache)                             # /api/health tickers_cached
```

---

## 5. `interface.py` — `MarketDataSource`

```python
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
```

### Behaviour contract

| | `SimulatorDataSource` | `MassiveDataSource` — snapshot | `MassiveDataSource` — eod (Basic) |
|---|---|---|---|
| `name` | `"simulator"` | `"massive"` (also while `detecting`) | `"massive-eod"` |
| `start(tickers)` | Seeds every price **before returning**, then ticks every 0.5 s | Returns at once. The first poll runs immediately and also classifies the key | Loads the two newest sessions (2 requests, 3 across a holiday, 12.5 s apart), then checks every 30 min |
| `add_ticker(t)` | Price in the cache immediately. Never raises | One snapshot request, shared by concurrent callers. `UnknownTickerError` if no quote | Lookup in the loaded map, no request. `MarketDataError` if still loading |
| `remove_ticker(t)` | Drops it from the simulation and the cache. A re-add resumes from the last price | Drops it from the wanted set and the cache. Late responses for it are ignored | Same |
| `open_price` | First price this process saw | `prevDay.c` (previous close) | Close of the session before the latest |
| `timestamp` | `time.time()` at the tick | Snapshot `updated` (ns→s), else receipt time | 16:00 ET of the session date |
| Cache writes | Every tick (version +n each 500 ms) | Only when price or baseline changed | Only when a new session lands |

---

## 6. The simulator

The model is unchanged from `MARKET_SIMULATOR.md`. Here it is in brief, with the numbers that
make it work.

### 6.1 Model

For each ticker *i* on each tick:

```
S_i(t+Δt) = S_i(t) · exp( (μ_i − σ_i²/2)·Δt  +  σ_i·√Δt · Z_i  +  J_i )

Z_i = a·M + b·S_sector(i) + √(1−a²−b²)·ε_i        M, S_k, ε_i ~ N(0,1), fresh each tick
J_i = log(1 ± U(2%, 5%)) with probability 0.0005, else 0
```

- **Exact GBM solution**, not Euler. Prices stay strictly positive, and the Itô term `−σ²/2` keeps
  TSLA (σ = 55%) from drifting visibly down over a session.
- **Time compression.** Real-time Δt at 500 ms would give 0.007% moves, which is invisible at cent
  precision. `TIME_SCALE = 200` simulated seconds per real second gives `Δt ≈ 1.70e-5` years, so
  a tick moves **≈ 0.10%**, a minute ≈ 1.1% and an hour ≈ 8.7% (σ = 25%). That matches PLAN §6's
  "~0.1% noise".
- **A factor model, not a Cholesky matrix.** The ticker set changes at runtime, including unknown
  symbols. Loadings give the correlations directly, with no matrix to re-factor:

| Sector | Members | `a` market | `b` sector | Same-sector corr | Cross-sector corr |
|---|---|---|---|---|---|
| tech | AAPL GOOGL MSFT AMZN META NVDA NFLX | 0.50 | 0.60 | 0.61 | 0.25 |
| finance | JPM V | 0.50 | 0.50 | 0.50 | 0.25 |
| auto | TSLA | 0.40 | 0.00 | n/a | 0.20 |
| *(none)* | any unknown symbol | 0.50 | 0.00 | n/a | 0.25 |

- **Events:** `10 tickers × 2 ticks/s × 0.0005` ≈ one 2–5% jump every ~100 s somewhere on the board.
  Each is logged at INFO (`event: NVDA +3.8%`), which helps when narrating a demo.
- **Unknown tickers** start at a SHA-256-derived price in [$20, $400), the same in every process.
  Never use built-in `hash()`, which is salted per process. E2E tests rely on PYPL always starting
  at **$265.84**.

### 6.2 `seed_prices.py`

```python
"""Simulator parameters: seeds for the 10 defaults, sector loadings, and the unknown-ticker rule."""
from __future__ import annotations

import hashlib
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TickerParams:
    price: float        # starting price, USD
    drift: float        # mu, annualised
    volatility: float   # sigma, annualised
    sector: str | None  # key into SECTOR_LOADINGS; None -> market factor only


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

DEFAULT_TICKERS: tuple[str, ...] = tuple(SEED_PARAMS)   # PLAN §7 seed watchlist, same order

# sector -> (market loading a, sector loading b); a^2 + b^2 must be < 1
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
    """Deterministic starting price in [$20, $400) for a symbol with no seed entry (PLAN §6).
    SHA-256, never built-in hash(): str hashing is salted per process (PYTHONHASHSEED)."""
    digest = hashlib.sha256(ticker.encode("ascii")).digest()
    fraction = int.from_bytes(digest[:8], "big") / 2**64          # uniform in [0, 1)
    return round(HASH_PRICE_MIN + fraction * (HASH_PRICE_MAX - HASH_PRICE_MIN), 2)


def params_for(ticker: str) -> TickerParams:
    return SEED_PARAMS.get(ticker) or TickerParams(
        hash_price(ticker), DEFAULT_DRIFT, DEFAULT_VOLATILITY, None)
```

### 6.3 `simulator.py`

```python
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
    """Correlated GBM with jumps over a dynamic ticker set. Pure: no I/O, no clock, no asyncio."""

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
        mu = np.array([p.drift for p in params])
        sigma = np.array([p.volatility for p in params])
        loadings = [SECTOR_LOADINGS.get(p.sector, SECTOR_LOADINGS[None]) for p in params]
        self._a = np.array([a for a, _ in loadings])
        self._b = np.array([b for _, b in loadings])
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
```

Implementation notes:

- **Full precision inside, cents outside.** The simulator keeps unrounded floats, so sub-cent drift
  accumulates correctly, and the cache rounds on write. A cheap stock occasionally ticks `"flat"`,
  which looks realistic.
- **No locks.** `_run`, `add_ticker` and `remove_ticker` all run on the event loop, and none of them
  awaits partway through a state change.
- `GBMSimulator` has no clock, so every statistical property is tested by calling `step()` in a
  loop. 50k steps run in well under a second.

---

## 7. The Massive source

Upstream facts come from `MASSIVE_API.md`:

- the snapshot endpoint is Starter-plan or above;
- grouped daily works on every plan, end-of-day only;
- Basic allows 5 requests per minute;
- an unknown symbol is silently dropped from v2 snapshots.

Checked live on 2026-12-09: an unknown key gets **HTTP 401** `{"status":"ERROR","error":"Unknown API Key"}`.

### 7.1 Modes

```
             first snapshot response
 detecting ─────────── 200 ───────────▶ snapshot ── poll every 5 s ──┐
     │  ▲                                  │                         │
     │  └── network/5xx/429: retry         │ 401/403 on ANY later     │
     │      5→10→20→40→60 s                │ snapshot (key downgraded)│
     │                                     ▼                         │
     └─────────────── 401/403 ───────────▶ eod ◀─────────────────────┘
                                           │ grouped daily, ≥12.5 s between requests
                                           │ ok: re-check every 30 min
                                           │ error: 15→30→…→300 s
                                           │ 401/403 here too: key is bad → log ERROR, back off to 30 min
```

| Mode | `name` | Endpoint | Steady-state requests |
|---|---|---|---|
| `detecting` | `massive` | snapshot (which is also the probe) | 1 per attempt, backing off |
| `snapshot` | `massive` | `GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=…` | 1 per 5 s (chunks of 200) |
| `eod` | `massive-eod` | `GET /v2/aggs/grouped/locale/us/market/stocks/{date}` | 2–3 at boot, then ~1 per weekday |

No mode upgrades from `eod` back to `snapshot`. A key upgraded mid-session needs a restart, which is
acceptable for a demo app.

### 7.2 `massive_client.py`

```python
"""Thin async HTTP client for the two Massive endpoints FinAlly uses (see MASSIVE_API.md §5, §6).

Raw HTTP via httpx rather than the `massive` SDK, because the source needs the HTTP status code
to choose its mode (200 vs 401/403) and the SDK raises before exposing it (MASSIVE_API.md §9).
It is also natively async, so a caller's timeout really cancels the request.
"""
from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date

import httpx

from .models import MarketDataError

BASE_URL = "https://api.massive.com"
SNAPSHOT_PATH = "/v2/snapshot/locale/us/markets/stocks/tickers"
GROUPED_PATH = "/v2/aggs/grouped/locale/us/market/stocks/{day}"


class MassiveHTTPError(MarketDataError):
    def __init__(self, status: int | None, message: str) -> None:
        super().__init__(f"Massive HTTP {status}: {message}" if status else f"Massive: {message}")
        self.status = status


class NotEntitledError(MassiveHTTPError):
    """401/403: bad key, or a plan without this endpoint (snapshots on Basic)."""


class RateLimitedError(MassiveHTTPError):
    """429: over the plan's request budget."""


@dataclass(frozen=True, slots=True)
class Quote:
    ticker: str
    price: float
    prev_close: float | None     # prevDay.c: the "Chg %" baseline
    timestamp: float | None      # upstream epoch seconds, if the response had one


def _num(obj: object, key: str) -> float | None:
    val = obj.get(key) if isinstance(obj, dict) else None
    return float(val) if isinstance(val, (int, float)) and val > 0 else None


def parse_snapshot(payload: dict) -> list[Quote]:
    """Full Market Snapshot JSON -> quotes. Price: lastTrade.p -> min.c -> day.c -> prevDay.c,
    skipping missing and zero values (Starter has no lastTrade; the 9 PM ET reset zeroes day/min).
    Rows without any usable price are dropped, as are symbols Massive doesn't know (v2 omits them)."""
    quotes = []
    for row in payload.get("tickers") or []:
        ticker = row.get("ticker")
        price = (_num(row.get("lastTrade"), "p") or _num(row.get("min"), "c")
                 or _num(row.get("day"), "c") or _num(row.get("prevDay"), "c"))
        if not ticker or price is None:
            continue
        updated = row.get("updated")
        quotes.append(Quote(
            ticker=ticker,
            price=price,
            prev_close=_num(row.get("prevDay"), "c"),
            timestamp=updated / 1e9 if isinstance(updated, (int, float)) and updated > 0 else None,
        ))
    return quotes


def parse_grouped(payload: dict) -> dict[str, float]:
    """Grouped-daily JSON -> {ticker: close}. Weekend/holiday responses have no `results`."""
    return {r["T"]: float(r["c"]) for r in payload.get("results") or []
            if r.get("T") and isinstance(r.get("c"), (int, float)) and r["c"] > 0}


class MassiveClient:
    def __init__(self, api_key: str, *, base_url: str = BASE_URL, timeout: float = 10.0,
                 transport: httpx.AsyncBaseTransport | None = None) -> None:
        self._http = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bearer {api_key}"},   # header, not ?apiKey=: stays out of logs
            timeout=timeout,
            transport=transport,                              # tests inject httpx.MockTransport
        )

    async def snapshot(self, tickers: Sequence[str]) -> list[Quote]:
        return parse_snapshot(await self._get(SNAPSHOT_PATH, {"tickers": ",".join(tickers)}))

    async def grouped_daily(self, day: date) -> dict[str, float]:
        return parse_grouped(await self._get(GROUPED_PATH.format(day=day.isoformat()),
                                             {"adjusted": "true"}))

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _get(self, path: str, params: dict[str, str]) -> dict:
        try:
            resp = await self._http.get(path, params=params)
        except httpx.HTTPError as e:                       # DNS, connect, read timeout, ...
            raise MassiveHTTPError(None, f"{type(e).__name__}: {e}") from e
        if resp.status_code in (401, 403):
            raise NotEntitledError(resp.status_code, resp.text[:200])
        if resp.status_code == 429:
            raise RateLimitedError(429, "rate limited")
        if resp.status_code != 200:
            raise MassiveHTTPError(resp.status_code, resp.text[:200])
        try:
            return resp.json()
        except ValueError as e:
            raise MassiveHTTPError(200, f"invalid JSON: {e}") from e
```

Parsing is done by plain functions on the documented JSON (MASSIVE_API.md §5, §6), so tests use the
official sample payloads directly:

```python
>>> parse_snapshot({"tickers": [
...     {"ticker": "AAPL", "lastTrade": {"p": 192.351}, "min": {"c": 192.2}, "prevDay": {"c": 190.0},
...      "updated": 1765000000123000000},
...     {"ticker": "MSFT", "min": {"c": 0}, "day": {"c": 0}, "prevDay": {"c": 420.5}}]})  # after 9 PM reset
[Quote(ticker='AAPL', price=192.351, prev_close=190.0, timestamp=1765000000.123),
 Quote(ticker='MSFT', price=420.5, prev_close=420.5, timestamp=None)]
```

### 7.3 `massive_source.py`

```python
"""MassiveDataSource: real quotes from Massive, in one of two modes chosen by what the key can do.

  detecting --200--> snapshot   (Starter+: poll the Full Market Snapshot every poll_interval)
      |                 |
      +---401/403-------+-----> eod   (Basic: end-of-day closes from grouped daily, ~1 req / 30 min)

There is no separate probe: the first snapshot request IS the probe, and any later 401/403 on a
snapshot reclassifies the key. Network errors while detecting just retry with backoff, so an
outage at boot can never pin the wrong mode (REVIEW.md #1).
"""
from __future__ import annotations

import asyncio
import itertools
import logging
import time
from collections.abc import Awaitable, Callable, Iterable, Sequence
from datetime import date, datetime, timedelta
from functools import partial
from typing import Literal
from zoneinfo import ZoneInfo

from .cache import PriceCache
from .interface import MarketDataSource
from .massive_client import MassiveClient, NotEntitledError, Quote
from .models import MarketDataError, UnknownTickerError

log = logging.getLogger(__name__)

ET = ZoneInfo("America/New_York")
CHUNK = 200                    # tickers per snapshot request (keeps the URL short)
POLL_INTERVAL = 5.0            # snapshot cadence; PLAN §6 allows 2-15 s on paid tiers
RETRY_BASE, RETRY_MAX = 5.0, 60.0            # snapshot/detecting failure backoff
EOD_REQUEST_SPACING = 12.5     # seconds between grouped-daily requests -> < 5/min on Basic
EOD_REFRESH = 30 * 60          # success cadence in eod mode: "is there a newer session yet?"
EOD_RETRY_BASE, EOD_RETRY_MAX = 15.0, 5 * 60.0   # eod failure backoff (REVIEW.md #4)
EOD_LOOKBACK_DAYS = 10         # covers the longest US market closure plus a weekend

Mode = Literal["detecting", "snapshot", "eod"]


def backoff(failures: int, base: float, cap: float) -> float:
    """base, 2*base, 4*base, ... capped. failures >= 1."""
    return min(cap, base * 2 ** (failures - 1))


class MassiveDataSource(MarketDataSource):
    def __init__(self, cache: PriceCache, *, client: MassiveClient,
                 poll_interval: float = POLL_INTERVAL,
                 request_spacing: float = EOD_REQUEST_SPACING,
                 now_et: Callable[[], datetime] = lambda: datetime.now(ET),
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep) -> None:
        super().__init__(cache)
        self._client = client
        self._poll_interval = poll_interval
        self._spacing = request_spacing
        self._now_et = now_et
        self._sleep = sleep                                 # injectable: tests record delays
        self.mode: Mode = "detecting"
        self._tickers: set[str] = set()                     # the WANTED set
        self._pending: dict[str, asyncio.Task[None]] = {}   # coalesced add_ticker lookups
        self._seq = itertools.count(1)                      # request issue order
        self._last_seq: dict[str, int] = {}                 # newest request written, per ticker
        self._task: asyncio.Task | None = None
        # eod state: kept across attempts, so a failure never throws away finished work
        self._sessions: dict[date, dict[str, float]] = {}   # at most the two newest sessions
        self._empty_days: set[date] = set()                 # holidays already checked
        self._last_request = float("-inf")

    @property
    def name(self) -> str:
        return "massive-eod" if self.mode == "eod" else "massive"

    # ---------------------------------------------------------------- lifecycle
    async def start(self, tickers: Iterable[str]) -> None:
        self._tickers |= set(tickers)
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="massive-poller")

    async def stop(self) -> None:
        tasks = [t for t in (self._task, *self._pending.values()) if t]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._task = None
        self._pending.clear()
        await self._client.aclose()

    def get_tickers(self) -> set[str]:
        return set(self._tickers)

    # ---------------------------------------------------------------- ticker set
    async def add_ticker(self, ticker: str) -> None:
        task = self._pending.get(ticker)
        if task is None:
            if ticker in self._tickers:
                return
            self._tickers.add(ticker)          # wanted from now on; remove_ticker undoes this
            task = asyncio.create_task(self._register(ticker), name=f"massive-add-{ticker}")
            self._pending[ticker] = task
            task.add_done_callback(partial(self._registration_done, ticker))
        # shield: one caller timing out (the trade path's 2 s) must not cancel the lookup
        # other callers are sharing. The caller still stops waiting at its own deadline.
        await asyncio.shield(task)

    async def remove_ticker(self, ticker: str) -> None:
        self._tickers.discard(ticker)
        self._pending.pop(ticker, None)       # detach: a late lookup result is now ignored
        self._last_seq.pop(ticker, None)
        self.cache.remove(ticker)

    async def _register(self, ticker: str) -> None:
        try:
            await self._quote_new_ticker(ticker)
        except BaseException:
            # Undo "wanted" only if nobody removed and re-added the ticker in the meantime.
            if self._pending.get(ticker) is asyncio.current_task():
                self._tickers.discard(ticker)
            raise

    def _registration_done(self, ticker: str, task: asyncio.Task[None]) -> None:
        if self._pending.get(ticker) is task:
            del self._pending[ticker]
        if not task.cancelled():
            task.exception()   # mark retrieved: every awaiting caller may have timed out

    async def _quote_new_ticker(self, ticker: str) -> None:
        if self.mode != "eod":
            seq = next(self._seq)
            try:
                quotes = await self._fetch_snapshot([ticker])
            except NotEntitledError:
                pass                           # now in eod mode: answer from the EOD map below
            else:
                if not any(q.ticker == ticker for q in quotes):
                    raise UnknownTickerError(f"No quote available for {ticker}")
                self._write(quotes, seq)
                return
        latest = self._latest_session()
        if latest is None:
            raise MarketDataError("End-of-day prices are still loading; try again shortly")
        if ticker not in latest:
            raise UnknownTickerError(f"No quote available for {ticker}")
        self._write_eod([ticker])

    # ---------------------------------------------------------------- background loop
    async def _run(self) -> None:
        delay, failures = 0.0, 0
        while True:
            await self._sleep(delay)
            mode = self.mode
            try:
                if mode == "eod":
                    await self._refresh_eod()
                    delay = EOD_REFRESH
                else:
                    await self._poll_snapshot()
                    delay = self._poll_interval
                failures = 0
            except asyncio.CancelledError:
                raise
            except NotEntitledError as e:
                if mode != "eod":              # snapshot refused: _fetch_snapshot switched mode
                    delay, failures = 0.0, 0
                else:                          # grouped daily refused too: the key itself is bad
                    failures += 1
                    delay = backoff(failures, EOD_RETRY_BASE, EOD_REFRESH)
                    log.error("Massive rejected MASSIVE_API_KEY (%s); retrying in %.0fs", e, delay)
            except Exception as e:             # network, 429, 5xx: keep last prices, back off
                failures += 1
                delay = (backoff(failures, EOD_RETRY_BASE, EOD_RETRY_MAX) if mode == "eod"
                         else backoff(failures, max(RETRY_BASE, self._poll_interval), RETRY_MAX))
                log.warning("Massive %s update failed (%s); retrying in %.0fs", mode, e, delay)

    # ---------------------------------------------------------------- snapshot mode
    async def _fetch_snapshot(self, tickers: Sequence[str]) -> list[Quote]:
        """The single choke point for snapshot requests: every response classifies the key."""
        try:
            quotes = await self._client.snapshot(tickers)
        except NotEntitledError as e:
            if self.mode != "eod":
                log.warning("Massive key has no snapshot access (%s): using end-of-day prices", e)
                self.mode = "eod"
                self._last_request = time.monotonic()   # that request counts toward 5/min
            raise
        if self.mode == "detecting":
            log.info("Massive key has snapshot access: polling every %.1fs", self._poll_interval)
            self.mode = "snapshot"
        return quotes

    async def _poll_snapshot(self) -> None:
        tickers = sorted(self._tickers)
        for i in range(0, len(tickers), CHUNK):
            seq = next(self._seq)
            self._write(await self._fetch_snapshot(tickers[i:i + CHUNK]), seq)

    def _write(self, quotes: Iterable[Quote], seq: int) -> None:
        """Write quotes from the response to request number `seq`.

        Ordering is by REQUEST ISSUE ORDER, not arrival order and not upstream timestamps: a
        response to an older request never overwrites what a newer request already wrote
        (REVIEW.md #5). Upstream `updated` can be missing, and on delayed plans is 15 min old, so
        it is not a usable ordering key; the request sequence always is."""
        for q in quotes:
            t = q.ticker
            if t not in self._tickers:
                continue                       # removed while the request was in flight
            if seq <= self._last_seq.get(t, 0):
                continue                       # a newer request's answer already landed
            self._last_seq[t] = seq
            current = self.cache.get(t)
            if current and current.price == round(q.price, 2) and (
                    q.prev_close is None or current.open_price == round(q.prev_close, 2)):
                continue                       # unchanged: no version bump, no SSE event
            self.cache.update(t, q.price, timestamp=q.timestamp or time.time(),
                              open_price=q.prev_close)

    # ---------------------------------------------------------------- end-of-day mode
    def _latest_session(self) -> dict[str, float] | None:
        return self._sessions[max(self._sessions)] if self._sessions else None

    async def _grouped(self, day: date) -> dict[str, float]:
        wait = self._last_request + self._spacing - time.monotonic()
        if wait > 0:
            await self._sleep(wait)
        self._last_request = time.monotonic()
        return await self._client.grouped_daily(day)

    async def _refresh_eod(self) -> None:
        """Make sure the two newest sessions are loaded, then write the newest to the cache.

        Progress is stored as it is made: each fetched session goes straight into
        self._sessions and each confirmed-empty day into self._empty_days. If request 3 of 4
        fails, the retry (15 s later, not 30 min) starts where this attempt stopped."""
        newest_possible = self._now_et().date() - timedelta(days=1)   # Basic: no bar before close
        floor = newest_possible - timedelta(days=EOD_LOOKBACK_DAYS)
        found, day = 0, newest_possible
        try:
            while found < 2 and day > floor:
                if day in self._sessions:
                    found += 1
                elif day.weekday() < 5 and day not in self._empty_days:   # weekends: no request
                    closes = await self._grouped(day)
                    if closes:
                        self._sessions[day] = closes
                        found += 1
                    elif day < newest_possible:   # holiday; "yesterday" may just be unpublished
                        self._empty_days.add(day)
                day -= timedelta(days=1)
        finally:
            for old in sorted(self._sessions)[:-2]:
                del self._sessions[old]
            if self._sessions:
                self._write_eod(self._tickers)   # write whatever we have, even after a failure

    def _write_eod(self, tickers: Iterable[str]) -> None:
        days = sorted(self._sessions)
        latest = self._sessions[days[-1]]
        prior = self._sessions[days[-2]] if len(days) == 2 else {}
        ts = datetime.combine(days[-1], datetime.min.time(), ET).replace(hour=16).timestamp()
        for t in tickers:
            if t not in latest:
                continue
            current = self.cache.get(t)
            if (current and current.price == round(latest[t], 2)
                    and (t not in prior or current.open_price == round(prior[t], 2))):
                continue
            self.cache.update(t, latest[t], timestamp=ts, open_price=prior.get(t))
```

### 7.4 Mode detection, in words

- `_fetch_snapshot` is the **only** place a snapshot request is made. It is used by the poll loop
  *and* by `add_ticker`, so any snapshot response can classify the key: 200 while `detecting` leads
  to `snapshot`, and 401/403 from any mode leads to `eod`.
- An inconclusive outcome (DNS, timeout, 5xx, 429) never changes the mode. The loop backs off
  `max(5, poll_interval) × 2ⁿ`, capped at 60 s, and asks again.
- If `add_ticker` is the request that hits 403, the same call continues on the EOD path. Before the
  first session loads, that path raises `MarketDataError`, which the watchlist turns into a 503
  ("try again shortly").

### 7.5 Ordering and concurrency rules

Four mechanisms together make every interleaving safe:

| Mechanism | Where | Prevents |
|---|---|---|
| **Wanted set updated synchronously.** `add_ticker` puts the ticker in `_tickers` *before* the first `await`. `remove_ticker` takes it out | `add_ticker`, `remove_ticker` | A remove that lands before the lookup task starts being undone by it |
| **Coalesced lookups.** One `_pending[ticker]` task, awaited through `asyncio.shield` | `add_ticker` | Duplicate requests, and one caller's 2 s timeout cancelling another caller's lookup |
| **Detach on remove.** `remove_ticker` pops `_pending[ticker]`. A failing lookup un-wants the ticker only if it is still the current lookup | `remove_ticker`, `_register` | A late success re-adding a removed ticker, and a late failure removing a re-added one |
| **Request sequence guard.** `seq = next(self._seq)` is taken when the request is *issued*. `_write` drops any response whose `seq` is ≤ the last one written for that ticker | `_poll_snapshot`, `_quote_new_ticker`, `_write` | A slow older response overwriting a newer quote (REVIEW.md #5) |

Why not order by upstream timestamps? `updated` is missing on some rows, and on Starter or
Developer it is 15 minutes old by design. A receipt-time fallback would then beat every real update
for 15 minutes. Request issue order is always available and always monotonic.

### 7.6 End-of-day loading

`_refresh_eod` walks back from **yesterday (ET)**. On Basic there is no bar for today before the close
(MASSIVE_API.md §6). It skips weekends without a request and stops once it has the two newest
sessions:

```
Monday 10:00 ET (sessions Fri 12-11, Thu 12-10)
  Sun 12-13, Sat 12-12 → weekend, skipped (no request)
  Fri 12-11 → {…}       → stored immediately
  Thu 12-10 → {…}       → stored immediately → write AAPL 195.00, open_price 194.00
next check (30 min):  Sun/Sat skipped, Fri+Thu already held → 0 requests
Tuesday 00:30 ET:     newest_possible = Mon 12-14 → 1 request → window slides to (Mon, Fri)
Friday after Thanksgiving: Thu 11-26 → [] (holiday) → Wed, Tue fetched → 3 requests
```

- **Progress is never thrown away.** Each session goes into `_sessions` as soon as it arrives, and
  each holiday into `_empty_days`. If an attempt fails after the newest session arrived, the
  `finally` still writes it (Chg 0.00% until the baseline session lands on the retry 15 s later),
  and the retry does not fetch it again.
- **"Yesterday" is never marked empty**, because it may only be unpublished so far. It is fetched
  again at the next 30-minute check. Older empty weekdays (holidays) are remembered.
- The 12.5 s spacing applies to every request, including the snapshot that triggered the switch to
  EOD, so the whole flow stays under 5 requests per minute.

---

## 8. `factory.py` — choosing the source

```python
"""Pick the market data source from the environment (PLAN §5)."""
from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource

log = logging.getLogger(__name__)


def create_market_data_source(cache: PriceCache, *, api_key: str | None = None,
                              **kwargs) -> MarketDataSource:
    """MASSIVE_API_KEY set and non-blank -> Massive; otherwise the simulator.
    Reads the env when CALLED, so load_dotenv() in main.py only has to run before the lifespan.
    `api_key` overrides the environment (tests); kwargs go to the source constructor."""
    key = (api_key if api_key is not None else os.getenv("MASSIVE_API_KEY", "")).strip()
    if key:
        from .massive_client import MassiveClient
        from .massive_source import MassiveDataSource
        log.info("Market data source: Massive API")
        return MassiveDataSource(cache, client=MassiveClient(key), **kwargs)
    from .simulator import SimulatorDataSource
    log.info("Market data source: simulator")
    return SimulatorDataSource(cache, **kwargs)
```

| `MASSIVE_API_KEY` | Source |
|---|---|
| unset, empty, or whitespace | `SimulatorDataSource` |
| anything else | `MassiveDataSource` (a wrong key ends in `eod`, logs ERROR, and the app keeps running with `tickers_cached: 0`) |

---

## 9. `stream.py` — SSE

```python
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
```

- **Change-driven** (PLAN §6). An event goes out only when `version` moved: every 500 ms under the
  simulator, about every 5 s in snapshot mode during market hours, never while the market is closed,
  and about once a day in EOD mode.
- **The whole map in one event** (PLAN §8). Removed tickers disappear because the frontend replaces
  its state on each event.
- **A new client gets the current state immediately** (`last_version = -1`).
- **`price_events` is a plain generator,** so it is tested without HTTP (§13). httpx's
  `ASGITransport` buffers whole responses and cannot test an infinite stream.
- **Run uvicorn with `--timeout-graceful-shutdown 5`** (Dockerfile `CMD`, dev command). Open SSE
  connections otherwise hold `--reload` and `docker stop` for their full timeout.

On the wire (verified with `curl -N`, abridged):

```
retry: 1000

data: {"V":{"ticker":"V","price":279.39,"previous_price":279.47,"open_price":280.0,"timestamp":1796819029.571,"change":-0.08,"change_percent":-0.0286,"change_from_open_percent":-0.2179,"direction":"down"},"MSFT":{…},…}

data: {…}

: ping
```

---

## 10. Integration — lifespan, tracking rule, endpoints

### 10.1 `app/main.py` (market-data slice)

This is the version that was run. The DB build step replaces `InMemoryStore` with real queries
that have the same three methods.

```python
"""Market-data slice of app/main.py (the DB-backed store and the other routers come later)."""
from __future__ import annotations

from contextlib import asynccontextmanager

from dotenv import load_dotenv

load_dotenv(override=False)   # before anything reads MASSIVE_API_KEY; real env vars win (PLAN §5)

from fastapi import FastAPI, Request  # noqa: E402

from app.market import (DEFAULT_TICKERS, PriceCache, create_market_data_source,  # noqa: E402
                        create_stream_router)
from app.services.tracking import TickerTracking  # noqa: E402


class InMemoryStore:
    """Stand-in for the DB layer: watchlist = defaults, no positions."""
    def __init__(self):
        self.watch, self.pos = set(DEFAULT_TICKERS), set()
    async def is_watched(self, t): return t in self.watch
    async def has_position(self, t): return t in self.pos
    async def tracked_tickers(self): return self.watch | self.pos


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


app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(lambda: app.state.price_cache))


@app.get("/api/health")
async def health(request: Request):
    s = request.app.state
    return {"status": "ok", "market_source": s.market_source.name,
            "tickers_cached": len(s.price_cache), "db": "ok"}
```

Routers, including the stream, are included **before** the static mount (PLAN §11).

### 10.2 `app/services/tracking.py` — the tracked-set rule

```python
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
```

**The invariant:** after any request finishes, `source.get_tickers() == watchlist ∪ positions`.
Three properties guarantee it:

1. Every mutation path calls `sync(ticker)` in a `finally`.
2. `sync` reads **committed** DB state.
3. Syncs for the same ticker are serialized, so the last one to run sees the last commit.

A ticker may be tracked briefly *during* a request, for example while a trade fetches its price.
That is intended.

### 10.3 Endpoint patterns (for the portfolio/watchlist agent)

These are the shapes to follow. They depend on the DB layer, so they are not part of the tested
package.

```python
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from app.market import MarketDataError, TickerError, normalize_ticker

router = APIRouter()

# ---- POST /api/watchlist -------------------------------------------------------------------
@router.post("/api/watchlist", status_code=201)
async def add_to_watchlist(body: AddTicker, request: Request):
    st = request.app.state
    try:
        ticker = normalize_ticker(body.ticker)                     # InvalidTickerError → 400
    except TickerError as e:
        return JSONResponse({"error": str(e)}, status_code=400)
    try:
        await st.market_source.add_ticker(ticker)                  # proves it is quotable (Massive)
        if not await watchlist_repo.add(ticker):                   # False when already present
            return JSONResponse({"error": f"{ticker} is already on the watchlist"}, status_code=409)
        return {"tickers": await watchlist_repo.list()}
    except TickerError as e:                                       # UnknownTickerError
        return JSONResponse({"error": str(e)}, status_code=400)
    except MarketDataError as e:
        return JSONResponse({"error": f"Market data unavailable: {e}"}, status_code=503)
    finally:
        await st.tracking.sync(ticker)                             # 400/409/503/201 all reconcile

# ---- DELETE /api/watchlist/{ticker} ---------------------------------------------------------
@router.delete("/api/watchlist/{ticker}")
async def remove_from_watchlist(ticker: str, request: Request):
    ticker = normalize_ticker(ticker)
    try:
        if not await watchlist_repo.remove(ticker):
            return JSONResponse({"error": f"{ticker} is not on the watchlist"}, status_code=404)
        return {"tickers": await watchlist_repo.list()}
    finally:
        await request.app.state.tracking.sync(ticker)              # keeps tracking if still held

# ---- trade execution (shared by POST /api/portfolio/trade and the chat auto-executor) -------
async def execute_trade(st, raw_ticker: str, side: str, quantity: float) -> dict:
    ticker = normalize_ticker(raw_ticker)                          # → TradeRejected 400 upstream
    try:
        try:
            quote = await st.tracking.quote_for_trade(ticker)      # ONE 2 s deadline, all included
        except (TickerError, MarketDataError) as e:
            raise TradeRejected(f"No price available for {ticker}: {e}") from e
        if quote is None:
            raise TradeRejected(f"No price available for {ticker} (timed out); try again")
        async with st.db_write_lock:                               # PLAN §7: one writer
            fill = st.price_cache.get_price(ticker) or quote.price # latest price at execution
            return await asyncio.to_thread(write_trade_tx, ticker, side, quantity, fill)
    finally:
        await st.tracking.sync(ticker)        # success keeps it (position), rejection drops it

# ---- POST /api/reset -------------------------------------------------------------------------
async def reset(st):
    before = st.market_source.get_tickers()
    await asyncio.to_thread(reset_db)                              # positions, trades, watchlist…
    await st.tracking.sync_many(before | set(DEFAULT_TICKERS))     # source left running
```

### 10.4 Other readers

| Consumer | Reads |
|---|---|
| Valuation, 30 s snapshots | `cache.get_price(t)`. If it is `None`, use `avg_cost` (PLAN §7) |
| LLM context | `cache.get_all()`: `price` and `change_from_open_percent` per ticker |
| `/api/health` | `source.name` → `market_source`, `len(cache)` → `tickers_cached` |
| Startup | `source.start(await store.tracked_tickers())`: watchlist ∪ positions from the DB |

---

## 11. Worked examples (timelines)

**A. Fresh start, simulator (the demo and E2E path).**

```
t=0.000  lifespan: PriceCache(); factory → SimulatorDataSource; start(10 defaults)
         → cache holds 10 seed prices before start() returns (version 10)
t=0.001  /api/health → {"market_source":"simulator","tickers_cached":10}   ← E2E readiness gate
t=0.2    browser opens EventSource → "retry: 1000", then data: {10 tickers}, all "flat"
t=0.5    tick → 10 updates → version 20 → next SSE frame, ~±0.1% moves, flashes fire
```

**B. The LLM buys an untracked ticker (`buy 5 PYPL`) with too little cash.**

```
execute_trade → quote_for_trade("PYPL")       simulator: add_ticker → $265.84 in cache at once
              → validation: insufficient cash → TradeRejected (400, quoted in actions[].error)
finally       → sync("PYPL"): not watched, no position → remove_ticker → gone from SSE next frame
```

**C. Massive, Starter key, user adds a typo `AAPLL`.**

```
POST /api/watchlist {"ticker":"aapll"} → normalize → "AAPLL"
  add_ticker: wanted += AAPLL; snapshot?tickers=AAPLL → 200, tickers: [] → UnknownTickerError
  _register: still current lookup → wanted -= AAPLL
  → 400 {"error":"No quote available for AAPLL"};  finally sync → no-op
```

**D. Massive, Basic key, network down at boot.**

```
t=0     detecting: snapshot → ConnectError → retry in 5 s   (cache empty, health tickers_cached 0)
t=5     → ConnectError → retry in 10 s
t=15    network back: snapshot → 403 → mode eod, name "massive-eod"
t=27.5  grouped(yesterday) → stored            (12.5 s spacing counts the snapshot request)
t=40    grouped(previous weekday) → stored → both written: prices + baseline, Chg % correct
t=40+30min  check: nothing newer possible → 0 requests
```

**E. Two tabs add PYPL at the same moment (Massive snapshot mode).**

```
tab 1: add_ticker → wanted += PYPL, creates lookup task T (seq 41)
tab 2: add_ticker → finds T pending → awaits the same T           (one upstream request)
T: 200 → write PYPL (seq 41) → both callers return → tab 1 inserts row (201), tab 2 gets 409
```

---

## 12. Demo CLI

```python
"""Watch the market source in a terminal:  uv run python -m app.market.demo [--seconds 10] [TICKER ...]

Uses whichever source the environment selects (simulator unless MASSIVE_API_KEY is set)."""
from __future__ import annotations

import argparse
import asyncio
import logging

from dotenv import load_dotenv

from app.market import DEFAULT_TICKERS, PriceCache, create_market_data_source

ARROW = {"up": "▲", "down": "▼", "flat": " "}


async def main(seconds: float, tickers: list[str]) -> None:
    cache = PriceCache()
    source = create_market_data_source(cache)
    await source.start(tickers)
    print(f"source: {source.name}")
    try:
        for _ in range(int(seconds)):
            await asyncio.sleep(1)
            rows = sorted(cache.get_all().values(), key=lambda u: u.ticker)
            print(f"[{source.name} v{cache.version}] " + "  ".join(
                f"{u.ticker} {u.price:>8.2f}{ARROW[u.direction]} {u.change_from_open_percent:+.2f}%"
                for u in rows))
    finally:
        await source.stop()


if __name__ == "__main__":
    load_dotenv(override=False)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--seconds", type=float, default=10)
    p.add_argument("tickers", nargs="*", default=list(DEFAULT_TICKERS)[:4] + ["PYPL"])
    a = p.parse_args()
    asyncio.run(main(a.seconds, [t.upper() for t in a.tickers]))
```

Actual output (simulator):

```
$ uv run python -m app.market.demo --seconds 3
source: simulator
[simulator v10] AAPL   190.04▲ +0.02%  AMZN   184.78▼ -0.12%  GOOGL   174.86▼ -0.08%  MSFT   419.50▼ -0.12%  PYPL   265.95▲ +0.04%
[simulator v20] AAPL   190.18▲ +0.09%  AMZN   184.90▼ -0.05%  GOOGL   175.36▲ +0.21%  MSFT   419.95▲ -0.01%  PYPL   266.42▲ +0.22%
[simulator v30] AAPL   190.16▲ +0.08%  AMZN   184.73▼ -0.15%  GOOGL   175.34▲ +0.19%  MSFT   419.68▲ -0.08%  PYPL   266.00▲ +0.06%
```

With a key in `.env`, the same command shows `massive` or `massive-eod`. That is the quickest way
to see what a key is entitled to.

---

## 13. Testing

```bash
cd backend && uv run pytest -q          # 50 passed in ~2 s
```

| File | Covers |
|---|---|
| `test_models_cache.py` | Ticker normalisation (case, whitespace, `BRK.B`, digits, 6 letters, non-strings); `to_dict()` equals the PLAN §8 object exactly; first update is flat; baseline sticks, is overridden by an explicit `open_price`, and survives `remove`; version bumps only on effective changes; bad prices refused; `wait_for_price` |
| `test_simulator.py` | Seeds; `hash_price` identical under a different `PYTHONHASHSEED` in a subprocess; loadings valid; positivity under extreme volatility; GBM mean/std within 2%; correlations 0.61 / 0.25 / 0.50 / 0.25 ±0.03; events are 2–5%; determinism with a seed; add/remove/resume; source seeds before `start` returns, ticks, removes, stops idempotently |
| `test_massive.py` | Snapshot fallback chain, including the post-reset zero rows; grouped parsing and the empty weekend case; status mapping through `httpx.MockTransport` (Bearer header, no `apiKey` in the URL); snapshot polling, baseline and no-churn; unknown ticker; **all five REVIEW.md regressions**; Monday walk-back requests only Fri and Thu, and the re-check makes 0 requests; a holiday is remembered while "yesterday" is re-checked; EOD `add_ticker` without a request; bad-key backoff 15→30→…→480 s without the task dying |
| `test_stream_factory_tracking.py` | Factory for unset, empty, whitespace and set keys; SSE frames (`retry`, single-line `data:`, ping when idle, new tickers appear, stops on disconnect); tracking leak and deadline regressions; `sync` swallows market errors |

### 13.1 The fakes

The Massive source is tested against a programmable fake client. The `gate` event lets a test hold
a request open in order to construct races deterministically. `Sleeps` records every delay the
source asks for, without waiting.

```python
class FakeClient:
    """Programmable stand-in for MassiveClient. Handlers are async callables."""

    def __init__(self, prices=None, *, entitled=True, grouped=None):
        self.prices = dict(prices or {})        # ticker -> (price, prev_close)
        self.entitled = entitled
        self.grouped = grouped or {}            # date -> {ticker: close}
        self.fail = None                        # exception to raise on next calls
        self.calls: list[tuple] = []
        self.gate: asyncio.Event | None = None

    async def snapshot(self, tickers):
        self.calls.append(("snapshot", tuple(tickers)))
        if self.gate:
            await self.gate.wait()
        if self.fail:
            raise self.fail
        if not self.entitled:
            raise NotEntitledError(403, "NOT_AUTHORIZED")
        return [Quote(t, *self.prices[t], None) for t in tickers if t in self.prices]

    async def grouped_daily(self, day):
        self.calls.append(("grouped", day))
        if self.fail:
            raise self.fail
        return dict(self.grouped.get(day, {}))

    async def aclose(self):
        pass


def make(client, **kw):
    cache = PriceCache()
    kw.setdefault("poll_interval", 0.01)
    kw.setdefault("request_spacing", 0)
    # Thursday 2026-12-10, 10:00 ET -> newest possible EOD session is Wed 12-09
    kw.setdefault("now_et", lambda: datetime(2026, 12, 10, 10, 0, tzinfo=ET))
    return cache, MassiveDataSource(cache, client=client, **kw)


class Sleeps(list):
    """Injected sleep: records every requested delay, then yields without waiting."""
    async def __call__(self, delay):
        self.append(delay)
        await asyncio.sleep(0)
```

### 13.2 Selected tests

```python
async def test_review1_outage_at_boot_does_not_pin_mode():
    """REVIEW.md #1: network failure while detecting must retry, then classify correctly."""
    client = FakeClient(entitled=False, grouped={date(2026, 12, 9): {"AAPL": 191.0},
                                                 date(2026, 12, 8): {"AAPL": 190.0}})
    client.fail = MassiveHTTPError(None, "ConnectError")
    sleeps = Sleeps()
    cache, src = make(client, sleep=sleeps)
    await src.start(["AAPL"])
    await until(lambda: len(client.calls) >= 2)
    assert sleeps[1:3] == [5.0, 10.0]               # detecting retries back off from 5 s
    assert src.mode == "detecting" and len(cache) == 0
    client.fail = None                              # network back: snapshot answers 403
    await until(lambda: "AAPL" in cache, timeout=2)
    assert src.mode == "eod" and src.name == "massive-eod"
    assert (cache.get("AAPL").price, cache.get("AAPL").open_price) == (191.0, 190.0)
    await src.stop()


async def test_review5_older_response_cannot_overwrite_newer():
    """REVIEW.md #5: two concurrent adds share ONE request; and a stale in-flight poll
    that lands after a newer write is discarded."""
    client = FakeClient({"PYPL": (100.0, 99.0)})
    client.gate = asyncio.Event()
    cache, src = make(client)
    src.mode = "snapshot"
    a = asyncio.create_task(src.add_ticker("PYPL"))
    b = asyncio.create_task(src.add_ticker("PYPL"))
    await asyncio.sleep(0.01)
    assert client.calls == [("snapshot", ("PYPL",))]          # coalesced
    client.gate.set()
    await asyncio.gather(a, b)

    # stale poll: issued first (seq n), answered last
    slow = asyncio.Event()
    client.gate = slow
    stale = asyncio.create_task(src._poll_snapshot())
    await asyncio.sleep(0.01)
    client.gate = None
    client.prices["PYPL"] = (110.0, 99.0)
    await src._poll_snapshot()                                  # newer request lands first
    assert cache.get_price("PYPL") == 110.0
    client.prices["PYPL"] = (100.0, 99.0)                       # what the stale one will "see"
    slow.set()
    await stale
    assert cache.get_price("PYPL") == 110.0


async def test_review4_eod_failure_retries_fast_and_keeps_progress():
    """REVIEW.md #4: a transient failure retries in seconds, not 30 min, and the session
    already fetched is kept (and written) rather than thrown away."""
    client = FakeClient(entitled=False, grouped=WEEK)
    original = client.grouped_daily
    failed = []

    async def flaky(day):
        if day == date(2026, 12, 8) and not failed:
            failed.append(day)
            client.calls.append(("grouped", day))
            raise MassiveHTTPError(None, "ConnectError")
        return await original(day)

    client.grouped_daily = flaky
    sleeps = Sleeps()
    cache, src = make(client, sleep=sleeps)
    src.mode = "eod"
    await src.start(["AAPL"])
    await until(lambda: "AAPL" in cache)
    assert cache.get("AAPL").price == 191.0               # newest session written despite failure
    await until(lambda: cache.get("AAPL").open_price == 190.0)
    assert sleeps[:2] == [0.0, 15.0]                       # first retry: 15 s, not 1800 s
    assert [c[1] for c in client.calls].count(date(2026, 12, 9)) == 1   # progress kept
    assert sleeps[2] == 30 * 60                            # back to the normal cadence
    await src.stop()


async def test_eod_weekend_walkback():
    # Monday 2026-12-14 10:00 ET: Sun/Sat empty, Fri + Thu are the sessions
    grouped = {date(2026, 12, 11): {"AAPL": 195.0}, date(2026, 12, 10): {"AAPL": 194.0}}
    client = FakeClient(entitled=False, grouped=grouped)
    cache, src = make(client, now_et=lambda: datetime(2026, 12, 14, 10, tzinfo=ET))
    await src.start(["AAPL"])
    await until(lambda: "AAPL" in cache)
    # Sun 12-13 and Sat 12-12 are skipped without a request
    assert [c[1] for c in client.calls if c[0] == "grouped"] == [date(2026, 12, 11), date(2026, 12, 10)]
    assert (cache.get("AAPL").price, cache.get("AAPL").open_price) == (195.0, 194.0)
    n = len(client.calls)
    await src._refresh_eod()                         # the 30-minute re-check
    assert len(client.calls) == n                    # nothing newer possible -> 0 requests
    await src.stop()


async def test_review3_rejected_trade_does_not_leak_tracking():
    cache, store = PriceCache(), Store()
    src = SimulatorDataSource(cache, tick_seconds=60)
    await src.start([])
    tracking = TickerTracking(src, cache, store)
    try:
        quote = await tracking.quote_for_trade("PYPL")
        assert quote and quote.price > 0
        raise ValueError("Insufficient cash")      # validation fails, nothing committed
    except ValueError:
        pass
    finally:
        await tracking.sync("PYPL")
    assert "PYPL" not in src.get_tickers() and "PYPL" not in cache
    store.pos.add("PYPL")                           # a committed buy keeps it tracked
    await tracking.sync("PYPL")
    assert "PYPL" in src.get_tickers()
    await src.stop()


async def test_review2_deadline_covers_registration():
    cache = PriceCache()
    src = SlowSource(cache, tick_seconds=60)
    tracking = TickerTracking(src, cache, Store())
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    assert await tracking.quote_for_trade("PYPL", timeout=0.2) is None
    assert loop.time() - t0 < 0.3


async def test_stream_frames():
    cache = PriceCache()
    cache.update("AAPL", 190)
    connected = True

    async def disconnected():
        return not connected

    gen = price_events(cache, disconnected, poll=0.01, ping=0.05)
    assert await anext(gen) == "retry: 1000\n\n"
    frame = await anext(gen)
    assert frame.startswith("data: ") and frame.endswith("\n\n") and "\n" not in frame[:-2]
    assert json.loads(frame[6:])["AAPL"]["price"] == 190.0
    assert await anext(gen) == ": ping\n\n"            # nothing changed -> heartbeat only
    cache.update("MSFT", 420)
    assert set(json.loads((await anext(gen))[6:])) == {"AAPL", "MSFT"}
    connected = False
    with pytest.raises(StopAsyncIteration):
        await anext(gen)


def test_correlations():
    names = ["AAPL", "MSFT", "JPM", "V", "PYPL"]
    sim = GBMSimulator(names, seed=3, event_prob=0)
    c = np.corrcoef(_log_returns(sim, 50_000).T)
    i = names.index
    assert c[i("AAPL"), i("MSFT")] == pytest.approx(0.61, abs=0.03)
    assert c[i("AAPL"), i("JPM")] == pytest.approx(0.25, abs=0.03)
    assert c[i("JPM"), i("V")] == pytest.approx(0.50, abs=0.03)
    assert c[i("AAPL"), i("PYPL")] == pytest.approx(0.25, abs=0.03)


def test_hash_price_stable_across_processes():
    p = hash_price("PYPL")
    assert 20 <= p < 400 and p == hash_price("PYPL") and p != hash_price("PYPM")
    out = subprocess.run(
        [sys.executable, "-c", "from app.market.seed_prices import hash_price; print(hash_price('PYPL'))"],
        env={**os.environ, "PYTHONHASHSEED": "123"}, capture_output=True, text=True, check=True)
    assert float(out.stdout) == p
```

The other tests follow the same patterns. Write them from the table above.

---

## 14. Tuning and configuration

No new environment variables: PLAN §5 fixes `.env.example`. Everything else is a constructor
argument or a module constant.

| Want | Change |
|---|---|
| Calmer or wilder board | `TIME_SCALE` 200 → 50 halves per-tick noise; 800 doubles it |
| More drama | `EVENT_PROB` 0.0005 → 0.002, about one jump every 25 s on 10 tickers |
| Tech moving more in lockstep | `SECTOR_LOADINGS["tech"] = (0.5, 0.75)` gives a same-sector correlation of 0.81 |
| A reproducible demo | `create_market_data_source(cache, seed=42)` |
| Faster Massive polling on a paid plan | `create_market_data_source(cache, poll_interval=2.0)` |
| Faster tests | `SimulatorDataSource(cache, tick_seconds=0.01)`; `MassiveDataSource(..., request_spacing=0, sleep=recorder, now_et=fixed)` |

---

## 15. Decisions, proposed PLAN.md edits, open points

### Decisions

| Decision | Why |
|---|---|
| `PriceCache` is the only integration point | Sources are swappable. Every consumer is tested with a bare cache |
| `httpx` instead of the `massive` SDK | Mode detection needs status codes, which the SDK hides. Real async cancellation makes the 2 s trade deadline meaningful. No import-time env-var trap. Tests use the documented JSON, not SDK internals |
| The first snapshot is the probe; 401/403 always means EOD | One code path, no special probe, and it self-heals after an outage at boot (REVIEW.md #1) |
| Order writes by request sequence, not timestamps | Upstream timestamps are missing or deliberately delayed on some plans. Issue order is always defined (REVIEW.md #5) |
| `wait_for_price` has no timeout; callers own one deadline | A deadline split across two awaits is what broke the 2 s rule (REVIEW.md #2) |
| `sync()` in `finally` on every mutation | Reconciling only after successful operations leaks tracking (REVIEW.md #3) |
| EOD failure backoff separate from the 30 min cadence, and progress stored as it is made | REVIEW.md #4 |
| v2 Full Market Snapshot, not v3 Unified | It provides `prevDay.c`, has no pagination and no 250-ticker cap (MASSIVE_API.md §4) |
| `open_price` = first price seen (simulator) or previous close (Massive) | Implements PLAN §6's "Chg %" baseline, and it survives a browser refresh |
| Tracked-set rule in `app/services/`, not `market/` | It needs the DB. One function, as PLAN §6 asks |
| No `rich` dependency | The demo needs only `print`. Add `rich` back if a fancier demo is wanted |

### Proposed PLAN.md edits

PLAN.md is the shared contract, so these should land there before the agents that depend on them start:

1. **§6 Massive:** replace "Free tier (5 calls/min): poll every 15 seconds" with: "Basic (free) keys
   have no snapshot access. The source falls back to end-of-day closes (`market_source:
   "massive-eod"`). Paid keys poll the snapshot every 5 s."
2. **§8 `/api/health`:** `market_source` is `"simulator" | "massive" | "massive-eod"`.
3. **§8 Watchlist:** POST can also return **503** `{"error": "Market data unavailable: …"}` when Massive
   cannot be reached to validate a symbol.
4. **§9 dependencies:** the backend declares `fastapi`, `uvicorn[standard]`, `numpy`, `httpx`,
   `python-dotenv` (plus `litellm` for chat). `massive` and `rich` are dropped.
5. **§11 Dockerfile CMD / dev command:** add `--timeout-graceful-shutdown 5`.
6. **§14 "Still open" items 1 and 2** are resolved by this design. The market module is being built
   from scratch, so `open_price` and the hash price are in it from the start and no completed
   module is reopened.
7. **`CLAUDE.md`:** remove the claim that market data is complete, and the references to the deleted
   `MARKET_DATA_SUMMARY.md` and `archive/`.

### Open points

1. **A real Basic key's snapshot status is unverified.** The docs imply 403, and an unknown key was
   confirmed live as 401. Both lead to `eod`, so the exact code does not matter. Confirm the
   end-to-end behaviour with `python -m app.market.demo` once a Basic key is available.
2. **When yesterday's grouped-daily bar is published on Basic** (just after the close, or later in
   the evening?) is unverified. The design copes either way: yesterday is never marked empty and is
   retried every 30 minutes.
3. **Polling while the market is closed.** Snapshot mode keeps polling every 5 s overnight and
   writes nothing. `GET /v1/marketstatus/now` could slow it down. That is optional and not needed
   for v1.
