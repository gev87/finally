# Market Data Interface — Design

The unified Python API that every other part of FinAlly uses to get stock prices. It hides whether
prices come from the **Massive REST API** (when `MASSIVE_API_KEY` is set) or from the **built-in
simulator** (the default). It implements PLAN.md §6, and it is the producer side of the SSE contract in
PLAN.md §8.

Companion documents:
- `MASSIVE_API.md`: the upstream API this design wraps
- `MARKET_SIMULATOR.md`: the simulator behind the same interface

---

## 1. Design in one picture

```
                 MASSIVE_API_KEY set?                         (backend/app/market/)
                        │
          create_market_data_source(cache)          factory.py
                 ┌──────┴────────┐
                 ▼               ▼
      SimulatorDataSource   MassiveDataSource        simulator.py / massive_source.py
      (500 ms GBM ticks)    (snapshot poll, or       — both implement MarketDataSource
                             end-of-day on Basic)      (interface.py)
                 └──────┬────────┘
                        │  cache.update(ticker, price, timestamp, open_price)
                        ▼
                   PriceCache                         cache.py  — the ONLY shared state
          latest / previous / open price, version counter
          ┌─────────────┼───────────────────────┐
          ▼             ▼                       ▼
   SSE /api/stream/   portfolio valuation,   /api/health
   prices (stream.py) trade fills, LLM ctx   (tickers_cached)
```

Three rules hold the design together:

1. **Sources write and consumers read, and the only thing between them is `PriceCache`.** No consumer ever
   calls a source to get a price. Trades, valuation, the chat context and SSE all read the cache.
   Code downstream of the cache never needs to know where a price came from.
2. **A source only knows which tickers to track, not why.** The rule "watchlist ∪ open positions"
   (PLAN.md §6) lives in one service-layer function (§7 below), which calls `add_ticker`/`remove_ticker`.
3. **Everything public is `async` and never blocks the event loop.** The Massive client is synchronous,
   so it runs inside `asyncio.to_thread`.

---

## 2. Module layout

```
backend/app/market/
├── __init__.py          # public exports (below) — import from here, not from submodules
├── models.py            # PriceUpdate, normalize_ticker(), exceptions
├── cache.py             # PriceCache
├── interface.py         # MarketDataSource (ABC)
├── factory.py           # create_market_data_source()
├── massive_source.py    # MassiveDataSource
├── simulator.py         # GBMSimulator + SimulatorDataSource   (see MARKET_SIMULATOR.md)
├── seed_prices.py       # seed params for the 10 defaults      (see MARKET_SIMULATOR.md)
└── stream.py            # create_stream_router() → GET /api/stream/prices
```

```python
# backend/app/market/__init__.py
from .models import PriceUpdate, normalize_ticker, MarketDataError, InvalidTickerError, UnknownTickerError
from .cache import PriceCache
from .interface import MarketDataSource
from .factory import create_market_data_source
from .stream import create_stream_router

__all__ = [
    "PriceUpdate", "normalize_ticker", "MarketDataError", "InvalidTickerError", "UnknownTickerError",
    "PriceCache", "MarketDataSource", "create_market_data_source", "create_stream_router",
]
```

Dependencies: `numpy` (simulator) and `massive` (Massive source), plus `fastapi` for the stream router.
Nothing else in the package imports `fastapi`, so the core can be unit-tested without an app.

---

## 3. `models.py` — the price record, ticker rules, errors

```python
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal

TICKER_RE = re.compile(r"^[A-Z]{1,5}$")


class MarketDataError(Exception):
    """Upstream data problem (network, plan entitlement, …). API layer → 502/503."""


class InvalidTickerError(ValueError):
    """Symbol fails ^[A-Z]{1,5}$ after normalisation. API layer → 400."""


class UnknownTickerError(MarketDataError):
    """Well-formed symbol the data source cannot quote (Massive only). API layer → 400."""


def normalize_ticker(raw: str) -> str:
    """Strip + uppercase, then validate. The single place the ticker rule lives (PLAN §6, §8)."""
    ticker = (raw or "").strip().upper()
    if not TICKER_RE.fullmatch(ticker):
        raise InvalidTickerError(f"Invalid ticker symbol: {raw!r} (expected 1-5 letters)")
    return ticker


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """One immutable price observation. Derived fields are computed, never stored."""

    ticker: str
    price: float            # latest price, 2dp
    previous_price: float   # the price before this one (tick-over-tick)
    open_price: float       # baseline for "Chg %" (PLAN §6)
    timestamp: float        # Unix epoch seconds

    @property
    def change(self) -> float:
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        if not self.previous_price:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def change_from_open_percent(self) -> float:
        if not self.open_price:
            return 0.0
        return round((self.price - self.open_price) / self.open_price * 100, 4)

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
            "timestamp": self.timestamp,
            "change": self.change,
            "change_percent": self.change_percent,
            "change_from_open_percent": self.change_from_open_percent,
            "direction": self.direction,
        }
```

The watchlist and trade endpoints should call `normalize_ticker()` as well, so that "uppercase on
input" and `^[A-Z]{1,5}$` are enforced in exactly one place.

---

## 4. `cache.py` — `PriceCache`

```python
from __future__ import annotations

import asyncio
import threading
import time

from .models import PriceUpdate


class PriceCache:
    """Latest price per ticker + a version counter. Thread-safe; all methods are O(1) or O(n tickers)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._prices: dict[str, PriceUpdate] = {}
        self._open: dict[str, float] = {}     # survives remove(): baseline is per-process (PLAN §6)
        self._version = 0

    # ---- writes (data sources only) -------------------------------------------------------
    def update(self, ticker: str, price: float, *, timestamp: float | None = None,
               open_price: float | None = None) -> PriceUpdate:
        """Record a new price. `open_price`, if given, (re)sets the baseline — Massive passes the
        previous close every poll so the baseline rolls daily; the simulator passes None so the
        first price ever seen sticks."""
        price = round(float(price), 2)
        with self._lock:
            prev = self._prices.get(ticker)
            if open_price is not None:
                self._open[ticker] = round(float(open_price), 2)
            else:
                self._open.setdefault(ticker, price)
            upd = PriceUpdate(
                ticker=ticker,
                price=price,
                previous_price=prev.price if prev else price,
                open_price=self._open[ticker],
                timestamp=timestamp if timestamp is not None else time.time(),
            )
            self._prices[ticker] = upd
            self._version += 1
            return upd

    def remove(self, ticker: str) -> None:
        with self._lock:
            if self._prices.pop(ticker, None) is not None:
                self._version += 1   # so SSE emits a map without it

    # ---- reads (everyone) -------------------------------------------------------------------
    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker)

    def get_price(self, ticker: str) -> float | None:
        upd = self.get(ticker)
        return upd.price if upd else None

    def get_all(self) -> dict[str, PriceUpdate]:
        """Shallow copy — safe to iterate while sources keep writing."""
        with self._lock:
            return dict(self._prices)

    @property
    def version(self) -> int:
        return self._version   # int read is atomic; monotonically increasing

    def __len__(self) -> int:
        return len(self._prices)

    def __contains__(self, ticker: str) -> bool:
        return ticker in self._prices

    async def wait_for_price(self, ticker: str, timeout: float = 2.0) -> PriceUpdate | None:
        """Used by the trade path for a just-tracked ticker (PLAN §8: wait ≤ 2 s, else reject)."""
        deadline = time.monotonic() + timeout
        while (upd := self.get(ticker)) is None and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        return upd
```

Why each choice was made:

- **`threading.Lock`, not `asyncio.Lock`.** Today every write happens on the event loop. Even so, a
  threading lock costs nothing and stays correct if a future source writes from a worker thread.
  The critical sections are a few dict operations, so the lock never noticeably blocks the loop.
- **The version counter** is what makes SSE change-driven (PLAN §6). One counter for the whole cache is
  enough, because every event carries every ticker anyway.
- **`_open` is not cleared by `remove()`.** If a ticker is removed and added again, its "Chg %" baseline
  stays the same instead of resetting to 0.00%.
- **The cache does no I/O and has no knowledge of tickers' meaning.** It is trivially unit-testable.

---

## 5. `interface.py` — `MarketDataSource`

```python
from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable

from .cache import PriceCache


class MarketDataSource(ABC):
    """Produces prices for a dynamic set of tickers into a PriceCache."""

    #: Reported as `market_source` by /api/health: "simulator" | "massive" | "massive-eod"
    name: str

    def __init__(self, cache: PriceCache) -> None:
        self.cache = cache

    @abstractmethod
    async def start(self, tickers: Iterable[str]) -> None:
        """Begin tracking `tickers` and launch the background task. Returns promptly.
        Called once, from the FastAPI lifespan."""

    @abstractmethod
    async def stop(self) -> None:
        """Cancel the background task and release resources. Idempotent."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Start tracking a (normalised) ticker. Idempotent.
        On return, a price for it is in the cache or will be within ~2 s.
        Raises UnknownTickerError if the source can prove the symbol has no quote,
        MarketDataError if it cannot reach upstream to find out."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking and drop it from the cache. Idempotent; never raises for unknown tickers."""

    @abstractmethod
    def get_tickers(self) -> set[str]:
        """Copy of the currently tracked set."""
```

### Behaviour contract (both implementations, covered by one shared test suite)

| Call | Simulator | Massive (`snapshot` mode) | Massive (`eod` mode, Basic plan) |
|---|---|---|---|
| `start(tickers)` | Seeds a price for every ticker **synchronously** before returning, then ticks every 0.5 s | Probes the plan, polls once immediately, then every `poll_interval` (default 5 s) | Loads the last two sessions (rate-limited), then checks for a new session every 30 min |
| `add_ticker(t)` | Price in the cache immediately. Never raises | One snapshot request for `t` → cache. `UnknownTickerError` if there is no price | Looks `t` up in the already-loaded market map. No request. `UnknownTickerError` if absent |
| `remove_ticker(t)` | Drops it from the simulation and the cache | Drops it from the poll set and the cache | Same |
| `open_price` | First simulated price (on `start` or `add`) | `prevDay.c`, the previous close (rolls daily) | The close of the session before the latest one |
| `timestamp` | `time.time()` | Snapshot `updated` (ns → s) | End of the session's bar (ms → s) |
| `name` | `"simulator"` | `"massive"` | `"massive-eod"` |

`"massive-eod"` is a third `market_source` value beyond PLAN.md §8's example. The header uses it to
explain why prices never move on a free key. That shape change should be recorded in §8.

---

## 6. `factory.py` — choosing the source

```python
from __future__ import annotations

import logging
import os

from .cache import PriceCache
from .interface import MarketDataSource

log = logging.getLogger(__name__)


def create_market_data_source(cache: PriceCache, *, api_key: str | None = None) -> MarketDataSource:
    """MASSIVE_API_KEY set and non-empty → Massive; otherwise → simulator (PLAN §5).
    `api_key` overrides the environment (tests)."""
    key = (api_key if api_key is not None else os.getenv("MASSIVE_API_KEY", "")).strip()
    if key:
        from .massive_source import MassiveDataSource   # lazy: don't import `massive` unless used
        log.info("Market data: Massive API")
        return MassiveDataSource(cache, api_key=key)
    from .simulator import SimulatorDataSource
    log.info("Market data: simulator")
    return SimulatorDataSource(cache)
```

- Reading the variable when the function is *called* (not at import) means `load_dotenv(override=False)` in
  `main.py` only has to run before the lifespan starts. It also avoids the `massive` client's
  import-time env read (MASSIVE_API.md §2), because the key is passed explicitly.
- A whitespace-only value counts as unset, so `MASSIVE_API_KEY= ` in `.env` still gives the simulator.

---

## 7. Consumer usage

### 7.1 App lifespan (`app/main.py`)

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from app.market import PriceCache, create_market_data_source, create_stream_router

@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)
    await source.start(await tracked_tickers_from_db())   # watchlist ∪ open positions
    app.state.price_cache, app.state.market_source = cache, source
    # … start the 30 s snapshot task here too (PLAN §7) …
    try:
        yield
    finally:
        await source.stop()

app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(lambda: app.state.price_cache))   # before static mount (PLAN §11)
```

### 7.2 The tracked-set rule: one function, in the service layer

This is the only place where watchlist state and portfolio state meet (PLAN §6). It sits next to the
portfolio and watchlist services, not in `market/`, because it needs the database.

```python
async def sync_tracking(ticker: str, source: MarketDataSource) -> None:
    """Make the source's tracked set agree with (watchlist ∪ open positions) for one ticker.
    Call after: watchlist add/remove, every successful trade, and reset."""
    should_track = await is_on_watchlist(ticker) or await has_open_position(ticker)
    if should_track and ticker not in source.get_tickers():
        await source.add_ticker(ticker)
    elif not should_track and ticker in source.get_tickers():
        await source.remove_ticker(ticker)
```

### 7.3 Watchlist add (validation reaches the source)

```python
@router.post("/api/watchlist", status_code=201)
async def add_to_watchlist(body: AddTicker, request: Request):
    try:
        ticker = normalize_ticker(body.ticker)                       # 400 on bad shape
        await request.app.state.market_source.add_ticker(ticker)     # 400 if Massive can't quote it
    except (InvalidTickerError, UnknownTickerError) as e:
        return JSONResponse({"error": str(e)}, status_code=400)
    except MarketDataError as e:
        return JSONResponse({"error": f"Market data unavailable: {e}"}, status_code=503)
    ...  # insert row (409 if present), return {"tickers": [...]}
```

Adding to the source *before* the database row means an unquotable symbol never reaches the
watchlist. If the insert then fails with 409, `sync_tracking` leaves the ticker tracked anyway, because
it is already on the watchlist.

### 7.4 Trade fill for a ticker not yet tracked

```python
cache, source = app.state.price_cache, app.state.market_source
if ticker not in source.get_tickers():
    await source.add_ticker(ticker)                  # UnknownTickerError → 400
upd = await cache.wait_for_price(ticker, timeout=2.0)
if upd is None:
    raise TradeError(f"No price available for {ticker}")
fill_price = upd.price                               # then: validate, write, sync_tracking(ticker)
```

### 7.5 Other readers

| Consumer | Reads |
|---|---|
| Portfolio valuation / snapshots | `cache.get_price(t)`. If it is `None`, value the position at `avg_cost` (PLAN §7) |
| LLM context | `cache.get_all()`: price and `change_from_open_percent` per ticker |
| `/api/health` | `source.name` → `market_source`; `len(cache)` → `tickers_cached` |
| `/api/reset` | Leaves the source running and calls `sync_tracking` for the union of old and default tickers |

---

## 8. `stream.py` — SSE endpoint

```python
from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Callable

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from .cache import PriceCache

POLL_SECONDS = 0.5
PING_SECONDS = 15.0


def create_stream_router(get_cache: Callable[[], PriceCache]) -> APIRouter:
    router = APIRouter()

    @router.get("/api/stream/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        async def events():
            yield "retry: 1000\n\n"
            cache = get_cache()
            last_version, last_sent = -1, time.monotonic()
            while not await request.is_disconnected():
                if cache.version != last_version:
                    last_version = cache.version
                    payload = {t: u.to_dict() for t, u in cache.get_all().items()}
                    yield f"data: {json.dumps(payload, separators=(',', ':'))}\n\n"
                    last_sent = time.monotonic()
                elif time.monotonic() - last_sent >= PING_SECONDS:
                    yield ": ping\n\n"
                    last_sent = time.monotonic()
                await asyncio.sleep(POLL_SECONDS)

        return StreamingResponse(events(), media_type="text/event-stream", headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",   # disable proxy buffering if one is ever in front
        })

    return router
```

- **Change-driven.** An event goes out only when `version` has advanced. The simulator advances it every 500 ms.
  In snapshot mode it advances once per poll that had a change. In end-of-day mode it advances about once a day.
- **One event carries the whole map** (PLAN §8). Removed tickers disappear because the frontend replaces
  its state on each event. Reading `version` *before* `get_all()` means a write that lands between the
  two calls is never lost: it shows up in the next event.
- **A new client gets the current state at once** (`last_version = -1`), so prices appear on first
  connect without waiting for the next tick.
- The router takes a `get_cache` callable rather than a cache, so it can be included at import time
  even though the cache is only created in the lifespan.

---

## 9. `massive_source.py` — `MassiveDataSource`

It has two modes. The mode is chosen once at start-up by probing the plan (MASSIVE_API.md §3, §9).

| Mode | When | Endpoint | Cadence | Requests |
|---|---|---|---|---|
| `snapshot` | Probe returns 200 (Starter+), or the probe could not reach upstream | `GET /v2/snapshot/…/tickers?tickers=…` | `poll_interval` (default 5 s) | 1 per poll (chunks of 200 tickers) |
| `eod` | Probe returns 401/403 (Basic plan, or a bad key) | `GET /v2/aggs/grouped/…/{date}` | every 30 min, looking for a newer session | 2–6 at start, then ~1 per check, spaced ≥ 12 s |

```python
from __future__ import annotations

import asyncio
import logging
import time
import urllib.error
import urllib.request
from collections.abc import Iterable
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from massive import RESTClient

from .cache import PriceCache
from .interface import MarketDataSource
from .models import MarketDataError, UnknownTickerError

log = logging.getLogger(__name__)
ET = ZoneInfo("America/New_York")
SNAPSHOT_URL = "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers"
CHUNK = 200                  # tickers per snapshot request (keeps URLs short)
EOD_MIN_SPACING = 12.5       # seconds between requests → < 5/min on Basic
EOD_REFRESH = 30 * 60        # seconds between "is there a newer session?" checks


def _snapshot_price(s) -> float | None:
    """lastTrade.p → min.c → day.c → prevDay.c; skip None/0 (MASSIVE_API.md §5)."""
    for obj, attr in ((s.last_trade, "price"), (s.min, "close"), (s.day, "close"), (s.prev_day, "close")):
        val = getattr(obj, attr, None) if obj is not None else None
        if val:
            return float(val)
    return None


class MassiveDataSource(MarketDataSource):
    def __init__(self, cache: PriceCache, *, api_key: str, poll_interval: float = 5.0,
                 client: RESTClient | None = None) -> None:
        super().__init__(cache)
        self._api_key = api_key
        self._client = client or RESTClient(api_key=api_key, retries=0)
        self._poll_interval = poll_interval
        self._tickers: set[str] = set()
        self._task: asyncio.Task | None = None
        self.mode: str = "snapshot"
        self.name = "massive"
        # eod-mode state
        self._eod_latest: tuple[date, dict[str, float]] | None = None
        self._eod_prior: dict[str, float] = {}
        self._last_request = 0.0

    # ---------------------------------------------------------------- lifecycle
    async def start(self, tickers: Iterable[str]) -> None:
        self._tickers = set(tickers)
        status = await asyncio.to_thread(self._probe)
        if status in (401, 403):
            self.mode, self.name = "eod", "massive-eod"
            log.warning("Massive key has no snapshot access (HTTP %s) — using end-of-day prices", status)
        self._task = asyncio.create_task(self._run(), name=f"massive-{self.mode}")

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    def get_tickers(self) -> set[str]:
        return set(self._tickers)

    # ---------------------------------------------------------------- ticker set
    async def add_ticker(self, ticker: str) -> None:
        if ticker in self._tickers:
            return
        if self.mode == "eod":
            if self._eod_latest is None:
                raise MarketDataError("End-of-day prices not loaded yet")
            if ticker not in self._eod_latest[1]:
                raise UnknownTickerError(f"No quote available for {ticker}")
            self._tickers.add(ticker)
            self._write_eod({ticker})
            return
        try:
            snaps = await asyncio.to_thread(self._client.get_snapshot_all, "stocks", tickers=[ticker])
        except Exception as e:  # BadResponse, urllib3 errors
            raise MarketDataError(str(e)) from e
        if not any(s.ticker == ticker and _snapshot_price(s) for s in snaps):
            raise UnknownTickerError(f"No quote available for {ticker}")
        self._tickers.add(ticker)
        self._write_snapshots(snaps)

    async def remove_ticker(self, ticker: str) -> None:
        self._tickers.discard(ticker)
        self.cache.remove(ticker)

    # ---------------------------------------------------------------- loops
    async def _run(self) -> None:
        while True:
            try:
                if self.mode == "snapshot":
                    await self._poll_snapshot()
                else:
                    await self._refresh_eod()
            except asyncio.CancelledError:
                raise
            except Exception:                      # never let the task die (MASSIVE_API.md §9)
                log.exception("Massive poll failed; keeping last prices")
            await asyncio.sleep(self._poll_interval if self.mode == "snapshot" else EOD_REFRESH)

    async def _poll_snapshot(self) -> None:
        tickers = sorted(self._tickers)
        for i in range(0, len(tickers), CHUNK):
            snaps = await asyncio.to_thread(
                self._client.get_snapshot_all, "stocks", tickers=tickers[i:i + CHUNK])
            self._write_snapshots(snaps)

    def _write_snapshots(self, snaps) -> None:
        for s in snaps:
            if s.ticker not in self._tickers:
                continue                            # removed while the request was in flight
            price = _snapshot_price(s)
            if price is None:
                continue
            prev_close = s.prev_day.close if s.prev_day and s.prev_day.close else None
            current = self.cache.get(s.ticker)
            if current and current.price == round(price, 2) and (
                    prev_close is None or current.open_price == round(prev_close, 2)):
                continue                            # unchanged → no version bump → no SSE event
            ts = s.updated / 1e9 if s.updated else time.time()
            self.cache.update(s.ticker, price, timestamp=ts, open_price=prev_close)

    # ---------------------------------------------------------------- end-of-day mode
    async def _grouped(self, day: date) -> dict[str, float]:
        wait = self._last_request + EOD_MIN_SPACING - time.monotonic()
        if wait > 0:
            await asyncio.sleep(wait)
        self._last_request = time.monotonic()
        aggs = await asyncio.to_thread(self._client.get_grouped_daily_aggs, day.isoformat(), adjusted=True)
        return {a.ticker: a.close for a in aggs if a.ticker and a.close}

    async def _refresh_eod(self) -> None:
        yesterday = datetime.now(ET).date() - timedelta(days=1)
        if self._eod_latest and self._eod_latest[0] >= yesterday:
            return                                   # already have the newest possible session
        stop_at = self._eod_latest[0] if self._eod_latest else yesterday - timedelta(days=10)
        found: list[tuple[date, dict[str, float]]] = []
        day = yesterday
        while day > stop_at and len(found) < 2:
            closes = await self._grouped(day)
            if closes:                               # empty = weekend / holiday
                found.append((day, closes))
            day -= timedelta(days=1)
        if not found:
            return
        if len(found) == 2:
            self._eod_latest, self._eod_prior = found[0], found[1][1]
        else:                                        # one new session: shift the window
            if self._eod_latest:
                self._eod_prior = self._eod_latest[1]
            self._eod_latest = found[0]
        self._write_eod(self._tickers)

    def _write_eod(self, tickers: Iterable[str]) -> None:
        session_day, latest = self._eod_latest
        ts = datetime.combine(session_day, datetime.min.time(), ET).replace(hour=16).timestamp()
        for t in tickers:
            if t in latest:
                self.cache.update(t, latest[t], timestamp=ts, open_price=self._eod_prior.get(t))

    # ---------------------------------------------------------------- plan probe
    def _probe(self) -> int | None:
        """HTTP status of a 1-ticker snapshot via stdlib (the client hides status codes)."""
        req = urllib.request.Request(f"{SNAPSHOT_URL}?tickers=AAPL",
                                     headers={"Authorization": f"Bearer {self._api_key}"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status
        except urllib.error.HTTPError as e:
            return e.code
        except Exception as e:
            log.warning("Massive probe failed (%s); assuming snapshot access", e)
            return None
```

Notes for the implementer:

- **`retries=0`** stops urllib3 from spending the free tier's 5 requests per minute on 429 retries. The loop's
  interval is the back-off.
- **Unchanged prices are skipped** in snapshot mode. When the market is closed nothing is written, so SSE
  stays quiet and nothing flashes.
- **In end-of-day mode, start-up takes time.** Finding two sessions takes 2–6 grouped requests about 12.5 s
  apart, so on a Monday or after a holiday the first prices can take up to about a minute. A
  `add_ticker` call during that window raises `MarketDataError` (→ 503, "try again"). This is a
  free-tier limitation and should be documented in the README.
- **A bad key** probes as 401, falls into end-of-day mode, and then fails every refresh. The app keeps
  running with `tickers_cached: 0`, and the log says why. That matches the PLAN's "the app still starts" principle.
- `poll_interval` is a constructor argument, not a new env var, because PLAN §5 fixes `.env.example`'s keys.

---

## 10. Testing

`backend/tests/market/`:

| File | Covers |
|---|---|
| `test_models.py` | `normalize_ticker` (case, whitespace, `BRK.B`/digits/6 letters rejected); `PriceUpdate` math incl. zero baselines; `to_dict()` keys exactly match PLAN §8 |
| `test_cache.py` | first update → `previous_price == price`, `direction == "flat"`; `open_price` sticks vs explicit override; `remove` keeps open baseline; version increments on update and on effective remove only; `wait_for_price` returns early / times out |
| `test_source_contract.py` | **One parametrised suite run against both sources** (Massive with a fake client): start seeds cache; add/remove idempotent; remove drops from cache; `get_tickers` is a copy; `stop` idempotent |
| `test_massive_source.py` | Fake `RESTClient` returning `TickerSnapshot.from_dict(sample_json)`: price fallback chain, ns→s timestamps, prev close → `open_price`, unchanged price skipped, unknown ticker → `UnknownTickerError`, exception in poll keeps task alive; eod mode: weekend walk-back, window shift on new session, add from map without a request. `_probe` patched to return 200 / 403 |
| `test_factory.py` | empty / whitespace / set `MASSIVE_API_KEY` → correct class (no network) |
| `test_stream.py` | `httpx.AsyncClient` + `ASGITransport`: first frame `retry: 1000`, then a `data:` line with all tickers; no event without a version change; ping after 15 s (patch `PING_SECONDS`) |

Downstream tests (portfolio, chat) should not run a source at all. Construct a `PriceCache` and call
`cache.update("AAPL", 190.0)` directly. That is enough to drive valuation and fills deterministically.

---

## 11. Decisions & open points

| Decision | Why |
|---|---|
| Cache is the only integration point | Sources can be swapped, and consumers are tested with a bare cache |
| v2 Full Market Snapshot, not v3 Unified | Gives `prevDay.c`, needs no pagination, and has no 250-ticker cap (MASSIVE_API.md §4) |
| End-of-day mode for Basic keys | Snapshots are not available on Basic. Polling every 15 s (PLAN §6's assumption) can't work there |
| `open_price` supplied by Massive and first-seen for the simulator | Implements PLAN §6's "Chg %" baseline for both sources |
| Tracked-set rule outside `market/` | It needs the DB. Keeping it in one function is what PLAN §6 asks for |
| No `update_many` / per-tick batching | The SSE loop samples `version` every 500 ms, so many bumps per tick are harmless |

**Open:**
1. PLAN.md §6 says "Free tier (5 calls/min): poll every 15 seconds". That should be corrected to
   describe end-of-day mode, and `"massive-eod"` should be added to the §8 health example.
2. The behaviour of a Basic key against snapshots (expected 403) is based on the docs' plan tables, not
   a live call. Confirm it with `MASSIVE_API.md` §11's script when a key is available.
