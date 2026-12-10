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
        self._closed = False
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
        if not self._closed:
            self._closed = True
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
