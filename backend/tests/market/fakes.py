"""Test doubles for the Massive source."""
from __future__ import annotations

import asyncio
from datetime import datetime

from app.market import PriceCache
from app.market.massive_client import NotEntitledError, Quote
from app.market.massive_source import ET, MassiveDataSource


class FakeClient:
    """Programmable stand-in for MassiveClient.

    `gate` lets a test hold a snapshot request open to build races deterministically; the gate is
    captured when the request is issued, while `fail`/`entitled` are read when it is answered."""

    def __init__(self, prices=None, *, entitled=True, grouped=None):
        self.prices = dict(prices or {})        # ticker -> (price, prev_close)
        self.entitled = entitled
        self.grouped = grouped or {}            # date -> {ticker: close}
        self.fail: Exception | None = None      # exception to raise on next calls
        self.calls: list[tuple] = []
        self.gate: asyncio.Event | None = None
        self.closed = 0

    async def snapshot(self, tickers):
        self.calls.append(("snapshot", tuple(tickers)))
        gate = self.gate
        if gate:
            await gate.wait()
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
        self.closed += 1

    def grouped_calls(self):
        return [c[1] for c in self.calls if c[0] == "grouped"]


class Sleeps(list):
    """Injected sleep: records every requested delay, then yields without waiting."""

    async def __call__(self, delay):
        self.append(delay)
        await asyncio.sleep(0)


def make(client, **kw):
    cache = PriceCache()
    kw.setdefault("poll_interval", 0.01)
    kw.setdefault("request_spacing", 0)
    # Thursday 2026-12-10, 10:00 ET -> newest possible EOD session is Wed 12-09
    kw.setdefault("now_et", lambda: datetime(2026, 12, 10, 10, 0, tzinfo=ET))
    return cache, MassiveDataSource(cache, client=client, **kw)
