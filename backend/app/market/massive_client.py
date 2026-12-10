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
    if isinstance(val, bool) or not isinstance(val, (int, float)):
        return None
    return float(val) if val > 0 else None


def parse_snapshot(payload: dict) -> list[Quote]:
    """Full Market Snapshot JSON -> quotes. Price: lastTrade.p -> min.c -> day.c -> prevDay.c,
    skipping missing and zero values (Starter has no lastTrade; the 9 PM ET reset zeroes day/min).
    Rows without any usable price are dropped, as are symbols Massive doesn't know (v2 omits them)."""
    quotes = []
    for row in payload.get("tickers") or []:
        if not isinstance(row, dict):
            continue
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
            if isinstance(r, dict) and r.get("T")
            and isinstance(r.get("c"), (int, float)) and r["c"] > 0}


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
            data = resp.json()
        except ValueError as e:
            raise MassiveHTTPError(200, f"invalid JSON: {e}") from e
        if not isinstance(data, dict):
            raise MassiveHTTPError(200, "unexpected JSON shape")
        return data
