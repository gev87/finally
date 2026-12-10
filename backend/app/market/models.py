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
