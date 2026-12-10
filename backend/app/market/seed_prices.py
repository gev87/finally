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
