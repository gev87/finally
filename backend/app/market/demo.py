"""Watch the market source in a terminal:  uv run python -m app.market.demo [--seconds 10] [TICKER ...]

Uses whichever source the environment selects (simulator unless MASSIVE_API_KEY is set)."""
from __future__ import annotations

import argparse
import asyncio
import logging

from dotenv import load_dotenv

from app.market import DEFAULT_TICKERS, PriceCache, create_market_data_source, normalize_ticker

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
    asyncio.run(main(a.seconds, [normalize_ticker(t) for t in a.tickers]))
