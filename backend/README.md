# FinAlly backend

FastAPI app managed with `uv`. This first slice is the **market data** layer (PLAN.md §6, §8),
built from `planning/MARKET_DATA_DESIGN.md`.

```bash
uv sync                                                  # install deps (incl. dev group)
uv run pytest -q                                         # unit tests
uv run uvicorn app.main:app --reload --port 8000 --timeout-graceful-shutdown 5
uv run python -m app.market.demo --seconds 10 AAPL PYPL  # watch prices in the terminal
```

## Layout

| Path | Role |
|---|---|
| `app/market/models.py` | `PriceUpdate`, `normalize_ticker`, error types |
| `app/market/cache.py` | `PriceCache`: the only state shared by producers and consumers |
| `app/market/interface.py` | `MarketDataSource` ABC |
| `app/market/simulator.py`, `seed_prices.py` | Correlated GBM simulator (default source) |
| `app/market/massive_client.py`, `massive_source.py` | Massive (Polygon.io) REST source: snapshot mode on paid keys, end-of-day mode on Basic |
| `app/market/factory.py` | `MASSIVE_API_KEY` set → Massive, else simulator |
| `app/market/stream.py` | `GET /api/stream/prices` (change-driven SSE) |
| `app/services/tracking.py` | Tracked-set rule: watchlist ∪ open positions |
| `app/main.py` | Lifespan wiring + `/api/health` (DB-backed store arrives in build step 1) |

Basic (free) Massive keys have no snapshot access, so the source falls back to end-of-day closes
(`market_source: "massive-eod"`). Loading the two newest sessions takes ~12.5 s per request to stay
under 5 requests/minute; until then, adding a ticker returns "try again shortly".
