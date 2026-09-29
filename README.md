# FinAlly — AI Trading Workstation

A Bloomberg-style trading terminal with an AI copilot. It streams live prices, runs a simulated $10k portfolio, and includes a chat assistant that can analyse your positions and place trades from plain-English requests.

Built entirely by coding agents as the capstone project for an agentic AI coding course.

> **Status:** the market data layer (simulator, Massive client, price cache, SSE) is complete. The database, portfolio API, frontend, chat and Docker packaging are in progress. See [`planning/PLAN.md`](planning/PLAN.md).

## Features

- **Live prices** over SSE, with green/red flash on each tick and sparklines per ticker
- **Simulated trading**: market orders, instant fills, fractional shares, no fees
- **Portfolio views**: P&L heatmap (treemap), portfolio value chart, positions table
- **AI chat** that analyses holdings and auto-executes trades and watchlist changes
- **Watchlist** you can edit by hand or through the chat

## Stack

| Layer | Tech |
|---|---|
| Frontend | Next.js + TypeScript (static export), Tailwind, Recharts |
| Backend | FastAPI on Python 3.12, managed with `uv` |
| Database | SQLite at `db/finally.db`, created and seeded automatically |
| AI | LiteLLM → OpenRouter (`gpt-oss-120b` on Cerebras), structured outputs |
| Market data | Built-in GBM simulator (default) or the Massive/Polygon REST API |

Everything runs in one container on port 8000.

## Quick Start

```bash
cp .env.example .env            # then set OPENROUTER_API_KEY
docker build -t finally .
docker run -v "$(pwd)/db:/app/db" -p 8000:8000 --env-file .env finally
```

Then open http://localhost:8000. To start over with a fresh portfolio, delete `db/finally.db` or call `POST /api/reset`.

## Environment Variables

| Variable | Required | Purpose |
|---|---|---|
| `OPENROUTER_API_KEY` | For chat | Chat returns a clear error without it; everything else still works |
| `MASSIVE_API_KEY` | No | Real market data. Leave empty to use the simulator |
| `LLM_MOCK` | No | `true` gives deterministic mock chat replies (for tests) |

## Development

```bash
# terminal 1: API on :8000
cd backend && uv run uvicorn app.main:app --reload --port 8000

# terminal 2: frontend on :3000, proxies /api to :8000
cd frontend && npm run dev
```

Tests: `cd backend && uv run pytest`. Playwright E2E tests in `test/` run against the app container.

## Layout

```
backend/    FastAPI app, market data, DB schema and seed
frontend/   Next.js app
planning/   Spec (PLAN.md) and agent docs; §8 of PLAN.md is the API contract
test/       Playwright E2E tests
scripts/    Start/stop scripts for macOS/Linux and Windows
db/         Runtime SQLite file (bind-mounted)
```

## License

See [LICENSE](LICENSE).
