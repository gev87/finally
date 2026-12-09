# FinAlly — AI Trading Workstation

## Project Specification

## 1. Vision

FinAlly (Finance Ally) is a visually stunning AI-powered trading workstation that streams live market data, lets users trade a simulated portfolio, and integrates an LLM chat assistant that can analyze positions and execute trades on the user's behalf. It looks and feels like a modern Bloomberg terminal with an AI copilot.

This is the capstone project for an agentic AI coding course. It is built entirely by Coding Agents demonstrating how orchestrated AI agents can produce a production-quality full-stack application. Agents interact through files in `planning/`.

## 2. User Experience

### First Launch

The user runs a single Docker command (or a provided start script). A browser opens to `http://localhost:8000`. No login, no signup. They immediately see:

- A watchlist of 10 default tickers with live-updating prices in a grid
- $10,000 in virtual cash
- A dark, data-rich trading terminal aesthetic
- An AI chat panel ready to assist

### What the User Can Do

- **Watch prices stream** — prices flash green (uptick) or red (downtick) with subtle CSS animations that fade
- **View sparkline mini-charts** — price action beside each ticker in the watchlist, accumulated on the frontend from the SSE stream since page load (sparklines fill in progressively)
- **Click a ticker** to see a larger detailed chart in the main chart area — like the sparklines, this chart is drawn from SSE data accumulated since page load, so it starts empty and fills in progressively
- **Buy and sell shares** — market orders only, instant fill at current price, no fees, no confirmation dialog
- **Monitor their portfolio** — a heatmap (treemap) showing positions sized by weight and colored by P&L, plus a P&L chart tracking total portfolio value over time
- **View a positions table** — ticker, quantity, average cost, current price, unrealized P&L, % change
- **Chat with the AI assistant** — ask about their portfolio, get analysis, and have the AI execute trades and manage the watchlist through natural language
- **Manage the watchlist** — add/remove tickers manually or via the AI chat

### Out of Scope (v1)

Stated explicitly so agents don't build them speculatively:

- **Realized P&L** — only unrealized P&L on open positions is shown. Once a position is fully sold, the gain lives in the cash balance. (It can be derived from the `trades` log later with no schema change.)
- **Price history before page load** — there is no price history table and no per-ticker history endpoint. All ticker charts start at page load.
- **Limit/stop orders, shorting, fees, partial fills** — market orders only, long only.
- **Auth, signup, multi-user** — single hardcoded user (schema is forward-compatible; see §7).

### Visual Design

- **Dark theme**: backgrounds around `#0d1117` or `#1a1a2e`, muted gray borders, no pure black
- **Price flash animations**: brief green/red background highlight on price change, fading over ~500ms via CSS transitions
- **Connection status indicator**: a small colored dot (green = connected, yellow = reconnecting, red = disconnected) visible in the header
- **Professional, data-dense layout**: inspired by Bloomberg/trading terminals — every pixel earns its place
- **Responsive but desktop-first**: optimized for wide screens, functional on tablet

### Color Scheme
- Accent Yellow: `#ecad0a`
- Blue Primary: `#209dd7`
- Purple Secondary: `#753991` (submit buttons)

## 3. Architecture Overview

### Single Container, Single Port

```
┌─────────────────────────────────────────────────┐
│  Docker Container (port 8000)                   │
│                                                 │
│  FastAPI (Python/uv)                            │
│  ├── /api/*          REST endpoints             │
│  ├── /api/stream/*   SSE streaming              │
│  └── /*              Static file serving         │
│                      (Next.js export)            │
│                                                 │
│  SQLite database (volume-mounted)               │
│  Background task: market data polling/sim        │
└─────────────────────────────────────────────────┘
```

- **Frontend**: Next.js with TypeScript, built as a static export (`output: 'export'`), served by FastAPI as static files
- **Backend**: FastAPI (Python), managed as a `uv` project
- **Database**: SQLite, single file at `db/finally.db`, volume-mounted for persistence
- **Real-time data**: Server-Sent Events (SSE) — simpler than WebSockets, one-way server→client push, works everywhere
- **AI integration**: LiteLLM → OpenRouter (Cerebras for fast inference), with structured outputs for trade execution
- **Market data**: Environment-variable driven — simulator by default, real data via Massive API if key provided

### Why These Choices

| Decision | Rationale |
|---|---|
| SSE over WebSockets | One-way push is all we need; simpler, no bidirectional complexity, universal browser support |
| Static Next.js export | Single origin, no CORS issues, one port, one container, simple deployment |
| SQLite over Postgres | No auth = no multi-user = no need for a database server; self-contained, zero config |
| Single Docker container | Students run one command; no docker-compose for production, no service orchestration |
| uv for Python | Fast, modern Python project management; reproducible lockfile; what students should learn |
| Market orders only | Eliminates order book, limit order logic, partial fills — dramatically simpler portfolio math |

---

## 4. Directory Structure

```
finally/
├── frontend/                 # Next.js TypeScript project (static export)
├── backend/                  # FastAPI uv project (Python)
│   └── db/                   # Schema definitions, seed data, migration logic
├── planning/                 # Project-wide documentation for agents
│   ├── PLAN.md               # This document
│   └── ...                   # Additional agent reference docs
├── scripts/
│   ├── start_mac.sh          # Launch Docker container (macOS/Linux)
│   ├── stop_mac.sh           # Stop Docker container (macOS/Linux)
│   ├── start_windows.ps1     # Launch Docker container (Windows PowerShell)
│   └── stop_windows.ps1      # Stop Docker container (Windows PowerShell)
├── test/                     # Playwright E2E tests (run on the host, against the container)
├── db/                       # Bind-mount target (SQLite file lives here at runtime)
│   └── .gitkeep              # Directory exists in repo; finally.db is gitignored
├── Dockerfile                # Multi-stage build (Node → Python)
├── docker-compose.yml        # Optional convenience wrapper
├── .env                      # Environment variables (gitignored)
├── .env.example              # Committed template with placeholder values
└── .gitignore
```

### Key Boundaries

- **`frontend/`** is a self-contained Next.js project. It knows nothing about Python. It talks to the backend via `/api/*` endpoints and `/api/stream/*` SSE endpoints. Internal structure is up to the Frontend Engineer agent.
- **`backend/`** is a self-contained uv project with its own `pyproject.toml`. It owns all server logic including database initialization, schema, seed data, API routes, SSE streaming, market data, and LLM integration. Internal structure is up to the Backend/Market Data agents.
- **`backend/db/`** contains schema SQL definitions and seed logic. The backend lazily initializes the database on first request — creating tables and seeding default data if the SQLite file doesn't exist or is empty.
- **`db/`** at the top level is the runtime bind-mount target. The SQLite file (`db/finally.db`) is created here by the backend and persists across container restarts. Because it is a bind mount and not a named volume, the file is directly visible on the host — students can open it in a SQLite browser, and deleting it resets the app to a fresh seeded state.
- **`planning/`** contains project-wide documentation, including this plan. All agents reference files here as the shared contract. §8 is the API contract: if a request or response shape changes, it changes there first.
- **`test/`** contains Playwright E2E tests, run on the host against a running app container (no second container — see §12). Unit tests live within `frontend/` and `backend/` respectively, following each framework's conventions.
- **`scripts/`** contains start/stop scripts that wrap Docker commands.

---

## 5. Environment Variables

`.env.example` is committed with exactly these keys and placeholder values; `.env` holds the real
values and is gitignored. **Never paste a real key into a tracked file** — this document included.

```bash
# Required: OpenRouter API key for LLM chat functionality
OPENROUTER_API_KEY=your-openrouter-api-key-here

# Optional: Massive (Polygon.io) API key for real market data
# If not set, the built-in market simulator is used (recommended for most users)
MASSIVE_API_KEY=

# Optional: Set to "true" for deterministic mock LLM responses (testing)
LLM_MOCK=false
```

### Behavior

- If `MASSIVE_API_KEY` is set and non-empty → backend uses Massive REST API for market data
- If `MASSIVE_API_KEY` is absent or empty → backend uses the built-in market simulator
- If `LLM_MOCK=true` → backend returns deterministic mock LLM responses (for E2E tests)
- If `OPENROUTER_API_KEY` is missing and `LLM_MOCK` is not `true`, the app still starts and every other feature works; `POST /api/chat` returns a clear error telling the user to set the key

### How the backend loads them

- **In Docker**: real process environment variables, supplied by `--env-file .env`. There is no `.env` file inside the image.
- **In local development**: `python-dotenv` loads `<project root>/.env` at startup.
- **Precedence**: real environment variables always win; `.env` only fills in what isn't already set (`load_dotenv(override=False)`). This means `LLM_MOCK=true uv run uvicorn ...` works without editing `.env`.

---

## 6. Market Data

### Two Implementations, One Interface

Both the simulator and the Massive client implement the same abstract interface. The backend selects which to use based on the environment variable. All downstream code (SSE streaming, price cache, frontend) is agnostic to the source.

### Simulator (Default)

- Generates prices using geometric Brownian motion (GBM) with configurable drift and volatility per ticker
- Updates at ~500ms intervals
- Correlated moves across tickers (e.g., tech stocks move together)
- Occasional random "events" — sudden 2-5% moves on a ticker for drama
- Starts from realistic seed prices (e.g., AAPL ~$190, GOOGL ~$175, etc.)
- Runs as an in-process background task — no external dependencies

**Unknown tickers.** `seed_prices.py` only carries parameters for the ten defaults, but the user and the LLM can both add arbitrary symbols. Any symbol matching `^[A-Z]{1,5}$` is accepted; for one with no seed entry the simulator derives a deterministic starting price from a hash of the symbol (range $20–$400) and uses default drift/volatility with cross-sector correlation. Deterministic-from-symbol means the same ticker always starts at the same price, which keeps E2E tests stable.

### Massive API (Optional)

- REST API polling (not WebSocket) — simpler, works on all tiers
- Polls for the union of all watched tickers on a configurable interval
- Free tier (5 calls/min): poll every 15 seconds
- Paid tiers: poll every 2-15 seconds depending on tier
- Parses REST response into the same format as the simulator
- Unknown symbol → the add is rejected with 400 if the API returns no quote for it

**Closed markets.** Outside trading hours the API returns the same last price on every poll, so the UI goes completely still — no flashes, flat sparklines, a static P&L chart. That is correct behaviour, not a bug, but it makes for a dead demo. The simulator remains the default for demos and for all tests; the Massive path is for users who want real quotes during market hours. The header shows which source is active (from `/api/health`) so a frozen screen is self-explanatory.

### Shared Price Cache

- A single background task (simulator or Massive poller) writes to an in-memory price cache
- The cache holds the latest price, previous price, and timestamp for each ticker
- It also records each ticker's **open price** — the first price ever cached for that symbol in this process — which is the baseline for the "Chg %" column (see below)
- SSE streams read from this cache and push updates to connected clients
- This architecture supports future multi-user scenarios without changes to the data layer

### Which Tickers Are Tracked

The tracked set is **watchlist ∪ tickers with an open position**. This matters because portfolio
valuation needs a live price for every position, and the user (or the LLM) can remove a ticker from
the watchlist while still holding it:

- `POST /api/watchlist` → add to the watchlist *and* to the data source
- `DELETE /api/watchlist/{ticker}` → remove from the watchlist; stop tracking **only if** no open position exists for it
- A trade in an untracked ticker → start tracking it immediately (it is *not* auto-added to the watchlist)
- Closing a position in a ticker that is not on the watchlist → stop tracking it

This is the single place where watchlist state and portfolio state couple, so it is worth getting
right once, in one function, rather than at each call site.

### The "Chg %" Baseline

`change` / `change_percent` on a price update are **tick-over-tick** (used to drive the green/red
flash) and are far too small to display as a column — under the simulator they are ~0.1% noise.
The watchlist's percentage column instead uses `change_from_open_percent`, computed against the
ticker's open price as defined above. Under the Massive source, open price is the previous close
from the REST response, which makes the column a true daily change; under the simulator it is
"since the backend started", which is the closest honest equivalent. Because the baseline lives in
the backend cache, it survives a browser refresh — a frontend-only baseline would reset to 0.00%
on every reload.

### SSE Streaming

- Endpoint: `GET /api/stream/prices`
- Long-lived SSE connection; client uses the native `EventSource` API
- **Emission is change-driven, not fixed-cadence**: the endpoint polls the cache every ~500ms and emits only when the cache's version counter has advanced. Under the simulator that is effectively every 500ms; under Massive polling at 15s it is every 15s instead of 30 identical re-sends. Frontend behaviour is identical in both cases.
- One event carries **all** tracked tickers, as a JSON object keyed by ticker (not one event per ticker) — see §8 for the exact payload
- A `: ping` comment is emitted every 15s so idle connections aren't dropped by proxies or browsers
- A `retry: 1000` directive is sent on connect; the client handles reconnection automatically (built into `EventSource`)

---

## 7. Database

### SQLite with Lazy Initialization

The backend checks for the SQLite database on startup (or first request). If the file doesn't exist or tables are missing, it creates the schema and seeds default data. This means:

- No separate migration step
- No manual database setup
- Fresh Docker volumes start with a clean, seeded database automatically

### Conventions

- **Timestamps**: ISO-8601 in **UTC**, always with an offset — `datetime.now(timezone.utc).isoformat()`. (The SSE price payload is the one exception: it carries Unix epoch seconds, because that is what the already-built market data layer emits and what charting libraries want.)
- **User id**: the literal `"default"` appears in exactly one place in the code — a `DEFAULT_USER_ID` constant — and every query references that constant.
- **Money**: rounded to 2dp on every write. Rounding at the boundary rather than on read keeps floating-point drift out of `cash_balance` over a long demo session.
- **Quantities**: rounded to 4dp (fractional shares are supported).

### Concurrency

Several writers touch one SQLite file: request handlers, the 30-second snapshot task, and
LLM-triggered trades. The rules:

- `PRAGMA journal_mode=WAL` and `PRAGMA busy_timeout=5000` at initialization
- Short-lived connections per unit of work, `check_same_thread=False`
- All blocking DB work runs off the event loop via `asyncio.to_thread`
- Writes are serialized behind a single application-level lock; a trade (read balance → validate → write position, trade, snapshot) executes inside one transaction

### Schema

All tables include a `user_id` column defaulting to `"default"`. This is hardcoded for now (single-user) but enables future multi-user support without schema migration.

**users_profile** — User state (cash balance)
- `id` TEXT PRIMARY KEY (default: `"default"`)
- `cash_balance` REAL (default: `10000.0`)
- `created_at` TEXT (ISO timestamp)

**watchlist** — Tickers the user is watching
- `id` TEXT PRIMARY KEY (UUID)
- `user_id` TEXT (default: `"default"`)
- `ticker` TEXT
- `added_at` TEXT (ISO timestamp)
- UNIQUE constraint on `(user_id, ticker)`

**positions** — Current holdings (one row per ticker per user)
- `id` TEXT PRIMARY KEY (UUID)
- `user_id` TEXT (default: `"default"`)
- `ticker` TEXT
- `quantity` REAL (fractional shares supported)
- `avg_cost` REAL
- `updated_at` TEXT (ISO timestamp)
- UNIQUE constraint on `(user_id, ticker)`

**trades** — Trade history (append-only log)
- `id` TEXT PRIMARY KEY (UUID)
- `user_id` TEXT (default: `"default"`)
- `ticker` TEXT
- `side` TEXT (`"buy"` or `"sell"`)
- `quantity` REAL (fractional shares supported)
- `price` REAL
- `executed_at` TEXT (ISO timestamp)

**portfolio_snapshots** — Portfolio value over time (for P&L chart). Recorded every 30 seconds by a background task, and immediately after each trade execution.
- `id` TEXT PRIMARY KEY (UUID)
- `user_id` TEXT (default: `"default"`)
- `total_value` REAL — defined as `cash_balance + Σ(quantity × latest cached price)`; a position with no cached price yet is valued at `quantity × avg_cost`
- `recorded_at` TEXT (ISO timestamp)

Snapshots are written whether or not a browser is connected, so the P&L line stays continuous
across refreshes. At 30-second intervals that is 2,880 rows/day, so the task prunes on write:
**the most recent 2,000 rows are retained** (~16 hours), which comfortably covers any demo session
and keeps the table and the history response bounded.

**chat_messages** — Conversation history with LLM
- `id` TEXT PRIMARY KEY (UUID)
- `user_id` TEXT (default: `"default"`)
- `role` TEXT (`"user"` or `"assistant"`)
- `content` TEXT
- `actions` TEXT (JSON — trades executed, watchlist changes made; null for user messages)
- `created_at` TEXT (ISO timestamp)

### Default Seed Data

- One user profile: `id="default"`, `cash_balance=10000.0`
- Ten watchlist entries: AAPL, GOOGL, MSFT, AMZN, TSLA, NVDA, META, JPM, V, NFLX

---

## 8. API Endpoints

**This section is the integration contract between the Backend, Frontend and E2E agents.** They are
built in parallel against it, so a shape change lands here first and is announced. Everything is
same-origin under `/api` — no CORS.

**Conventions**

- Money is a float rounded to 2dp; quantity a float rounded to 4dp; percentages are numbers, not strings (`1.18` means 1.18%)
- Timestamps from the database are ISO-8601 UTC strings; the SSE payload uses Unix epoch seconds (§7)
- Tickers are uppercased on input and always returned uppercase
- Errors return `{"error": "<human-readable message>"}` with the status codes listed per endpoint
- A field that isn't known yet is `null`, never `0` — the frontend renders `—` for it

### Market Data

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/stream/prices` | SSE stream of live price updates |

One event carries every tracked ticker, keyed by symbol (line-wrapped below for readability — on the
wire the `data:` payload is a single line, terminated by a blank line):

```
retry: 1000

data: {"AAPL":{"ticker":"AAPL","price":190.52,"previous_price":190.48,"open_price":190.00,
"timestamp":1758800591.234,"change":0.04,"change_percent":0.021,
"change_from_open_percent":0.274,"direction":"up"},"GOOGL":{...}}
```

`direction` is `"up"` / `"down"` / `"flat"` and drives the flash. `change_percent` is tick-over-tick;
`change_from_open_percent` is what the watchlist column displays (§6). Emission is change-driven, with
a `: ping` comment every 15s.

### Portfolio

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/portfolio` | Positions, cash, total value, unrealized P&L |
| POST | `/api/portfolio/trade` | Execute a market order |
| GET | `/api/portfolio/history?limit=500` | Portfolio value snapshots for the P&L chart |

`GET /api/portfolio` → 200

```json
{
  "cash_balance": 8076.50,
  "positions": [
    {"ticker": "AAPL", "quantity": 10.0, "avg_cost": 190.10, "current_price": 192.35,
     "market_value": 1923.50, "unrealized_pnl": 22.50, "unrealized_pnl_percent": 1.18}
  ],
  "positions_value": 1923.50,
  "total_value": 10000.00,
  "total_unrealized_pnl": 22.50
}
```

`POST /api/portfolio/trade` — body `{"ticker": "AAPL", "side": "buy", "quantity": 10}` → 201

```json
{
  "trade": {"id": "…", "ticker": "AAPL", "side": "buy", "quantity": 10.0,
            "price": 192.35, "executed_at": "2026-09-25T14:03:11.412000+00:00"},
  "cash_balance": 8076.50,
  "position": {"ticker": "AAPL", "quantity": 10.0, "avg_cost": 190.10}
}
```

`position` is `null` when a sell closes the position out. Validation, all returning 400 with a message
the chat assistant can quote verbatim:

| Case | Behaviour |
|---|---|
| `quantity <= 0` or not a number | Reject |
| Invalid symbol (not `^[A-Z]{1,5}$`) | Reject |
| Buy with `quantity × price > cash_balance` | Reject — no partial fills |
| Sell more than held | Reject outright; no clamping, no shorting |
| Ticker not currently tracked | Start tracking, wait up to 2s for a first price, then fill; reject if no price arrives |

Fills are at the latest cached price at the moment of execution. A successful trade writes the trade
row, upserts the position (or deletes it at ~0 quantity), updates cash, and records a snapshot — in one
transaction.

`GET /api/portfolio/history?limit=500` → 200 — oldest-first, default 500, max 2000

```json
{"snapshots": [{"total_value": 10000.00, "recorded_at": "2026-09-25T14:00:00+00:00"}]}
```

### Watchlist

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/watchlist` | Current watchlist tickers |
| POST | `/api/watchlist` | Add a ticker: `{"ticker": "PYPL"}` |
| DELETE | `/api/watchlist/{ticker}` | Remove a ticker |

All three return the full list — `{"tickers": ["AAPL", "GOOGL", …]}` — so the frontend replaces state
rather than reconciling it. **Prices are deliberately not included**: they arrive on the SSE stream,
which is the single source of truth for price the moment its first event lands. POST returns 201, or
409 if already present, or 400 for an invalid/unquotable symbol. DELETE returns 200, or 404 if the
ticker isn't on the list; it does not stop price tracking while a position is open (§6).

### Chat

| Method | Path | Description |
|--------|------|-------------|
| POST | `/api/chat` | Send a message, receive the complete response plus executed actions |
| GET | `/api/chat?limit=50` | Recent conversation history, oldest-first |

`POST /api/chat` — body `{"message": "buy 10 AAPL"}` → 200

```json
{
  "message": "Bought 10 AAPL at $192.35. That's 19% of your portfolio in one name — worth watching.",
  "actions": {
    "trades": [
      {"ticker": "AAPL", "side": "buy", "quantity": 10, "status": "executed", "price": 192.35},
      {"ticker": "TSLA", "side": "buy", "quantity": 50, "status": "failed",
       "error": "Insufficient cash: need $12,450.00, have $8,076.50"}
    ],
    "watchlist_changes": [{"ticker": "PYPL", "action": "add", "status": "executed"}]
  }
}
```

`actions` is `null` when the assistant only talked. Each entry is `"executed"` or `"failed"`; failures
carry `error`. `GET /api/chat` returns `{"messages": [{"id", "role", "content", "actions",
"created_at"}]}` with `actions` already parsed from its stored JSON.

### System

| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/health` | Health / readiness check |
| GET | `/api/bootstrap` | Everything needed for first paint, in one call |
| POST | `/api/reset` | Reset to a fresh seeded state |

`GET /api/health` → 200 — used by Docker, and by E2E tests to wait for a warm price cache instead of
sleeping:

```json
{"status": "ok", "market_source": "simulator", "tickers_cached": 10, "db": "ok"}
```

`GET /api/bootstrap` → 200 — `{"portfolio": {…}, "watchlist": {…}, "history": {…}, "chat": {…},
"health": {…}}`, each value exactly the payload of its own endpoint. This removes four round-trips and
the load-order coordination between components on first paint; the individual endpoints remain, and are
what everything uses after a mutation.

`POST /api/reset` → 200 — clears positions, trades, snapshots and chat, restores `cash_balance` to
10000.0 and the default ten-ticker watchlist. Returns the same body as `/api/bootstrap`. Cheap to
build, and it saves deleting the database file during demos and test runs.

---

## 9. LLM Integration

When writing code to make calls to LLMs, use cerebras-inference skill to use LiteLLM via OpenRouter to the `openrouter/openai/gpt-oss-120b` model with Cerebras as the inference provider. Structured Outputs should be used to interpret the results.

`OPENROUTER_API_KEY` comes from the environment (§5). This adds `litellm` and `python-dotenv` to
`backend/pyproject.toml`, which currently declares only fastapi, uvicorn, numpy, massive and rich.

**If schema-constrained output isn't available on this route.** Not every model/provider pairing on
OpenRouter honours a JSON-schema `response_format`, and this is the one unknown that would break the
headline feature. The agent implementing chat verifies it first with a single throwaway call. If it
isn't honoured: instruct the schema in the system prompt, parse defensively (strip markdown fences,
`json.loads`), and on a parse failure retry **once** with the parse error appended to the prompt. If
the retry also fails, return `{"message": "<raw text>", "actions": null}` so the user still sees
something rather than an error toast. The rest of the design is unaffected either way.

### How It Works

When the user sends a chat message, the backend:

1. Loads the user's current portfolio context (cash, positions with P&L, watchlist with live prices, total portfolio value)
2. Loads the **last 20 messages** from the `chat_messages` table — a hard cap, so a long demo session can't overflow the context window
3. Constructs a prompt with a system message, portfolio context, conversation history, and the user's new message
4. Calls the LLM via LiteLLM → OpenRouter, requesting structured output, using the cerebras-inference skill
5. Parses the complete structured JSON response
6. Auto-executes any trades or watchlist changes specified in the response
7. Stores the message and executed actions in `chat_messages`
8. Returns the complete JSON response to the frontend (no token-by-token streaming — Cerebras inference is fast enough that a loading indicator is sufficient)

### Structured Output Schema

The LLM is instructed to respond with JSON matching this schema:

```json
{
  "message": "Your conversational response to the user",
  "trades": [
    {"ticker": "AAPL", "side": "buy", "quantity": 10}
  ],
  "watchlist_changes": [
    {"ticker": "PYPL", "action": "add"}
  ]
}
```

- `message` (required): The conversational text shown to the user
- `trades` (optional): Array of trades to auto-execute. Each trade goes through the same validation as manual trades (sufficient cash for buys, sufficient shares for sells)
- `watchlist_changes` (optional): Array of watchlist modifications

### Auto-Execution

Trades specified by the LLM execute automatically — no confirmation dialog. This is a deliberate design choice:
- It's a simulated environment with fake money, so the stakes are zero
- It creates an impressive, fluid demo experience
- It demonstrates agentic AI capabilities — the core theme of the course

**Execution semantics** — these are the details two agents would otherwise guess differently:

- Actions execute **sequentially, in the order returned**, through exactly the same code path and validation as manual trades. Fills use the latest cached price at the moment of execution, so a trade may fill a few cents away from the price the LLM reasoned about — that is realistic and acceptable.
- **Successes are kept when a later action fails.** There is no batch rollback: if trade 2 of 3 fails, trades 1 and 3 still stand. Each attempt is recorded with a `status` of `"executed"` or `"failed"` and, on failure, the validation message (§8).
- **No second LLM call.** The failure is reported by the backend in the `actions` payload and rendered inline by the frontend (red row, plain error text). Re-prompting the model to explain its own failure would double the latency of the headline demo for no user benefit — the error text is already human-readable.
- Watchlist changes follow the same rules; adding a ticker that is already present is a no-op reported as `"executed"`, not an error.

### System Prompt Guidance

The LLM should be prompted as "FinAlly, an AI trading assistant" with instructions to:
- Analyze portfolio composition, risk concentration, and P&L
- Suggest trades with reasoning
- Execute trades when the user asks or agrees
- Manage the watchlist proactively
- Be concise and data-driven in responses
- Always respond with valid structured JSON

### LLM Mock Mode

When `LLM_MOCK=true`, the backend returns deterministic mock responses instead of calling OpenRouter. This enables:
- Fast, free, reproducible E2E tests
- Development without an API key
- CI/CD pipelines

The mock's behaviour is **part of the test contract** — the E2E scenario "trade execution appears
inline" depends on it actually emitting a trade — so it is specified here rather than left to the
implementer. No network, no randomness, matched in order:

| Input matches | Mock returns |
|---|---|
| `/(buy\|sell)\s+(\d+(?:\.\d+)?)\s+([A-Za-z]{1,5})/i` | `message`: `"Mock: {side} {qty} {TICKER}."`, plus that one trade |
| `/watch\s+([A-Za-z]{1,5})/i` | `message`: `"Mock: added {TICKER} to your watchlist."`, plus that watchlist add |
| `/unwatch\s+([A-Za-z]{1,5})/i` | `message`: `"Mock: removed {TICKER} from your watchlist."`, plus that removal |
| anything else | `message`: `"Mock: your portfolio is worth ${total_value}. No actions taken."`, `actions`: `null` |

Mocked actions go through real validation, so `buy 9999 AAPL` still fails on insufficient cash — which
is exactly what the "failed trade renders inline" test needs.

---

## 10. Frontend Design

### Layout

The frontend is a single-page application with a dense, terminal-inspired layout. The specific component architecture and layout system is up to the Frontend Engineer, but the UI should include these elements:

- **Watchlist panel** — grid/table of watched tickers with: ticker symbol, current price (flashing green/red on change), a **"Chg %"** column fed by `change_from_open_percent` (§6 — not the tick-over-tick number, which is noise), and a sparkline mini-chart (accumulated from SSE since page load)
- **Main chart area** — larger chart for the currently selected ticker, price over time. Clicking a ticker in the watchlist selects it here. It draws from the same client-side buffer as the sparklines, so it starts empty on a fresh load and fills in — there is no backend price history (§2, Out of Scope). Show a "collecting data…" state rather than an empty axis for the first few seconds.
- **Portfolio heatmap** — treemap visualization where each rectangle is a position, sized by portfolio weight, colored by P&L (green = profit, red = loss)
- **P&L chart** — line chart showing total portfolio value over time, using data from `portfolio_snapshots`
- **Positions table** — tabular view of all positions: ticker, quantity, avg cost, current price, unrealized P&L, % change. Unrealized only; realized P&L is out of scope (§2).
- **Trade bar** — simple input area: ticker field, quantity field, buy button, sell button. Market orders, instant fill.
- **AI chat panel** — docked/collapsible sidebar. Message input, scrolling conversation history, loading indicator while waiting for LLM response. Trade executions and watchlist changes shown inline as confirmations.
- **Header** — portfolio total value (updating live), connection status indicator, cash balance

### Technical Notes

- **First paint**: one `GET /api/bootstrap` call, then open the SSE connection. Individual endpoints are used after mutations.
- Use `EventSource` for the SSE connection to `/api/stream/prices`. Each event replaces the whole price map; the `direction` field drives the flash. Connection status for the header dot comes from `EventSource.readyState` plus its `onerror`/`onopen` handlers.
- **Charting: Recharts, and only Recharts.** It covers all four visualizations — sparkline (a `<LineChart>` with axes and tooltip disabled), main price chart, P&L line chart, and the portfolio heatmap via its built-in `<Treemap>`. Adding Lightweight Charts would mean a second library solely because it has no treemap. Disable animation on live-updating charts (`isAnimationActive={false}`) — at 500ms updates the enter animation never finishes and the chart visibly stutters.
- **Price buffer**: keep a rolling client-side buffer of the last **300 points per tracked ticker** (~2.5 minutes at 500ms), in a ref rather than state, so memory is bounded and switching the selected ticker is instant. Re-render charts on a throttle (~250ms), not on every event.
- **Price flash**: use a CSS keyframe animation retriggered by a changing React `key` (or by toggling `animation-name`), not `setTimeout` + add/remove class. With 10+ tickers updating twice a second, the timer-based approach schedules thousands of timeouts per minute and leaks them on unmount.
- All API calls go to the same origin (`/api/*`) — no CORS configuration needed
- Tailwind CSS for styling with a custom dark theme

---

## 11. Docker & Deployment

### Multi-Stage Dockerfile

```
Stage 1: Node 20 slim
  - Copy frontend/
  - npm install && npm run build (produces static export)

Stage 2: Python 3.12 slim
  - Install uv
  - Copy backend/
  - uv sync (install Python dependencies from lockfile)
  - Copy frontend build output into a static/ directory
  - Expose port 8000
  - CMD: uvicorn serving FastAPI app
```

FastAPI serves the static frontend files and all API routes on port 8000.

### Serving the Static Export

Details that decide whether deep links work:

- API routers (including `/api/stream/*`) are registered **before** the catch-all static mount, so `/api/*` is never shadowed by a file lookup
- The export directory is mounted at `/`, with `index.html` served for `/`
- `trailingSlash: true` in `next.config.js` so each route exports as `route/index.html` and FastAPI's static handler resolves it directly
- Any unmatched non-`/api` path falls back to `index.html` (this is a single-page app; a hard refresh on any route must work)

### Docker Volume

The SQLite database persists via a bind mount of the project's `db/` directory:

```bash
docker run -v "$(pwd)/db:/app/db" -p 8000:8000 --env-file .env finally
```

The `db/` directory in the project root maps to `/app/db` in the container, and the backend writes
`finally.db` there. A bind mount rather than a named volume is deliberate: the database is visible on
the host, students can open it in any SQLite browser to see what their trades did, and deleting
`db/finally.db` is the obvious way to start over. (On Windows the start script passes
`${PWD}` equivalently.)

### Development (without rebuilding the image)

The Docker path is for running the app; it is not the inner loop. Two processes:

```bash
# terminal 1 — API on :8000
cd backend && uv run uvicorn app.main:app --reload --port 8000

# terminal 2 — frontend on :3000 with hot reload
cd frontend && npm run dev
```

`next.config.js` carries a `rewrites` rule proxying `/api/*` to `http://localhost:8000` so the dev
server sees the same single-origin paths as production. `rewrites` is ignored under
`output: 'export'`, so the production build is unaffected and no code needs an environment switch.

### Start/Stop Scripts

**`scripts/start_mac.sh`** (macOS/Linux):
- Builds the Docker image if not already built (or if `--build` flag passed)
- Runs the container with the volume mount, port mapping, and `.env` file
- Prints the URL to access the app
- Optionally opens the browser

**`scripts/stop_mac.sh`** (macOS/Linux):
- Stops and removes the running container
- Does NOT remove the volume (data persists)

**`scripts/start_windows.ps1`** / **`scripts/stop_windows.ps1`**: PowerShell equivalents for Windows.

All scripts should be idempotent — safe to run multiple times.

### Cloud Deployment

Out of scope. The container has no host-specific assumptions, so it would deploy to App Runner,
Render or similar, but nothing in this build targets that and no agent should spend a cycle on
Terraform or deployment config.

---

## 12. Testing Strategy

### Unit Tests (within `frontend/` and `backend/`)

**Backend (pytest)**:
- Market data: simulator generates valid prices, GBM math is correct, Massive API response parsing works, both implementations conform to the abstract interface
- Portfolio: trade execution logic, P&L calculations, edge cases (selling more than owned, buying with insufficient cash, selling at a loss)
- LLM: structured output parsing handles all valid schemas, graceful handling of malformed responses, trade validation within chat flow
- API routes: correct status codes, response shapes, error handling

**Frontend (React Testing Library or similar)**:
- Component rendering with mock data
- Price flash animation triggers correctly on price changes
- Watchlist CRUD operations
- Portfolio display calculations
- Chat message rendering and loading state

### E2E Tests (in `test/`)

**Infrastructure**: Playwright runs **on the host**, against the app container started by the normal
start script (`npx playwright test` in `test/`). Browser dependencies stay out of the production image
either way, and this avoids a second image, a shared network, and volume plumbing just to read results
back. Playwright's `webServer` config can start the container so a bare `npx playwright test` works
from a cold machine.

**Environment**: the app under test runs with `LLM_MOCK=true` and no `MASSIVE_API_KEY`, so the LLM is
deterministic (§9) and prices come from the simulator, whose unknown-ticker prices are derived
deterministically from the symbol (§6).

**Isolation**: each spec starts with `POST /api/reset` rather than deleting a database file, and waits
for `GET /api/health` to report `tickers_cached > 0` rather than sleeping.

**Key Scenarios**:
- Fresh start: default watchlist appears, $10k balance shown, prices are streaming
- Add and remove a ticker from the watchlist — including a ticker with no seed price (e.g. PYPL)
- Buy shares: cash decreases, position appears, portfolio updates
- Sell shares: cash increases, position updates or disappears
- Rejected trade: buying beyond available cash shows the error and changes nothing
- Removing a watchlist ticker you still hold keeps its position priced (§6)
- Portfolio visualization: heatmap renders with correct colors, P&L chart has data points
- AI chat (mocked): send a message, receive a response, trade execution appears inline
- AI chat failure path: a mocked trade that fails validation renders inline as an error

**Stretch scenario** — *SSE resilience*: disconnect and verify reconnection. This needs CDP offline
emulation (`context.setOffline(true)`) or stopping the container mid-run, and is inherently timing
sensitive. Build it last, and if it proves flaky, assert the header's connection indicator turns
yellow/red instead of asserting full recovery.

---

## 13. Build Order

The remaining work has real dependencies. Sequencing it explicitly means agents aren't blocked on
each other or guessing at shapes that don't exist yet.

| # | Component | Depends on | Unblocks |
|---|---|---|---|
| 1 | **Database layer** — schema, lazy init, seed, `DEFAULT_USER_ID`, WAL setup (§7) | Market data (done) | Everything |
| 2 | **Portfolio + watchlist API** — trade execution, validation, valuation, snapshot task, tracked-set rules (§6, §8) | 1 | 3, 4, 5 |
| 3 | **App assembly** — `app/main.py`: lifespan starts the market source and snapshot task, mounts routers then static files, `/api/health`, `/api/bootstrap`, `/api/reset` (§8, §11) | 2 | 4, 5, 6 |
| 4 | **Frontend shell** — layout, SSE hook and price buffer, watchlist, charts, positions, trade bar (§10) | 3 (or mocks against §8) | 6 |
| 5 | **Chat** — LLM integration, mock mode, auto-execution (§9) | 2, 3 | 6 |
| 6 | **Docker + scripts + E2E** — Dockerfile, start/stop scripts, Playwright specs (§11, §12) | 3, 4, 5 | — |

Steps 4 and 5 can run in parallel once step 3 is up, because §8 pins every shape they share. An agent
that needs a shape not in §8 should add it to §8 first.

---

## 14. Review Notes

A documentation review raised 25 questions and 7 simplification opportunities against the original
plan. All are now resolved inline in the sections above; this is the decision log, kept so the
reasoning isn't lost and so a reviewer can object to a specific call.

### Decisions folded into the plan

| Item | Decision | Where |
|---|---|---|
| Live API key pasted into §5 | Placeholder restored; real key moved to the gitignored `.env`; `.env.example` committed | §5 |
| Named volume vs. `db/` bind mount | Bind mount `$(pwd)/db:/app/db` — the DB is inspectable and deletable on the host | §4, §11 |
| SSE cadence vs. change detection | Change-driven emission (matches the built code) + 15s `: ping` heartbeat | §6, §8 |
| "Daily change %" baseline | New `open_price` in the cache; watchlist shows `change_from_open_percent` | §6, §8, §10 |
| Removing a ticker you still hold | Tracked set = watchlist ∪ open positions | §6 |
| Unknown tickers | `^[A-Z]{1,5}$`; simulator derives a deterministic price from the symbol; Massive rejects unquotable symbols | §6 |
| Trading an untracked ticker | Track it, wait up to 2s for a price, fill; not added to the watchlist | §8 |
| Trade validation | qty > 0, no shorting, no clamping, no partial fills, money at 2dp, delete position at ~0 | §8 |
| Realized P&L | Out of scope; derivable from `trades` later | §2, §10 |
| Main chart history | Client-side only, 300-point rolling buffer per ticker, "collecting data…" state | §2, §10 |
| `portfolio_snapshots` growth | `?limit=` (default 500, max 2000) and prune to the most recent 2,000 rows | §7, §8 |
| Timestamps | ISO-8601 UTC everywhere; Unix epoch seconds only in the SSE payload | §7 |
| SQLite concurrency | WAL, busy_timeout, `asyncio.to_thread`, one write lock, trade in one transaction | §7 |
| No chat history endpoint | `GET /api/chat?limit=50` added | §8 |
| Prompt history window | Last 20 messages, hard cap | §9 |
| Partial trade failure | Sequential, successes kept, no rollback, no second LLM call, per-action `status` | §9, §8 |
| `LLM_MOCK` behaviour | Fully specified regex table — it is part of the test contract | §9 |
| Structured-output support | Verify first; documented prompt-and-parse fallback with one retry | §9 |
| Missing dependencies | `litellm`, `python-dotenv` called out | §9 |
| Env var precedence | Real env wins; `.env` fills gaps via `load_dotenv(override=False)` | §5 |
| No frontend dev loop | `uvicorn --reload` + `next dev` with a dev-only `rewrites` proxy | §11 |
| Static export serving | Routers before static mount, `trailingSlash`, SPA fallback to `index.html` | §11 |
| `/api/health` payload | Returns source, cached ticker count, db status — E2E readiness gate | §8, §12 |
| No reset path | `POST /api/reset` added | §8, §12 |
| Closed markets on Massive | Documented as expected; simulator stays the demo/test default | §6 |
| SSE resilience E2E | Demoted to a stretch scenario with a softer fallback assertion | §12 |
| Two charting libraries | Recharts only — its `<Treemap>` covers the heatmap | §10 |
| Playwright in a container | Runs on the host against the app container | §4, §12 |
| Four calls on first paint | `GET /api/bootstrap` | §8, §10 |
| Prices duplicated in `/api/watchlist` | Removed — SSE is the single source of truth for price | §8 |
| Terraform / App Runner stretch goal | Cut | §11 |
| `user_id` hardcoded in many places | Single `DEFAULT_USER_ID` constant | §7 |
| Timer-based price flash | CSS keyframe retriggered by `key` | §10 |
| No written API contract | §8 rewritten as the contract, with request/response shapes per endpoint | §8 |
| No stated build order | Added | §13 |

### Still open

1. **`open_price` requires a small change to the completed market data component.** `PriceCache` must
   record the first price seen per ticker, and `PriceUpdate.to_dict()` must emit `open_price` and
   `change_from_open_percent`. It is additive (a field and two properties) but it touches a module
   marked complete with 73 passing tests. The alternative — computing the baseline in the browser —
   was rejected because it resets to 0.00% on every refresh. Confirm you're happy for that module to
   be reopened.

2. **The deterministic-price-for-unknown-tickers rule also lands in the simulator**, for the same
   reason: `seed_prices.py` only knows the default ten, and the §9 example has the LLM adding PYPL.

3. **Structured output on `openrouter/openai/gpt-oss-120b` via Cerebras is unverified.** §9 has a
   fallback, but the answer should be established with one real call before the chat agent starts.

4. **Rotate the OpenRouter key?** It was only ever in the working tree, never committed (`git log`
   confirms `HEAD` carries the placeholder), so reverting it closed the exposure. Rotate anyway only
   if that key was shared elsewhere.
