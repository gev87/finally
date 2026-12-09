# Massive API — Stock Prices Reference

Reference for retrieving **current** and **end-of-day** US stock prices for **many tickers at once** from
Massive (formerly Polygon.io). It is written for the agent implementing `MassiveDataSource`
(see `MARKET_INTERFACE.md`). Researched December 2026 against `massive.com/docs` and the
`massive` Python client v2.13.0.

---

## 1. Background

- Polygon.io rebranded as **Massive.com** on 30 October 2025. Existing keys, accounts and endpoint
  paths carried over unchanged.
- REST base URL: **`https://api.massive.com`**. `https://api.polygon.io` still works during a long
  transition period, but new code should use the Massive host.
- Official Python client: PyPI package **`massive`** (formerly `polygon-api-client`), Python ≥ 3.10.
  Import as `from massive import RESTClient`.
- Machine-readable docs: every page has a markdown twin. The index is `https://massive.com/docs/llms.txt`,
  and pages follow the pattern `https://massive.com/docs/rest/stocks/<group>/<page>.md`.

---

## 2. Authentication

Use either of these:

| Method | Example |
|---|---|
| Header (preferred, because the key stays out of URLs and logs) | `Authorization: Bearer <MASSIVE_API_KEY>` |
| Query parameter | `?apiKey=<MASSIVE_API_KEY>` |

The Python client sends the `Authorization: Bearer` header and redacts it in debug logs.

> **Gotcha: the client reads the env var at import time.** The constructor signature is
> `RESTClient(api_key=os.getenv("MASSIVE_API_KEY"), ...)`. That default is evaluated once, **when
> `massive` is first imported**. If `load_dotenv()` runs after that import, the default is `None` and the
> constructor raises `AuthError`. Always pass `api_key=` explicitly.

---

## 3. Plans, entitlements and rate limits

This section decides the design, because **the free tier cannot call the snapshot endpoints.**

| Plan (individual) | Price¹ | Rate limit | Recency | Snapshots | Last trade | Aggregates / prev close / grouped daily |
|---|---|---|---|---|---|---|
| **Stocks Basic** | $0 | **5 requests / minute** | **End-of-day** | ❌ | ❌ | ✅ (2 yrs history) |
| Stocks Starter | ~$29/mo | Unlimited² | 15-min delayed | ✅ | ❌ | ✅ (5 yrs) |
| Stocks Developer | ~$79/mo | Unlimited² | 15-min delayed | ✅ | ✅ | ✅ (10 yrs) |
| Stocks Advanced | ~$199/mo | Unlimited² | **Real-time** | ✅ | ✅ | ✅ (all) |
| Stocks Business | contract | Unlimited² | Real-time | ✅ (+ FMV) | with Expansion | ✅ |

¹ Prices are from third-party listings and vary; check `massive.com/pricing`. The entitlement and recency
columns come from each endpoint's own "Plan Access / Plan Recency" table in the official docs.
² Massive asks paying users to stay under ~100 requests/second.

What this means for FinAlly:

- **Paid key (Starter or above):** one Full Market Snapshot call returns every watched ticker. Polling
  every 2 to 15 seconds is fine. Starter and Developer data is 15 minutes behind, and only Advanced is
  real-time.
- **Free key (Basic):** there is no intraday data at all. The useful endpoint is **Daily Market Summary
  (grouped daily)**. One call returns the end-of-day bar for *every* US stock, so prices change once a
  day. PLAN.md §6 assumes "free tier: poll every 15 seconds", but on Basic that would only fetch the
  same end-of-day number again and again. `MARKET_INTERFACE.md` therefore uses a separate
  **end-of-day mode** for Basic keys.
- The free tier allows 5 requests per minute. A burst of retries on HTTP 429 will lock you out for the
  rest of that minute (see §9).

---

## 4. Endpoint catalogue (stocks, price-related)

| Purpose | Method & path | Tickers per call | Basic? | Python client method |
|---|---|---|---|---|
| **Full Market Snapshot**: latest trade, minute, day and prev-day bars for many tickers | `GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=A,B,C` | many (all if omitted) | ❌ | `get_snapshot_all("stocks", tickers=[...])` |
| Unified Snapshot: multi-asset, session-based fields | `GET /v3/snapshot?ticker.any_of=A,B,C` | ≤ 250 | ❌ | `list_universal_snapshots(ticker_any_of=[...])` |
| Single Ticker Snapshot | `GET /v2/snapshot/locale/us/markets/stocks/tickers/{T}` | 1 | ❌ | `get_snapshot_ticker("stocks", T)` |
| Last Trade | `GET /v2/last/trade/{T}` | 1 | ❌ (Developer+) | `get_last_trade(T)` |
| **Daily Market Summary (grouped daily)**: EOD bar for every stock on a date | `GET /v2/aggs/grouped/locale/us/market/stocks/{YYYY-MM-DD}` | all | ✅ | `get_grouped_daily_aggs(date)` |
| Previous Day Bar | `GET /v2/aggs/ticker/{T}/prev` | 1 | ✅ | `get_previous_close_agg(T)` |
| Daily Ticker Summary (open/close + pre/after-hours) | `GET /v1/open-close/{T}/{YYYY-MM-DD}` | 1 | ✅ | `get_daily_open_close_agg(T, date)` |
| Custom Bars (OHLC range) | `GET /v2/aggs/ticker/{T}/range/{mult}/{span}/{from}/{to}` | 1 | ✅ | `list_aggs(...)` / `get_aggs(...)` |
| Market Status | `GET /v1/marketstatus/now` | n/a | ✅ | `get_market_status()` |

The two bold rows are the ones FinAlly uses. The others are listed so the choice is visible.

**Why the v2 Full Market Snapshot rather than the v3 Unified Snapshot?** Both work for stocks. The v2
endpoint returns `prevDay.c` (the previous close, which is FinAlly's "open price" baseline) as a stable
top-level field. It takes any number of tickers in a single non-paginated response, and its parsing is
documented in the client as `TickerSnapshot`. The v3 endpoint caps out at 250 tickers, paginates with a
default `limit` of 10, and leaves out session price fields when a stock hasn't traded yet in the session.

---

## 5. Full Market Snapshot (real-time / delayed, many tickers)

```
GET https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT,NVDA
Authorization: Bearer $MASSIVE_API_KEY
```

| Query param | Notes |
|---|---|
| `tickers` | Comma-separated, **case-sensitive** (send uppercase). Leave it out to get the whole market (10,000+ rows, so don't). |
| `include_otc` | Default `false`. |

### Response (abridged from the official sample)

```json
{
  "count": 1,
  "status": "OK",
  "tickers": [
    {
      "ticker": "BCAT",
      "day":      {"o": 20.64, "h": 20.64, "l": 20.506, "c": 20.506, "v": 37216, "vw": 20.616},
      "min":      {"o": 20.506, "h": 20.506, "l": 20.506, "c": 20.506, "v": 5000,
                   "av": 37216, "n": 1, "t": 1684428600000, "vw": 20.5105},
      "prevDay":  {"o": 20.79, "h": 21, "l": 20.5, "c": 20.63, "v": 292738, "vw": 20.6939},
      "lastTrade":{"p": 20.506, "s": 2416, "t": 1605192894630916600, "x": 4, "c": [14, 41], "i": "71675577320245"},
      "lastQuote":{"p": 20.5, "s": 13, "P": 20.6, "S": 22, "t": 1605192959994246100},
      "todaysChange": -0.124,
      "todaysChangePerc": -0.601,
      "updated": 1605192894630916600
    }
  ]
}
```

| Field | Meaning | Units |
|---|---|---|
| `lastTrade.p` | Last trade price, **only on plans that include trades** (Developer+) | USD |
| `min.c` | Close of the most recent minute bar | USD |
| `day.c` / `day.o` | Today's running close / official open | USD |
| `prevDay.c` | **Previous session's close**, used as the daily-change baseline | USD |
| `todaysChange`, `todaysChangePerc` | Change vs `prevDay.c` (percent is already ×100) | USD / % |
| `updated`, `lastTrade.t`, `lastQuote.t` | **Nanosecond** Unix timestamps | ns |
| `min.t` | **Millisecond** Unix timestamp | ms |

### Things to watch for

1. **`lastTrade` is missing on Starter.** Get the price from a fallback chain:
   `lastTrade.p → min.c → day.c → prevDay.c`, skipping missing values and zeros.
2. **Daily reset.** From 2026-12-06, snapshot data is cleared every day **before the overnight session
   opens at 9:00 PM ET** and then fills in again as exchanges report. Right after the reset, `day` and `min`
   can be empty or all zeros. The fallback chain above covers this.
3. **Unknown symbols are dropped, not errored.** A ticker that doesn't exist is simply missing from
   `tickers[]`. To validate a symbol, request it alone and check that it comes back with a non-zero price.
4. Timestamps come in mixed units (ns vs ms). Convert explicitly: `updated / 1e9` gives epoch seconds.

### Python (official client)

```python
import os
from massive import RESTClient
from massive.exceptions import BadResponse

client = RESTClient(api_key=os.environ["MASSIVE_API_KEY"], retries=0)

snaps = client.get_snapshot_all("stocks", tickers=["AAPL", "MSFT", "NVDA"])  # list[TickerSnapshot]
for s in snaps:
    # The client maps the camelCase JSON to snake_case attributes:
    # s.ticker, s.day, s.min, s.prev_day, s.last_trade, s.last_quote,
    # s.todays_change, s.todays_change_percent, s.updated
    price = (
        (s.last_trade.price if s.last_trade else None)
        or (s.min.close if s.min else None)
        or (s.day.close if s.day else None)
        or (s.prev_day.close if s.prev_day else None)
    )
    prev_close = s.prev_day.close if s.prev_day else None
    ts = s.updated / 1e9 if s.updated else None
    print(s.ticker, price, prev_close, ts)
```

### Python (raw HTTP, no client)

This is useful in tests and when you want the raw JSON. It needs only the standard library.

```python
import json, os, urllib.request

def fetch_snapshot(tickers: list[str]) -> dict:
    url = ("https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers"
           f"?tickers={','.join(tickers)}")
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {os.environ['MASSIVE_API_KEY']}"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)
```

---

## 6. Daily Market Summary — grouped daily (end-of-day, all tickers, free tier)

```
GET https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/2026-12-04?adjusted=true
```

This returns **one bar per US stock** for the given trading date in a single call. It is the only
efficient multi-ticker endpoint on the Basic plan.

```json
{
  "adjusted": true,
  "queryCount": 3,
  "resultsCount": 3,
  "status": "OK",
  "results": [
    {"T": "KIMpL", "o": 26.07, "h": 26.25, "l": 25.91, "c": 25.9102, "v": 4369,   "vw": 26.0407, "n": 74,   "t": 1602705600000},
    {"T": "VSAT",  "o": 34.9,  "h": 35.47, "l": 34.21, "c": 34.24,   "v": 312583, "vw": 34.4736, "n": 4966, "t": 1602705600000}
  ]
}
```

| Field | Meaning |
|---|---|
| `T` | Ticker |
| `o h l c` | Open, high, low, close for the day |
| `v`, `vw`, `n` | Volume, VWAP, number of trades |
| `t` | **Millisecond** timestamp of the end of the aggregate window |

### Things to watch for

- **Weekends and holidays return `resultsCount: 0`** (no `results` key). To find the most recent session,
  walk back one day at a time.
- On Basic, **today's bar is not available until after the close** ("End-of-day" recency). Start the
  walk-back from *yesterday* in US/Eastern time, not from today.
- The response is large (~10,000+ rows, a few MB). Filter it to the tickers you need straight away. Keep
  a `{ticker: close}` map so that validating a newly added ticker costs no extra request.
- To get a daily change you need **two** sessions: the latest close and the close before it. That
  takes at least two calls, and more across a weekend or holiday.

### Python

```python
from datetime import date, timedelta
from zoneinfo import ZoneInfo
from datetime import datetime

def latest_sessions(client, how_many: int = 2, max_lookback: int = 10) -> list[tuple[date, dict[str, float]]]:
    """Return [(session_date, {ticker: close}), ...], newest first, for the last `how_many` sessions."""
    day = datetime.now(ZoneInfo("America/New_York")).date() - timedelta(days=1)
    sessions = []
    for _ in range(max_lookback):
        aggs = client.get_grouped_daily_aggs(day.isoformat(), adjusted=True)  # list[GroupedDailyAgg]
        if aggs:
            sessions.append((day, {a.ticker: a.close for a in aggs if a.close}))
            if len(sessions) == how_many:
                break
        day -= timedelta(days=1)
    return sessions

(latest_day, latest), (_, prior) = latest_sessions(client)
for t in ["AAPL", "MSFT"]:
    print(t, latest[t], "prev close", prior[t], f"{(latest[t] / prior[t] - 1) * 100:+.2f}%")
```

On Basic each of those calls counts against the 5/min budget. Space them about 12 seconds apart (see §9).

---

## 7. Single-ticker end-of-day endpoints

These work on every plan but cost **one request per ticker**. Under the 5/min free limit, 10 tickers
take 2 minutes, so FinAlly does not poll with them. Use them only for one-off lookups.

### Previous Day Bar — `GET /v2/aggs/ticker/{T}/prev`

```json
{"ticker": "AAPL", "adjusted": true, "status": "OK", "resultsCount": 1,
 "results": [{"T": "AAPL", "o": 115.55, "h": 117.59, "l": 114.13, "c": 115.97,
              "v": 131704427, "vw": 116.3058, "t": 1605042000000}]}
```

```python
prev = client.get_previous_close_agg("AAPL")   # list[PreviousCloseAgg] (result_key="results")
print(prev[0].close, prev[0].open)
```

### Daily Ticker Summary — `GET /v1/open-close/{T}/{date}`

```json
{"status": "OK", "symbol": "AAPL", "from": "2023-01-09",
 "open": 324.66, "high": 326.2, "low": 322.3, "close": 325.12,
 "preMarket": 324.5, "afterHours": 322.1, "volume": 26122646}
```

```python
oc = client.get_daily_open_close_agg("AAPL", "2023-01-09")
print(oc.open, oc.close, oc.pre_market, oc.after_hours)
```

### Custom Bars — `GET /v2/aggs/ticker/{T}/range/1/day/{from}/{to}`

`from` and `to` are inclusive. They can be dates or millisecond timestamps. Results may page through `next_url`.
From 2026-12-07, a daily bar's `t` is 9:00 PM ET on the evening *before* its date.

```python
bars = list(client.list_aggs("AAPL", 1, "day", "2026-11-01", "2026-11-30", limit=50000))
closes = [(b.timestamp, b.close) for b in bars]
```

FinAlly does not use historical bars in v1 (PLAN.md §2 rules out price history). They are documented
here for future work.

---

## 8. Unified Snapshot (v3), for completeness

```
GET /v3/snapshot?ticker.any_of=AAPL,MSFT,NVDA&limit=250
```

- At most 250 tickers. A longer list returns **HTTP 400**, so callers must batch.
- `limit` defaults to **10**. Always pass `limit=250`, or results will be cut off and spread across `next_url` pages.
- Per-result fields: `ticker`, `name`, `type`, `market_status`
  (`open | closed | early_trading | late_trading | overnight_trading`), `last_trade.price`,
  `last_minute.close`, `session.{price, open, close, previous_close, change, change_percent, volume}`.
- **Unknown tickers come back as error rows**: `{"ticker": "TSLAAPL", "error": "NOT_FOUND", "message": "Ticker not found."}`.
  The v2 endpoint drops them silently instead.

```python
for s in client.list_universal_snapshots(ticker_any_of=["AAPL", "MSFT"], limit=250):
    if s.error:
        print(s.ticker, "→", s.message)
        continue
    print(s.ticker, s.market_status, s.session.price if s.session else None)
```

---

## 9. Errors, retries and rate-limit behaviour

| Situation | HTTP | What the client does |
|---|---|---|
| No key / empty key | n/a | `massive.exceptions.AuthError` raised in the constructor |
| Bad key, or plan not entitled (e.g. snapshot on Basic) | 401 / 403 | `BadResponse(<body text>)`, where the body is JSON with `status` and `message` |
| Rate limit exceeded | 429 | Retried by urllib3 (`status_forcelist` includes 429). When retries run out it raises either `BadResponse` or urllib3's `MaxRetryError`, depending on the retry state |
| Server errors | 5xx / 499 / 413 | Same as 429 |
| Network failure / timeout | n/a | urllib3 exceptions (`MaxRetryError`, `TimeoutError`, …) |

Because several exception types can come out of one call, the polling loop catches `Exception`, logs it
and carries on. It must never let the background task die.
| Weekend/holiday date on grouped daily | 200 | Empty list |
| Unknown ticker in v2 snapshot | 200 | Silently left out |

**The default retry policy works against the free tier.** `RESTClient(retries=3)` retries a 429 after
0.0, 0.2 and 0.4 s, which spends three more of the five requests allowed per minute. Construct the
client with `retries=0` and handle back-off in the polling loop: on any failure, keep the last good
prices, log the error, and try again at the next interval. Never retry in a tight loop.

`BadResponse` only carries the body text, not the status code. **`raw=True` does not help here**: the
client checks `resp.status != 200` and raises *before* it looks at `raw`. When you need the status code
(as FinAlly does for its one-off plan probe), make that request with the standard library instead:

```python
import json, os, urllib.error, urllib.request

def probe_snapshot_access(api_key: str) -> int:
    """Return the HTTP status of a 1-ticker snapshot request (200 = entitled, 401/403 = not)."""
    req = urllib.request.Request(
        "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL",
        headers={"Authorization": f"Bearer {api_key}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status
    except urllib.error.HTTPError as e:
        return e.code   # body: e.read() → JSON with "status" / "message"
```

The exact `status`/`message` text of a "not entitled" body is not documented. Branch on the HTTP code, not on the text.

The client is **synchronous** (urllib3). Inside FastAPI, call it through `await asyncio.to_thread(...)`
so it never blocks the event loop.

---

## 10. Market hours and "nothing is moving"

- Regular session: 9:30 AM to 4:00 PM ET. Early trading from 4:00 AM, late trading until 8:00 PM, and from
  2026-12-07 a SIP **overnight** session (23/5 extended hours) that starts at 9:00 PM ET.
- Outside active trading, every poll returns the same price. That is expected (PLAN.md §6). The UI
  stays still, and the header's `market_source` explains why.
- `GET /v1/marketstatus/now` (all plans) reports `market: "open" | "closed" | "extended-hours"`. It could be
  used to slow down polling when the market is closed. That is optional and not needed for v1.

---

## 11. Quick verification script

Run this with a real key before building on any of the assumptions above. It costs 2 requests, which
is safe on Basic.

```python
# backend/scripts/check_massive.py   →   uv run python scripts/check_massive.py
import json, os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
load_dotenv(override=False)

import urllib.error, urllib.request
from massive import RESTClient

key = os.environ["MASSIVE_API_KEY"]
client = RESTClient(api_key=key, retries=0)

req = urllib.request.Request(
    "https://api.massive.com/v2/snapshot/locale/us/markets/stocks/tickers?tickers=AAPL,MSFT",
    headers={"Authorization": f"Bearer {key}"},
)
try:
    with urllib.request.urlopen(req, timeout=10) as resp:
        print("snapshot status:", resp.status)
        print(json.dumps(json.load(resp), indent=2)[:1500])
except urllib.error.HTTPError as e:
    print("snapshot status:", e.code, e.read()[:300])   # 401/403 on Basic is expected

day = (datetime.now(ZoneInfo("America/New_York")) - timedelta(days=1)).date().isoformat()
aggs = client.get_grouped_daily_aggs(day)
print(f"grouped daily {day}: {len(aggs)} rows;", [a for a in aggs if a.ticker == "AAPL"])
```

---

## Sources

- Full Market Snapshot: https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot
- Unified Snapshot: https://massive.com/docs/rest/stocks/snapshots/unified-snapshot
- Single Ticker Snapshot: https://massive.com/docs/rest/stocks/snapshots/single-ticker-snapshot
- Daily Market Summary: https://massive.com/docs/rest/stocks/aggregates/daily-market-summary
- Previous Day Bar: https://massive.com/docs/rest/stocks/aggregates/previous-day-bar
- Daily Ticker Summary: https://massive.com/docs/rest/stocks/aggregates/daily-ticker-summary
- Custom Bars: https://massive.com/docs/rest/stocks/aggregates/custom-bars
- Last Trade: https://massive.com/docs/rest/stocks/trades-quotes/last-trade
- Stocks overview: https://massive.com/docs/rest/stocks/overview
- Request limits: https://massive.com/knowledge-base/article/what-is-the-request-limit-for-massives-restful-apis
- Snapshot ticker limit: https://massive.com/knowledge-base/article/what-is-the-max-number-of-tickers-i-can-pass-through-polygons-snapshot
- Python client: https://github.com/massive-com/client-python (source of `rest/snapshot.py`, `rest/aggs.py`, `rest/base.py`, `rest/models/*.py`)
