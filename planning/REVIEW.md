# Review of changes since the last commit

Reviewed on 2026-12-09 against `199c3fd` (`project cleanup`).

## Scope and result

There are no staged or unstaged changes to tracked files relative to `HEAD`. The substantive additions are the untracked `planning/MARKET_INTERFACE.md`, `planning/MARKET_SIMULATOR.md`, and `planning/MASSIVE_API.md`. This review checks their proposed code and consistency with the committed `planning/PLAN.md`. The other untracked files are local settings and empty configuration placeholders; they produced no actionable findings. This file is the review output.

Five findings need attention before implementing the design: one high priority and four medium priority. These concern proposed code in documentation, not an implemented application. All five findings in the existing report were independently rechecked in this review and remain reproducible. No additional actionable findings were established.

## Findings

### 1. [P1] Retry plan detection after an inconclusive startup probe

**Location:** `planning/MARKET_INTERFACE.md:564-568` and `689-693`.

If a valid Basic key encounters a network failure during the startup probe, `_probe()` returns `None` and the source permanently selects snapshot mode. Once connectivity recovers, snapshot requests fail for that key, but `_run()` only logs those failures and repeats them; it never probes again or selects EOD mode. The cache remains empty until the process restarts. Basic's lack of snapshot access is confirmed by the [official Full Market Snapshot documentation](https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot).

Treat an inconclusive probe as an unresolved mode and retry detection with bounded backoff, or reclassify access when a later response establishes that snapshots are unavailable. Preserve cached prices during recovery.

**Validation:** Executed the documented source with `_probe()` returning `None` and a fake client rejecting snapshot requests. After three failed polls, the probe had run once, mode remained `snapshot`, and the cache was empty.

### 2. [P2] Include initial quote retrieval in the two-second deadline

**Location:** `planning/MARKET_INTERFACE.md:422-424`.

The trade path awaits `source.add_ticker()` before starting `wait_for_price(timeout=2.0)`. In snapshot mode, `add_ticker()` itself awaits an upstream request. That request can exceed two seconds and still produce a successful fill, because the subsequent cache wait returns immediately. This violates PLAN.md's bounded wait for a first price and lets the upstream client's timeout determine trade latency.

Use one deadline around ticker registration and waiting for the quote. Map expiry to the specified trade rejection and reconcile temporary tracking on failure.

**Validation:** A fake snapshot client delayed its response by 2.2 seconds. The documented sequence returned a successful quote after 2.203 seconds despite the two-second contract.

### 3. [P2] Reconcile temporary tracking after rejected trades

**Location:** `planning/MARKET_INTERFACE.md:423-427`; reconciliation contract at `389-391`.

A trade for a previously untracked ticker adds it to the source before validating cash or holdings. The design calls `sync_tracking()` after successful trades only. If a buy fails for insufficient cash, or a sell fails because no position exists, the ticker remains in the source and cache despite belonging to neither the watchlist nor open positions. Repeated rejected trades grow the polling set and SSE payload, violating PLAN.md's tracked-set rule.

Reconcile against committed watchlist and position state on failure as well as success, including quote timeouts and database failures. Use the shared reconciliation function rather than unconditionally removing the symbol, since another request may now need it.

**Validation:** Registered `PYPL` using the documented source, obtained its quote, then simulated an insufficient-cash validation failure without committing any state. `PYPL` remained tracked and cached. This verifies the source behavior; the missing service cleanup is established by the documented failure path, since no endpoint implementation exists.

### 4. [P2] Separate EOD failure retries from the normal refresh cadence

**Location:** `planning/MARKET_INTERFACE.md:617-619`.

The EOD loop sleeps for 30 minutes after every refresh attempt, including a transient error on the very first request. A brief startup outage therefore leaves the cache empty and trading unavailable for half an hour even if connectivity recovers immediately. An error fetching the second initial session also discards the first session's locally collected results before this delay. This exceeds the approximately one-minute warmup described in the design.

Keep the 30-minute interval for successful refreshes, but retry transient failures with bounded backoff that respects the request budget. Preserve usable data and consider retaining successfully fetched sessions during initial loading.

**Validation:** Ran `_run()` with an EOD refresh that raises a transient error and a sleep recorder. The next requested delay was 1,800 seconds while the cache remained empty.

### 5. [P2] Prevent late snapshot responses from overwriting newer quotes

**Location:** `planning/MARKET_INTERFACE.md:594-601` and `632-641`.

Two overlapping calls to `add_ticker()` for the same untracked symbol both pass the initial membership check and start independent requests. If the second request returns a newer quote first, the first request can subsequently overwrite it with an older quote: `_write_snapshots()` checks membership and price equality but never compares timestamps. Concurrent manual and chat watchlist additions can trigger this, leaving valuation and trade fills using the older price until another poll succeeds. An in-flight poll can similarly overwrite a newer quote after a symbol is removed and re-added.

Coalesce concurrent registrations for a symbol and reject observations older than the cached observation. Define how responses without an upstream timestamp are ordered so the fallback timestamp does not conceal stale data.

**Validation:** Executed two concurrent `add_ticker('PYPL')` calls with a controlled fake client. The second completed first and cached price 110 at timestamp 2. Releasing the first response changed the cache back to price 100 at timestamp 1.

## Validation and limits

- Read all three substantive additions and compared the relevant market-data, tracking, and trade contracts with `planning/PLAN.md`.
- Executed focused reproductions with Python 3.12.10 using code blocks extracted from `MARKET_INTERFACE.md`. Assertions confirmed the unretried probe, exceeded deadline, retained ticker, 1,800-second retry delay, and timestamp regression. The harness removed relative and SDK imports, injected fake clients, and substituted UTC for Eastern time. These checks do not validate timezone behavior, real SDK integration, database transactions, or HTTP endpoints. Finding 3 combines a source-level reproduction with static review of the incomplete service example.
- Rechecked the official [Full Market Snapshot](https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot) and [Daily Market Summary](https://massive.com/docs/rest/stocks/aggregates/daily-market-summary) documentation: snapshots exclude Basic, while grouped daily data includes Basic with end-of-day recency. No authenticated API calls were made and no credentials were read or used. SDK internals were not revalidated in this review.
- No application suite could be run: `backend/` and `frontend/` are empty in this checkout, and there are no application dependency manifests or tests. The simulator examples were reviewed statically, not executed.
- Only this review file was changed. No implementation fixes were made.
