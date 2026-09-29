# Review: Changes Since Last Commit

## Findings

### P1 - Stop hook can run the reviewer twice and rewrite the repo on every assistant stop

`.claude/settings.json:7` adds a global `Stop` hook that runs `codex exec "Review changes since last commit and write results to a file named planning/REVIEW.md"`. The untracked plugin contains the same hook in `independent-reviewer/hooks/hooks.json:2`, and `.claude/settings.local.json:2` enables that plugin locally. With both routes present, one Claude stop can launch duplicate reviewer processes that race to write `planning/REVIEW.md`; even with only the direct hook, every ordinary assistant response now mutates the working tree by refreshing the review file. Keep only one hook path, and add a guard so it does not run for irrelevant stops or for changes caused only by the review output itself.

### P2 - The plan requires SSE heartbeats that the completed stream does not emit

`planning/PLAN.md:230`, `planning/PLAN.md:355`, and the decision log at `planning/PLAN.md:765` say the stream emits a `: ping` comment every 15 seconds, and even say this matches the built code. The actual stream in `backend/app/market/stream.py:61` through `backend/app/market/stream.py:85` only yields the initial `retry:` directive and `data:` events when the cache version changes. Agents or E2E tests following the new contract may assert heartbeat behavior that is not implemented. Either add the heartbeat to the market stream now, or mark it as pending instead of complete.

### P2 - Market data is marked complete while new required market-data work is still open

The README status says the market data layer is complete at `README.md:7`, and the build order treats market data as done at `planning/PLAN.md:743`. But the new API contract requires `open_price` and `change_from_open_percent` in SSE payloads at `planning/PLAN.md:348`, while `PriceUpdate.to_dict()` currently returns only ticker, price, previous price, timestamp, change, change_percent, and direction in `backend/app/market/models.py:39` through `backend/app/market/models.py:49`. The plan itself acknowledges this unfinished work at `planning/PLAN.md:801`, and also leaves deterministic unknown-ticker pricing open at `planning/PLAN.md:808`. Reopen market data as step 1, or remove those fields from the contract until they are implemented.

### P2 - README quick-start commands point to files and directories that do not exist yet

The README presents `docker build -t finally .` and `docker run ...` as quick start commands at `README.md:31` through `README.md:35`, but there is no `Dockerfile` in the current tree. The development section then tells users to run `uvicorn app.main:app` and `cd frontend && npm run dev` at `README.md:49` through `README.md:55`, but there is no `backend/app/main.py` and no `frontend/` directory. It also references Playwright tests in `test/` at `README.md:57`, while that directory does not exist. The status note helps, but users will still copy the executable blocks and hit immediate failures. Move these commands under a clearly labeled "planned" section, or replace the quick start with only commands that work today.

### P3 - The portfolio trade example has inconsistent numbers

The API contract's `POST /api/portfolio/trade` example buys 10 AAPL at `192.35` in `planning/PLAN.md:380` through `planning/PLAN.md:388`. For a first buy, the returned `position.avg_cost` should match the fill price, but the example shows `190.10`; the cash balance of `8076.50` is based on `192.35`, not `190.10`. Because section 8 is the integration contract, these sample values may be copied into tests or frontend fixtures. Make the example internally consistent, likely with `avg_cost: 192.35` for this first purchase.

## Verification

I reviewed tracked diffs against `HEAD` plus the untracked Claude/plugin files. I did not run the backend test suite because the changed surface is documentation and local automation config, not application code.
