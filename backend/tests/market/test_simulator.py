import asyncio
import math
import os
import subprocess
import sys
from pathlib import Path

import numpy as np
import pytest

from app.market import DEFAULT_TICKERS, PriceCache
from app.market.seed_prices import (HASH_PRICE_MAX, HASH_PRICE_MIN, SECTOR_LOADINGS, SEED_PARAMS,
                                    params_for, hash_price)
from app.market.simulator import (EVENT_MAX, EVENT_MIN, TICK_SECONDS, TIME_SCALE,
                                  TRADING_SECONDS_PER_YEAR, GBMSimulator, SimulatorDataSource)
from tests.conftest import until

BACKEND = Path(__file__).resolve().parents[2]


def _log_returns(sim: GBMSimulator, steps: int) -> np.ndarray:
    """(steps, n_tickers) array of per-tick log returns."""
    prev = np.array(list(sim.prices().values()))
    out = np.empty((steps, len(prev)))
    for k in range(steps):
        cur = np.array(list(sim.step().values()))
        out[k] = np.log(cur / prev)
        prev = cur
    return out


# ---- seeds & parameters ------------------------------------------------------------------------
def test_default_tickers_match_plan_seed_watchlist():
    assert DEFAULT_TICKERS == ("AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "NVDA", "META", "JPM", "V",
                               "NFLX")


def test_every_default_starts_at_its_seed():
    sim = GBMSimulator(DEFAULT_TICKERS)
    assert sim.price("AAPL") == 190.00
    for t in DEFAULT_TICKERS:
        assert sim.price(t) == SEED_PARAMS[t].price


def test_loadings_are_valid():
    for a, b in SECTOR_LOADINGS.values():
        assert a**2 + b**2 < 1
    for p in SEED_PARAMS.values():
        assert p.sector in SECTOR_LOADINGS and p.price > 0 and p.volatility > 0


def test_unknown_ticker_gets_default_params_and_hash_price():
    p = params_for("PYPL")
    assert p.sector is None and p.price == hash_price("PYPL") == 265.84   # E2E relies on this


def test_hash_price_range_and_distinct():
    prices = {t: hash_price(t) for t in ["PYPL", "PYPM", "UBER", "A", "ZZZZZ", "COIN", "SHOP"]}
    assert all(HASH_PRICE_MIN <= p < HASH_PRICE_MAX for p in prices.values())
    assert len(set(prices.values())) == len(prices)
    assert hash_price("PYPL") == hash_price("PYPL")


def test_hash_price_stable_across_processes():
    p = hash_price("PYPL")
    out = subprocess.run(
        [sys.executable, "-c",
         "from app.market.seed_prices import hash_price; print(hash_price('PYPL'))"],
        env={**os.environ, "PYTHONHASHSEED": "123"}, cwd=BACKEND,
        capture_output=True, text=True, check=True)
    assert float(out.stdout) == p


# ---- the model ---------------------------------------------------------------------------------
def test_dt_and_per_tick_noise_match_design():
    sim = GBMSimulator(["AAPL"])
    assert sim.dt == pytest.approx(TICK_SECONDS * TIME_SCALE / TRADING_SECONDS_PER_YEAR)
    assert 0.25 * math.sqrt(sim.dt) == pytest.approx(0.001, rel=0.05)   # "~0.1% per tick"


def test_prices_stay_positive_and_finite_under_extreme_volatility():
    sim = GBMSimulator(DEFAULT_TICKERS + ("PYPL",), seed=1, time_scale=10_000)
    for _ in range(100_000 // 10):
        prices = sim.step()
    for _ in range(10):
        arr = np.array(list(sim.step().values()))
        assert np.all(arr > 0) and np.all(np.isfinite(arr))
    assert all(p > 0 for p in prices.values())


def test_gbm_moments():
    sim = GBMSimulator(["TSLA"], seed=7, event_prob=0)
    r = _log_returns(sim, 50_000)[:, 0]
    p = SEED_PARAMS["TSLA"]
    exp_mean = (p.drift - 0.5 * p.volatility**2) * sim.dt
    exp_std = p.volatility * math.sqrt(sim.dt)
    assert r.std() == pytest.approx(exp_std, rel=0.02)
    se = exp_std / math.sqrt(len(r))
    assert abs(r.mean() - exp_mean) < 4 * se


def test_ito_correction_keeps_expected_price_growing_at_mu():
    # Big dt so the drift dominates: E[log return] = (mu - sigma^2/2) dt, strictly below mu*dt.
    sim = GBMSimulator(["TSLA"], seed=11, event_prob=0, time_scale=1e6)
    r = _log_returns(sim, 50_000)[:, 0]
    p = SEED_PARAMS["TSLA"]
    se = p.volatility * math.sqrt(sim.dt) / math.sqrt(len(r))
    assert abs(r.mean() - (p.drift - 0.5 * p.volatility**2) * sim.dt) < 4 * se
    assert abs(r.mean() - p.drift * sim.dt) > 10 * se


def test_correlations():
    names = ["AAPL", "MSFT", "JPM", "V", "PYPL", "TSLA"]
    sim = GBMSimulator(names, seed=3, event_prob=0)
    c = np.corrcoef(_log_returns(sim, 50_000).T)
    i = names.index
    assert c[i("AAPL"), i("MSFT")] == pytest.approx(0.61, abs=0.03)
    assert c[i("AAPL"), i("JPM")] == pytest.approx(0.25, abs=0.03)
    assert c[i("JPM"), i("V")] == pytest.approx(0.50, abs=0.03)
    assert c[i("AAPL"), i("PYPL")] == pytest.approx(0.25, abs=0.03)
    assert c[i("TSLA"), i("AAPL")] == pytest.approx(0.20, abs=0.03)


def test_events_are_two_to_five_percent():
    # sigma ~ 0 and every tick an event: exp(log1p(m)) - 1 == m, so |move| is the jump size
    sim = GBMSimulator(["AAPL", "JPM", "PYPL"], seed=5, event_prob=1.0, time_scale=1e-9)
    r = _log_returns(sim, 2_000)
    moves = np.abs(np.expm1(r)).ravel()
    assert moves.min() >= EVENT_MIN - 1e-6 and moves.max() <= EVENT_MAX + 1e-6
    assert (r > 0).any() and (r < 0).any()               # both directions occur


def test_event_rate():
    sim = GBMSimulator(DEFAULT_TICKERS, seed=9)
    r = _log_returns(sim, 20_000)                       # 200k ticker-ticks, expect ~100 events
    count = int((np.abs(r) > 0.015).sum())              # noise is <= ~0.25%/tick; jumps >= 2%
    assert 60 <= count <= 140


def test_determinism_with_seed():
    def path(seed):
        sim = GBMSimulator(["AAPL", "TSLA"], seed=seed)
        out = [sim.step() for _ in range(50)]
        sim.add("PYPL")
        sim.remove("AAPL")
        out += [sim.step() for _ in range(50)]
        return out

    assert path(42) == path(42)
    assert path(42) != path(43)


def test_dynamic_ticker_set():
    sim = GBMSimulator(["AAPL"], seed=0)
    assert sim.step() and sim.add("AAPL") == sim.price("AAPL")      # idempotent
    assert sim.tickers == ["AAPL"]
    for _ in range(20):
        sim.step()
    last = sim.price("AAPL")
    sim.remove("AAPL")
    assert "AAPL" not in sim and sim.step() == {}                    # empty set -> {}
    sim.remove("AAPL")                                               # unknown: no-op
    sim.remove("NOPE")
    assert sim.add("AAPL") == last                                   # resumes, not reseeded
    assert sim.add("PYPL") == hash_price("PYPL")
    assert set(sim.step()) == {"AAPL", "PYPL"}


# ---- SimulatorDataSource -----------------------------------------------------------------------
async def test_source_seeds_cache_before_start_returns():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=60)
    await src.start(DEFAULT_TICKERS)
    try:
        assert len(cache) == 10 and cache.get_price("AAPL") == 190.0
        assert src.name == "simulator" and src.get_tickers() == set(DEFAULT_TICKERS)
    finally:
        await src.stop()


async def test_source_ticks_into_cache():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=0.01, seed=1)
    await src.start(["AAPL", "MSFT"])
    v0 = cache.version
    await until(lambda: cache.version >= v0 + 6)
    await src.stop()
    u = cache.get("AAPL")
    assert u.open_price == 190.0 and u.timestamp > 0


async def test_source_add_remove():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=60)
    await src.start(["AAPL"])
    await src.add_ticker("PYPL")                       # price available with no wait
    assert cache.get_price("PYPL") == 265.84
    v = cache.version
    await src.add_ticker("PYPL")                       # idempotent: no extra write
    assert cache.version == v
    await src.remove_ticker("PYPL")
    assert "PYPL" not in cache and "PYPL" not in src.get_tickers()
    await src.remove_ticker("PYPL")                    # idempotent
    tickers = src.get_tickers()
    tickers.add("X")
    assert "X" not in src.get_tickers()                # a copy
    await src.stop()


async def test_source_stop_is_idempotent_and_halts_ticks():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=0.01)
    await src.start(["AAPL"])
    await src.stop()
    await src.stop()
    v = cache.version
    await asyncio.sleep(0.05)
    assert cache.version == v


async def test_bad_tick_does_not_kill_feed(monkeypatch):
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=0.01)
    await src.start(["AAPL"])
    real_step, calls = src._sim.step, []

    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("boom")
        return real_step()

    monkeypatch.setattr(src._sim, "step", flaky)
    v = cache.version
    await until(lambda: cache.version > v)
    assert len(calls) >= 2
    await src.stop()
