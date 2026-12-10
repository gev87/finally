import asyncio
import math

import pytest

from app.market import InvalidTickerError, PriceCache, PriceUpdate, TickerError, normalize_ticker

SSE_KEYS = {"ticker", "price", "previous_price", "open_price", "timestamp", "change",
            "change_percent", "change_from_open_percent", "direction"}


# ---- normalize_ticker --------------------------------------------------------------------------
@pytest.mark.parametrize("raw,expected", [("aapl", "AAPL"), ("  msft ", "MSFT"), ("V", "V"),
                                          ("GoOgL", "GOOGL"), ("pypl\n", "PYPL")])
def test_normalize_ticker_accepts(raw, expected):
    assert normalize_ticker(raw) == expected


@pytest.mark.parametrize("raw", ["", "   ", "BRK.B", "AB1", "TOOLONG", "ABCDEF", "A B", "$AAPL",
                                 None, 123, ["AAPL"]])
def test_normalize_ticker_rejects(raw):
    with pytest.raises(InvalidTickerError):
        normalize_ticker(raw)


def test_invalid_ticker_is_ticker_error_and_value_error():
    with pytest.raises(TickerError):
        normalize_ticker("bad!")
    assert issubclass(InvalidTickerError, ValueError)


# ---- PriceUpdate -------------------------------------------------------------------------------
def test_to_dict_matches_plan_contract():
    d = PriceUpdate("AAPL", 190.52, 190.48, 190.00, 1758800591.2345).to_dict()
    assert set(d) == SSE_KEYS
    assert d == {"ticker": "AAPL", "price": 190.52, "previous_price": 190.48, "open_price": 190.0,
                 "timestamp": 1758800591.234, "change": 0.04, "change_percent": 0.021,
                 "change_from_open_percent": 0.2737, "direction": "up"}


def test_direction_and_change():
    assert PriceUpdate("X", 10, 11, 10, 0).direction == "down"
    assert PriceUpdate("X", 10, 10, 10, 0).direction == "flat"
    down = PriceUpdate("X", 99.0, 100.0, 50.0, 0)
    assert down.change == -1.0 and down.change_percent == -1.0 and down.change_from_open_percent == 98.0


def test_zero_baselines_do_not_divide_by_zero():
    u = PriceUpdate("X", 10.0, 0.0, 0.0, 0)
    assert u.change_percent == 0.0 and u.change_from_open_percent == 0.0


def test_price_update_is_immutable():
    u = PriceUpdate("X", 1, 1, 1, 0)
    with pytest.raises(AttributeError):
        u.price = 2  # type: ignore[misc]


# ---- PriceCache --------------------------------------------------------------------------------
def test_first_update_is_flat_and_sets_baseline():
    cache = PriceCache()
    u = cache.update("AAPL", 190.004)
    assert (u.price, u.previous_price, u.open_price, u.direction) == (190.0, 190.0, 190.0, "flat")
    assert cache.version == 1 and len(cache) == 1 and "AAPL" in cache


def test_subsequent_update_tracks_previous_and_open():
    cache = PriceCache()
    cache.update("AAPL", 190)
    u = cache.update("AAPL", 191)
    assert u.previous_price == 190.0 and u.direction == "up" and u.open_price == 190.0
    assert u.change_from_open_percent == 0.5263
    assert cache.get_price("AAPL") == 191.0


def test_explicit_open_price_overrides_baseline():
    cache = PriceCache()
    cache.update("MSFT", 421.3, open_price=418.0, timestamp=1765000000.0)
    u = cache.get("MSFT")
    assert u.open_price == 418.0 and u.timestamp == 1765000000.0
    cache.update("MSFT", 422.0, open_price=420.0)          # rolls (Massive: new previous close)
    assert cache.get("MSFT").open_price == 420.0
    cache.update("MSFT", 423.0)                           # None keeps the last baseline
    assert cache.get("MSFT").open_price == 420.0


def test_remove_keeps_open_baseline_and_bumps_version_only_when_effective():
    cache = PriceCache()
    cache.update("AAPL", 190)
    cache.update("AAPL", 200)
    v = cache.version
    cache.remove("AAPL")
    assert cache.version == v + 1 and "AAPL" not in cache and cache.get("AAPL") is None
    cache.remove("AAPL")                                  # no-op: no version bump
    cache.remove("NOPE")
    assert cache.version == v + 1
    u = cache.update("AAPL", 205)
    assert u.open_price == 190.0 and u.previous_price == 205.0


@pytest.mark.parametrize("bad", [0, -1, math.nan, math.inf, -math.inf])
def test_refuses_bad_prices(bad):
    cache = PriceCache()
    with pytest.raises(ValueError):
        cache.update("AAPL", bad)
    assert len(cache) == 0 and cache.version == 0


def test_get_all_and_snapshot_are_copies():
    cache = PriceCache()
    cache.update("AAPL", 190)
    cache.update("MSFT", 420)
    all_ = cache.get_all()
    version, snap = cache.snapshot()
    cache.update("NVDA", 130)
    assert set(all_) == set(snap) == {"AAPL", "MSFT"} and version == 2
    assert cache.get_price("NOPE") is None


async def test_wait_for_price_returns_once_price_arrives():
    cache = PriceCache()

    async def later():
        await asyncio.sleep(0.03)
        cache.update("PYPL", 50)

    asyncio.get_running_loop().create_task(later())
    upd = await asyncio.wait_for(cache.wait_for_price("PYPL", poll=0.005), 1)
    assert upd.price == 50.0


async def test_wait_for_price_has_no_timeout_of_its_own():
    cache = PriceCache()
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await cache.wait_for_price("NEVER", poll=0.005)
