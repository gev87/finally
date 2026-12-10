"""One behaviour-contract suite, run against both MarketDataSource implementations."""
import pytest

from app.market import MarketDataSource, PriceCache
from app.market.simulator import SimulatorDataSource
from tests.conftest import until
from tests.market.fakes import FakeClient, make

PRICES = {"AAPL": (190.0, 189.0), "MSFT": (420.0, 419.0), "PYPL": (60.0, 59.0)}


def _simulator():
    cache = PriceCache()
    return cache, SimulatorDataSource(cache, tick_seconds=0.01, seed=1)


def _massive():
    return make(FakeClient(PRICES))


@pytest.fixture(params=[_simulator, _massive], ids=["simulator", "massive"])
def source(request):
    return request.param()


async def test_is_a_market_data_source(source):
    _, src = source
    assert isinstance(src, MarketDataSource) and src.name in {"simulator", "massive"}


async def test_start_fills_cache(source):
    cache, src = source
    await src.start(["AAPL", "MSFT"])
    await until(lambda: len(cache) == 2)
    assert src.get_tickers() == {"AAPL", "MSFT"}
    assert all(u.price > 0 for u in cache.get_all().values())
    await src.stop()


async def test_add_remove_idempotent(source):
    cache, src = source
    await src.start(["AAPL"])
    await src.add_ticker("PYPL")
    assert "PYPL" in cache                        # price in cache on normal return
    await src.add_ticker("PYPL")
    assert src.get_tickers() >= {"AAPL", "PYPL"}
    await src.remove_ticker("PYPL")
    await src.remove_ticker("PYPL")
    await src.remove_ticker("NEVER")
    assert "PYPL" not in src.get_tickers()
    await until(lambda: "PYPL" not in cache)
    await src.stop()


async def test_get_tickers_is_a_copy(source):
    _, src = source
    await src.start(["AAPL"])
    src.get_tickers().add("HACK")
    assert "HACK" not in src.get_tickers()
    await src.stop()


async def test_stop_idempotent(source):
    _, src = source
    await src.start(["AAPL"])
    await src.stop()
    await src.stop()
