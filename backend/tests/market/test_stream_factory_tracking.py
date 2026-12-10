import asyncio
import json

import pytest
import httpx

from app.market import (DEFAULT_TICKERS, MarketDataError, PriceCache, UnknownTickerError,
                        create_market_data_source, create_stream_router)
from app.market.massive_source import MassiveDataSource
from app.market.simulator import SimulatorDataSource
from app.market.stream import price_events
from app.services.tracking import TickerTracking
from tests.conftest import until
from tests.market.fakes import FakeClient, make


# ================================================================ factory
@pytest.mark.parametrize("value", [None, "", "   ", "\t\n"])
def test_factory_simulator_when_key_blank(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("MASSIVE_API_KEY", raising=False)
    else:
        monkeypatch.setenv("MASSIVE_API_KEY", value)
    src = create_market_data_source(PriceCache())
    assert isinstance(src, SimulatorDataSource) and src.name == "simulator"


async def test_factory_massive_when_key_set(monkeypatch):
    monkeypatch.setenv("MASSIVE_API_KEY", " real-key ")
    src = create_market_data_source(PriceCache(), poll_interval=2.0)
    assert isinstance(src, MassiveDataSource) and src.name == "massive"
    assert src._client._http.headers["Authorization"] == "Bearer real-key"   # stripped
    await src.stop()                                     # never started: no network


def test_factory_explicit_key_overrides_env(monkeypatch):
    monkeypatch.setenv("MASSIVE_API_KEY", "env-key")
    assert isinstance(create_market_data_source(PriceCache(), api_key=""), SimulatorDataSource)


# ================================================================ SSE
async def test_stream_frames():
    cache = PriceCache()
    cache.update("AAPL", 190)
    connected = True

    async def disconnected():
        return not connected

    gen = price_events(cache, disconnected, poll=0.01, ping=0.05)
    assert await anext(gen) == "retry: 1000\n\n"
    frame = await anext(gen)
    assert frame.startswith("data: ") and frame.endswith("\n\n") and "\n" not in frame[:-2]
    payload = json.loads(frame[6:])
    assert payload["AAPL"]["price"] == 190.0 and payload["AAPL"]["direction"] == "flat"
    assert await anext(gen) == ": ping\n\n"            # nothing changed -> heartbeat only
    cache.update("MSFT", 420)
    assert set(json.loads((await anext(gen))[6:])) == {"AAPL", "MSFT"}
    cache.remove("AAPL")
    assert set(json.loads((await anext(gen))[6:])) == {"MSFT"}
    connected = False
    with pytest.raises(StopAsyncIteration):
        await anext(gen)


async def test_stream_emits_only_on_version_change():
    cache = PriceCache()
    cache.update("AAPL", 190)

    async def never():
        return False

    gen = price_events(cache, never, poll=0.005, ping=3600)
    await anext(gen)
    await anext(gen)
    nxt = asyncio.ensure_future(anext(gen))
    await asyncio.sleep(0.05)
    assert not nxt.done()                              # no change -> no event, no ping yet
    cache.update("AAPL", 191)
    frame = await asyncio.wait_for(nxt, 1)
    assert json.loads(frame[6:])["AAPL"]["previous_price"] == 190.0
    await gen.aclose()


async def test_stream_endpoint_over_asgi():
    """Drive GET /api/stream/prices at the ASGI level: headers, first frames, clean disconnect."""
    from fastapi import FastAPI

    cache = PriceCache()
    cache.update("AAPL", 190)
    app = FastAPI()
    app.include_router(create_stream_router(lambda: cache))

    sent, enough = [], asyncio.Event()
    first = True

    async def receive():
        nonlocal first
        if first:
            first = False
            return {"type": "http.request", "body": b"", "more_body": False}
        await enough.wait()
        return {"type": "http.disconnect"}

    async def send(msg):
        sent.append(msg)
        if sum(m["type"] == "http.response.body" and bool(m.get("body")) for m in sent) >= 2:
            enough.set()

    scope = {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET",
             "scheme": "http", "path": "/api/stream/prices", "raw_path": b"/api/stream/prices",
             "root_path": "", "query_string": b"", "headers": [], "client": ("t", 1),
             "server": ("t", 80)}
    await asyncio.wait_for(app(scope, receive, send), 5)
    start = sent[0]
    assert start["type"] == "http.response.start" and start["status"] == 200
    headers = {k.decode(): v.decode() for k, v in start["headers"]}
    assert headers["content-type"].startswith("text/event-stream")
    assert headers["cache-control"] == "no-cache" and headers["x-accel-buffering"] == "no"
    body = b"".join(m.get("body", b"") for m in sent[1:]).decode()
    assert body.startswith("retry: 1000\n\ndata: {")
    assert json.loads(body.split("data: ", 1)[1].split("\n", 1)[0])["AAPL"]["price"] == 190.0


async def test_app_health_reports_simulator(monkeypatch):
    monkeypatch.setenv("MASSIVE_API_KEY", "")
    from app.main import app, lifespan

    async with lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            r = await client.get("/api/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "market_source": "simulator",
                        "tickers_cached": 10, "db": "ok"}


# ================================================================ tracking rule
class Store:
    def __init__(self, watch=(), pos=()):
        self.watch, self.pos = set(watch), set(pos)

    async def is_watched(self, t):
        return t in self.watch

    async def has_position(self, t):
        return t in self.pos


class SlowSource(SimulatorDataSource):
    """add_ticker blocks well past the trade deadline, like a slow upstream lookup."""

    async def add_ticker(self, ticker):
        await asyncio.sleep(5)
        await super().add_ticker(ticker)


class RaisingSource(SimulatorDataSource):
    def __init__(self, cache, exc):
        super().__init__(cache, tick_seconds=60)
        self.exc = exc

    async def add_ticker(self, ticker):
        raise self.exc


async def test_review3_rejected_trade_does_not_leak_tracking():
    cache, store = PriceCache(), Store()
    src = SimulatorDataSource(cache, tick_seconds=60)
    await src.start([])
    tracking = TickerTracking(src, cache, store)
    try:
        quote = await tracking.quote_for_trade("PYPL")
        assert quote and quote.price == 265.84
        raise ValueError("Insufficient cash")      # validation fails, nothing committed
    except ValueError:
        pass
    finally:
        await tracking.sync("PYPL")
    assert "PYPL" not in src.get_tickers() and "PYPL" not in cache
    store.pos.add("PYPL")                           # a committed buy keeps it tracked
    await tracking.sync("PYPL")
    assert "PYPL" in src.get_tickers()
    await src.stop()


async def test_review2_deadline_covers_registration():
    cache = PriceCache()
    src = SlowSource(cache, tick_seconds=60)
    tracking = TickerTracking(src, cache, Store())
    loop = asyncio.get_running_loop()
    t0 = loop.time()
    assert await tracking.quote_for_trade("PYPL", timeout=0.2) is None
    assert loop.time() - t0 < 0.4


async def test_review2_deadline_with_massive_lookup():
    client = FakeClient({"PYPL": (60.0, 59.0)})
    client.gate = asyncio.Event()                  # upstream never answers in time
    cache, src = make(client)
    src.mode = "snapshot"
    tracking = TickerTracking(src, cache, Store())
    assert await tracking.quote_for_trade("PYPL", timeout=0.1) is None
    client.gate.set()
    await until(lambda: not src._pending)
    await tracking.sync("PYPL")                    # not watched, no position -> dropped
    assert "PYPL" not in src.get_tickers() and "PYPL" not in cache


async def test_quote_for_trade_tracked_ticker_is_immediate():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=60)
    await src.start(["AAPL"])
    q = await TickerTracking(src, cache, Store(watch={"AAPL"})).quote_for_trade("AAPL")
    assert q.price == 190.0
    await src.stop()


async def test_quote_for_trade_propagates_unknown_ticker():
    cache = PriceCache()
    tracking = TickerTracking(RaisingSource(cache, UnknownTickerError("nope")), cache, Store())
    with pytest.raises(UnknownTickerError):
        await tracking.quote_for_trade("ZZZZ")


async def test_watchlist_remove_keeps_held_ticker_tracked():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=60)
    await src.start(["AAPL"])
    store = Store(watch={"AAPL"}, pos={"AAPL"})
    tracking = TickerTracking(src, cache, store)
    store.watch.discard("AAPL")                    # DELETE /api/watchlist/AAPL
    await tracking.sync("AAPL")
    assert "AAPL" in src.get_tickers()             # still held -> still priced (PLAN §6)
    store.pos.discard("AAPL")                      # position closed
    await tracking.sync("AAPL")
    assert "AAPL" not in src.get_tickers() and "AAPL" not in cache
    await src.stop()


@pytest.mark.parametrize("exc", [UnknownTickerError("x"), MarketDataError("down")])
async def test_sync_swallows_market_errors(exc):
    cache = PriceCache()
    tracking = TickerTracking(RaisingSource(cache, exc), cache, Store(watch={"PYPL"}))
    await tracking.sync("PYPL")                    # logs, does not raise


async def test_sync_many_reset_path():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_seconds=60)
    await src.start(list(DEFAULT_TICKERS) + ["PYPL", "UBER"])
    store = Store(watch=DEFAULT_TICKERS)           # after reset: defaults only, no positions
    tracking = TickerTracking(src, cache, store)
    await tracking.sync_many(src.get_tickers() | set(DEFAULT_TICKERS))
    assert src.get_tickers() == set(DEFAULT_TICKERS) and len(cache) == 10
    await src.stop()
