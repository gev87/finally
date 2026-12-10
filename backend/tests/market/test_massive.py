import asyncio
import gc
import json
import warnings
from datetime import date, datetime

import httpx
import pytest

from app.market import MarketDataError, UnknownTickerError
from app.market.massive_client import (MassiveClient, MassiveHTTPError, NotEntitledError, Quote,
                                       RateLimitedError, parse_grouped, parse_snapshot)
from app.market.massive_source import ET, backoff
from tests.conftest import until
from tests.market.fakes import FakeClient, Sleeps, make

# Thursday 12-10 "now": newest session Wed 12-09, prior Tue 12-08
WEEK = {date(2026, 12, 9): {"AAPL": 191.0, "MSFT": 421.0},
        date(2026, 12, 8): {"AAPL": 190.0, "MSFT": 420.0}}


# ================================================================ parsing
def test_parse_snapshot_fallback_chain():
    quotes = parse_snapshot({"tickers": [
        {"ticker": "AAPL", "lastTrade": {"p": 192.351}, "min": {"c": 192.2}, "prevDay": {"c": 190.0},
         "updated": 1765000000123000000},
        {"ticker": "MSFT", "min": {"c": 0}, "day": {"c": 0}, "prevDay": {"c": 420.5}},  # 9 PM reset
        {"ticker": "NVDA", "min": {"c": 131.5}, "day": {"c": 131.0}, "prevDay": {"c": 130.0}},  # Starter
        {"ticker": "GOOGL", "day": {"c": 176.0}},
        {"ticker": "DEAD", "day": {"c": 0}, "prevDay": {}},                       # no usable price
        {"lastTrade": {"p": 1.0}},                                                # no ticker
    ]})
    assert quotes == [
        Quote("AAPL", 192.351, 190.0, pytest.approx(1765000000.123)),
        Quote("MSFT", 420.5, 420.5, None),
        Quote("NVDA", 131.5, 130.0, None),
        Quote("GOOGL", 176.0, None, None),
    ]


def test_parse_snapshot_official_sample():
    sample = {"count": 1, "status": "OK", "tickers": [{
        "ticker": "BCAT",
        "day": {"o": 20.64, "h": 20.64, "l": 20.506, "c": 20.506, "v": 37216, "vw": 20.616},
        "min": {"o": 20.506, "h": 20.506, "l": 20.506, "c": 20.506, "v": 5000, "av": 37216,
                "n": 1, "t": 1684428600000, "vw": 20.5105},
        "prevDay": {"o": 20.79, "h": 21, "l": 20.5, "c": 20.63, "v": 292738, "vw": 20.6939},
        "lastTrade": {"p": 20.506, "s": 2416, "t": 1605192894630916600, "x": 4, "c": [14, 41],
                      "i": "71675577320245"},
        "todaysChange": -0.124, "todaysChangePerc": -0.601, "updated": 1605192894630916600}]}
    [q] = parse_snapshot(sample)
    assert (q.ticker, q.price, q.prev_close) == ("BCAT", 20.506, 20.63)
    assert q.timestamp == pytest.approx(1605192894.6309166)


def test_parse_snapshot_empty_and_garbage():
    assert parse_snapshot({}) == [] and parse_snapshot({"tickers": None}) == []
    assert parse_snapshot({"tickers": ["x", {"ticker": "A", "day": {"c": "12"}}]}) == []


def test_parse_grouped():
    payload = {"resultsCount": 3, "results": [
        {"T": "KIMpL", "c": 25.9102}, {"T": "VSAT", "c": 34.24}, {"T": "ZERO", "c": 0},
        {"c": 5.0}, {"T": "BAD", "c": None}]}
    assert parse_grouped(payload) == {"KIMpL": 25.9102, "VSAT": 34.24}
    assert parse_grouped({"resultsCount": 0, "status": "OK"}) == {}      # weekend / holiday


# ================================================================ HTTP client
def _client(handler):
    return MassiveClient("secret-key", transport=httpx.MockTransport(handler))


async def test_client_snapshot_request_shape():
    seen = {}

    def handler(req: httpx.Request):
        seen["req"] = req
        return httpx.Response(200, json={"tickers": [{"ticker": "AAPL", "day": {"c": 190.5},
                                                      "prevDay": {"c": 189.0}}]})

    c = _client(handler)
    quotes = await c.snapshot(["AAPL", "MSFT"])
    await c.aclose()
    req = seen["req"]
    assert req.url.path == "/v2/snapshot/locale/us/markets/stocks/tickers"
    assert req.url.host == "api.massive.com"
    assert req.url.params["tickers"] == "AAPL,MSFT"
    assert req.headers["Authorization"] == "Bearer secret-key"
    assert "apiKey" not in str(req.url) and "secret-key" not in str(req.url)
    assert quotes == [Quote("AAPL", 190.5, 189.0, None)]


async def test_client_grouped_request_shape():
    seen = {}

    def handler(req):
        seen["req"] = req
        return httpx.Response(200, json={"results": [{"T": "AAPL", "c": 191.0}]})

    c = _client(handler)
    assert await c.grouped_daily(date(2026, 12, 4)) == {"AAPL": 191.0}
    assert seen["req"].url.path == "/v2/aggs/grouped/locale/us/market/stocks/2026-12-04"
    assert seen["req"].url.params["adjusted"] == "true"
    await c.aclose()


@pytest.mark.parametrize("status,exc", [(401, NotEntitledError), (403, NotEntitledError),
                                        (429, RateLimitedError), (500, MassiveHTTPError),
                                        (502, MassiveHTTPError)])
async def test_client_status_mapping(status, exc):
    c = _client(lambda req: httpx.Response(status, json={"status": "ERROR", "error": "x"}))
    with pytest.raises(exc) as ei:
        await c.snapshot(["AAPL"])
    assert ei.value.status == status and isinstance(ei.value, MarketDataError)
    await c.aclose()


async def test_client_network_error_and_bad_json():
    def boom(req):
        raise httpx.ConnectError("no route", request=req)

    c = _client(boom)
    with pytest.raises(MassiveHTTPError) as ei:
        await c.snapshot(["AAPL"])
    assert ei.value.status is None and not isinstance(ei.value, NotEntitledError)
    await c.aclose()

    c = _client(lambda req: httpx.Response(200, content=b"<html>"))
    with pytest.raises(MassiveHTTPError, match="invalid JSON"):
        await c.snapshot(["AAPL"])
    await c.aclose()

    c = _client(lambda req: httpx.Response(200, content=json.dumps([1, 2]).encode()))
    with pytest.raises(MassiveHTTPError, match="unexpected"):
        await c.snapshot(["AAPL"])
    await c.aclose()


def test_backoff():
    assert [backoff(n, 5, 60) for n in range(1, 7)] == [5, 10, 20, 40, 60, 60]


# ================================================================ snapshot mode
async def test_snapshot_polling_writes_prices_and_baseline():
    client = FakeClient({"AAPL": (192.35, 190.0), "MSFT": (421.0, 420.0)})
    cache, src = make(client)
    await src.start(["AAPL", "MSFT"])
    await until(lambda: len(cache) == 2)
    assert src.mode == "snapshot" and src.name == "massive"
    u = cache.get("AAPL")
    assert (u.price, u.open_price) == (192.35, 190.0)
    assert u.change_from_open_percent == pytest.approx(1.2368, abs=1e-4)

    # unchanged prices -> no version bump (closed market = quiet SSE)
    n = len(client.calls)
    v = cache.version
    await until(lambda: len(client.calls) >= n + 3)
    assert cache.version == v

    client.prices["AAPL"] = (193.0, 190.0)
    await until(lambda: cache.get_price("AAPL") == 193.0)
    assert cache.get("AAPL").previous_price == 192.35 and cache.get("AAPL").direction == "up"
    await src.stop()
    assert client.closed == 1
    await src.stop()                                        # idempotent
    assert client.closed == 1


async def test_snapshot_chunks_large_ticker_sets():
    client = FakeClient({})
    cache, src = make(client)
    src.mode = "snapshot"
    src._tickers = {f"T{chr(65 + i // 26)}{chr(65 + i % 26)}" for i in range(450)}
    await src._poll_snapshot()
    sizes = [len(c[1]) for c in client.calls]
    assert sizes == [200, 200, 50]


async def test_add_unknown_ticker_raises_and_is_not_tracked():
    client = FakeClient({"AAPL": (190.0, 189.0)})
    cache, src = make(client)
    src.mode = "snapshot"
    with pytest.raises(UnknownTickerError):
        await src.add_ticker("AAPLL")
    assert "AAPLL" not in src.get_tickers() and "AAPLL" not in cache
    await src.add_ticker("AAPL")
    assert cache.get_price("AAPL") == 190.0 and "AAPL" in src.get_tickers()
    n = len(client.calls)
    await src.add_ticker("AAPL")                            # already tracked: no request
    assert len(client.calls) == n


async def test_add_network_error_raises_market_data_error():
    client = FakeClient({"AAPL": (190.0, 189.0)})
    client.fail = MassiveHTTPError(None, "ConnectError")
    cache, src = make(client)
    src.mode = "snapshot"
    with pytest.raises(MarketDataError):
        await src.add_ticker("AAPL")
    assert "AAPL" not in src.get_tickers()


async def test_remove_drops_from_cache_and_poll_set():
    client = FakeClient({"AAPL": (190.0, 189.0), "MSFT": (420.0, 419.0)})
    cache, src = make(client)
    src.mode = "snapshot"
    await src.add_ticker("AAPL")
    await src.add_ticker("MSFT")
    await src.remove_ticker("AAPL")
    await src.remove_ticker("AAPL")
    assert "AAPL" not in cache and src.get_tickers() == {"MSFT"}
    client.calls.clear()
    await src._poll_snapshot()
    assert client.calls == [("snapshot", ("MSFT",))]


async def test_poll_failure_keeps_last_prices_and_task_alive():
    client = FakeClient({"AAPL": (190.0, 189.0)})
    sleeps = Sleeps()
    cache, src = make(client, sleep=sleeps)
    await src.start(["AAPL"])
    await until(lambda: "AAPL" in cache)
    client.fail = RateLimitedError(429, "rate limited")
    await until(lambda: 10.0 in sleeps)
    assert cache.get_price("AAPL") == 190.0 and not src._task.done()
    client.fail = None
    client.prices["AAPL"] = (191.0, 189.0)
    await until(lambda: cache.get_price("AAPL") == 191.0)
    await src.stop()


# ================================================================ REVIEW.md regressions
async def test_review1_outage_at_boot_does_not_pin_mode():
    """REVIEW.md #1: network failure while detecting must retry, then classify correctly."""
    client = FakeClient(entitled=False, grouped={date(2026, 12, 9): {"AAPL": 191.0},
                                                 date(2026, 12, 8): {"AAPL": 190.0}})
    client.fail = MassiveHTTPError(None, "ConnectError")
    sleeps = Sleeps()
    cache, src = make(client, sleep=sleeps)
    await src.start(["AAPL"])
    await until(lambda: len(client.calls) >= 3)
    assert sleeps[1:3] == [5.0, 10.0]               # detecting retries back off from 5 s
    assert src.mode == "detecting" and len(cache) == 0
    client.fail = None                              # network back: snapshot answers 403
    await until(lambda: "AAPL" in cache and cache.get("AAPL").open_price == 190.0, timeout=2)
    assert src.mode == "eod" and src.name == "massive-eod"
    assert cache.get("AAPL").price == 191.0
    await src.stop()


async def test_review1_later_403_reclassifies():
    client = FakeClient({"AAPL": (192.0, 190.5)}, grouped=WEEK)
    cache, src = make(client)
    await src.start(["AAPL"])
    await until(lambda: "AAPL" in cache)
    assert src.mode == "snapshot"
    client.entitled = False                         # key downgraded mid-session
    await until(lambda: src.mode == "eod")
    await until(lambda: cache.get_price("AAPL") == 191.0)
    assert cache.get("AAPL").open_price == 190.0 and src.name == "massive-eod"
    await src.stop()


async def test_add_ticker_that_hits_403_continues_on_eod_path():
    client = FakeClient(entitled=False)
    cache, src = make(client)
    with pytest.raises(MarketDataError, match="still loading"):
        await src.add_ticker("AAPL")
    assert src.mode == "eod" and "AAPL" not in src.get_tickers()


async def test_review2_shared_lookup_survives_one_caller_timing_out():
    """The trade path's 2 s deadline must not cancel a lookup another caller shares."""
    client = FakeClient({"PYPL": (60.0, 59.0)})
    client.gate = asyncio.Event()
    cache, src = make(client)
    src.mode = "snapshot"
    patient = asyncio.create_task(src.add_ticker("PYPL"))
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.05):
            await src.add_ticker("PYPL")
    assert len(client.calls) == 1
    client.gate.set()
    await patient
    assert cache.get_price("PYPL") == 60.0


async def test_failed_lookup_with_timed_out_caller_leaves_nothing_behind():
    client = FakeClient({})
    client.gate = asyncio.Event()
    cache, src = make(client)
    src.mode = "snapshot"
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.05):
                await src.add_ticker("NOPE")
        assert "NOPE" in src.get_tickers()          # wanted while the lookup is in flight
        client.gate.set()
        await until(lambda: not src._pending)
        gc.collect()
    assert "NOPE" not in src.get_tickers() and "NOPE" not in cache


async def test_review5_older_response_cannot_overwrite_newer():
    """REVIEW.md #5: two concurrent adds share ONE request; and a stale in-flight poll
    that lands after a newer write is discarded."""
    client = FakeClient({"PYPL": (100.0, 99.0)})
    client.gate = asyncio.Event()
    cache, src = make(client)
    src.mode = "snapshot"
    a = asyncio.create_task(src.add_ticker("PYPL"))
    b = asyncio.create_task(src.add_ticker("PYPL"))
    await asyncio.sleep(0.01)
    assert client.calls == [("snapshot", ("PYPL",))]          # coalesced
    client.gate.set()
    await asyncio.gather(a, b)

    # stale poll: issued first, answered last
    slow = asyncio.Event()
    client.gate = slow
    stale = asyncio.create_task(src._poll_snapshot())
    await asyncio.sleep(0.01)
    client.gate = None
    client.prices["PYPL"] = (110.0, 99.0)
    await src._poll_snapshot()                                  # newer request lands first
    assert cache.get_price("PYPL") == 110.0
    client.prices["PYPL"] = (100.0, 99.0)                       # what the stale one will "see"
    slow.set()
    await stale
    assert cache.get_price("PYPL") == 110.0


async def test_review5_remove_during_inflight_lookup_discards_late_success():
    client = FakeClient({"PYPL": (100.0, 99.0)})
    client.gate = asyncio.Event()
    cache, src = make(client)
    src.mode = "snapshot"
    a = asyncio.create_task(src.add_ticker("PYPL"))
    await asyncio.sleep(0.01)
    await src.remove_ticker("PYPL")
    client.gate.set()
    await a
    assert "PYPL" not in cache and "PYPL" not in src.get_tickers()


async def test_review5_late_failure_does_not_unwant_readded_ticker():
    client = FakeClient({"PYPL": (100.0, 99.0)})
    first = asyncio.Event()
    client.gate = first
    cache, src = make(client)
    src.mode = "snapshot"
    a = asyncio.create_task(src.add_ticker("PYPL"))
    await asyncio.sleep(0.01)
    await src.remove_ticker("PYPL")
    client.gate = None
    await src.add_ticker("PYPL")                                # re-add: fresh lookup succeeds
    assert cache.get_price("PYPL") == 100.0
    client.fail = MassiveHTTPError(None, "timeout")             # the detached lookup now fails
    first.set()
    with pytest.raises(MarketDataError):
        await a
    assert "PYPL" in src.get_tickers() and cache.get_price("PYPL") == 100.0


# ================================================================ eod mode
async def test_review4_eod_failure_retries_fast_and_keeps_progress():
    """REVIEW.md #4: a transient failure retries in seconds, not 30 min, and the session
    already fetched is kept (and written) rather than thrown away."""
    client = FakeClient(entitled=False, grouped=WEEK)
    original = client.grouped_daily
    failed = []

    async def flaky(day):
        if day == date(2026, 12, 8) and not failed:
            failed.append(day)
            client.calls.append(("grouped", day))
            raise MassiveHTTPError(None, "ConnectError")
        return await original(day)

    client.grouped_daily = flaky
    sleeps = Sleeps()
    cache, src = make(client, sleep=sleeps)
    src.mode = "eod"
    await src.start(["AAPL"])
    await until(lambda: "AAPL" in cache)
    assert cache.get("AAPL").price == 191.0               # newest session written despite failure
    await until(lambda: cache.get("AAPL").open_price == 190.0)
    await until(lambda: len(sleeps) >= 3)
    assert sleeps[:2] == [0.0, 15.0]                       # first retry: 15 s, not 1800 s
    assert client.grouped_calls().count(date(2026, 12, 9)) == 1   # progress kept
    assert sleeps[2] == 30 * 60                            # back to the normal cadence
    await src.stop()


async def test_eod_weekend_walkback():
    # Monday 2026-12-14 10:00 ET: Sun/Sat skipped, Fri + Thu are the sessions
    grouped = {date(2026, 12, 11): {"AAPL": 195.0}, date(2026, 12, 10): {"AAPL": 194.0}}
    client = FakeClient(entitled=False, grouped=grouped)
    cache, src = make(client, now_et=lambda: datetime(2026, 12, 14, 10, tzinfo=ET))
    await src.start(["AAPL"])
    await until(lambda: "AAPL" in cache and cache.get("AAPL").open_price == 194.0)
    assert client.grouped_calls() == [date(2026, 12, 11), date(2026, 12, 10)]
    u = cache.get("AAPL")
    assert u.price == 195.0
    assert u.timestamp == datetime(2026, 12, 11, 16, tzinfo=ET).timestamp()
    n = len(client.calls)
    v = cache.version
    await src._refresh_eod()                         # the 30-minute re-check
    assert len(client.calls) == n and cache.version == v   # nothing newer -> 0 requests, no write
    await src.stop()


async def test_eod_window_slides_on_new_session():
    grouped = dict(WEEK)
    now = {"t": datetime(2026, 12, 10, 10, tzinfo=ET)}
    client = FakeClient(entitled=False, grouped=grouped)
    cache, src = make(client, now_et=lambda: now["t"])
    src.mode, src._tickers = "eod", {"AAPL"}
    await src._refresh_eod()
    assert (cache.get_price("AAPL"), cache.get("AAPL").open_price) == (191.0, 190.0)
    grouped[date(2026, 12, 10)] = {"AAPL": 193.0}
    now["t"] = datetime(2026, 12, 11, 0, 30, tzinfo=ET)       # Thursday's bar now possible
    client.calls.clear()
    await src._refresh_eod()
    assert client.grouped_calls() == [date(2026, 12, 10)]     # one request
    assert (cache.get_price("AAPL"), cache.get("AAPL").open_price) == (193.0, 191.0)
    assert sorted(src._sessions) == [date(2026, 12, 9), date(2026, 12, 10)]


async def test_eod_holiday_remembered_yesterday_rechecked():
    # Friday after Thanksgiving: Thu 11-26 is a holiday, but as "yesterday" it is not trusted
    grouped = {date(2026, 11, 25): {"AAPL": 200.0}, date(2026, 11, 24): {"AAPL": 199.0}}
    now = {"t": datetime(2026, 11, 27, 10, tzinfo=ET)}
    client = FakeClient(entitled=False, grouped=grouped)
    cache, src = make(client, now_et=lambda: now["t"])
    src.mode, src._tickers = "eod", {"AAPL"}
    await src._refresh_eod()
    assert client.grouped_calls() == [date(2026, 11, 26), date(2026, 11, 25), date(2026, 11, 24)]
    assert date(2026, 11, 26) not in src._empty_days
    client.calls.clear()
    await src._refresh_eod()
    assert client.grouped_calls() == [date(2026, 11, 26)]      # yesterday re-checked only

    # Monday: Fri 11-27 published; Thu 11-26 now provably a holiday and remembered
    grouped[date(2026, 11, 27)] = {"AAPL": 201.0}
    now["t"] = datetime(2026, 11, 30, 10, tzinfo=ET)
    client.calls.clear()
    await src._refresh_eod()
    assert client.grouped_calls() == [date(2026, 11, 27), date(2026, 11, 26)]
    assert date(2026, 11, 26) in src._empty_days
    assert (cache.get_price("AAPL"), cache.get("AAPL").open_price) == (201.0, 200.0)
    client.calls.clear()
    await src._refresh_eod()
    assert client.grouped_calls() == []


async def test_eod_add_ticker_uses_loaded_map_without_request():
    client = FakeClient(entitled=False, grouped=WEEK)
    cache, src = make(client)
    src.mode = "eod"
    with pytest.raises(MarketDataError):              # nothing loaded yet -> 503 "try again"
        await src.add_ticker("MSFT")
    assert "MSFT" not in src.get_tickers()
    await src._refresh_eod()
    n = len(client.calls)
    await src.add_ticker("MSFT")
    assert len(client.calls) == n
    assert (cache.get_price("MSFT"), cache.get("MSFT").open_price) == (421.0, 420.0)
    with pytest.raises(UnknownTickerError):
        await src.add_ticker("ZZZZ")
    assert "ZZZZ" not in src.get_tickers()


async def test_eod_request_spacing_respected():
    client = FakeClient(entitled=False, grouped=WEEK)
    sleeps = Sleeps()
    cache, src = make(client, sleep=sleeps, request_spacing=12.5)
    src.mode = "eod"
    await src._refresh_eod()
    assert len(sleeps) == 1 and 12.0 < sleeps[0] <= 12.5     # 2nd request waits for spacing


async def test_bad_key_backs_off_without_killing_task():
    client = FakeClient(entitled=False)
    client.fail = NotEntitledError(401, "Unknown API Key")
    sleeps = Sleeps()
    cache, src = make(client, sleep=sleeps)
    await src.start(["AAPL"])
    await until(lambda: len(sleeps) >= 8)
    assert src.mode == "eod"
    assert sleeps[:8] == [0.0, 0.0, 15.0, 30.0, 60.0, 120.0, 240.0, 480.0]
    assert not src._task.done() and len(cache) == 0
    await src.stop()
