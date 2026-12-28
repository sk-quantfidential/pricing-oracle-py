"""OKX and Deribit adapters against fake gateway services (no network)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from pricing_oracle.adapters.deribit import DeribitIndexChecker, DeribitIndexQuoteFeed
from pricing_oracle.adapters.okx import OkxCandleFeed, OkxInstrumentChecker, OkxQuoteFeed
from pricing_oracle.domain.candles import Interval, SeriesKey
from pricing_oracle.domain.prices import Source

T0 = datetime(2026, 12, 14, 9, 0, tzinfo=UTC)
HOUR = timedelta(hours=1)
BTC = SeriesKey(Source.OKX, "BTC", "BTC-USDT", Interval.HOUR)


@dataclass
class OkxBar:
    timestamp: datetime
    confirm: bool = True
    open: Decimal = Decimal("100.5")
    high: Decimal = Decimal("101")
    low: Decimal = Decimal("99")
    close: Decimal = Decimal("100.25")
    volume: Decimal = Decimal("3")


class FakeOkxMarket:
    def __init__(self, bars: list[OkxBar], fail: bool = False) -> None:
        self.bars, self.fail, self.calls, self.opened = bars, fail, [], 0

    async def get_candles(
        self, inst_id: str, bar: Any, *, start_date: datetime | None = None, end_date: datetime | None = None
    ) -> list[Any]:
        self.calls.append((inst_id, bar))
        if self.fail:
            raise ConnectionError("down")
        return self.bars

    @asynccontextmanager
    async def connect(self) -> AsyncIterator[FakeOkxMarket]:
        self.opened += 1
        yield self


async def test_okx_keeps_only_confirmed_closed_bars_and_reports_missing() -> None:
    market = FakeOkxMarket(
        [
            OkxBar(T0),
            OkxBar(T0 + 2 * HOUR),
            OkxBar(T0 + 3 * HOUR, confirm=False),  # still open
        ]
    )
    feed = OkxCandleFeed(market.connect)
    result = await feed.fetch(BTC, T0, T0 + 4 * HOUR, now=T0 + 3 * HOUR + timedelta(minutes=5))

    assert market.calls == [("BTC-USDT", "1H")]
    assert [c.period_start for c in result.candles] == [T0, T0 + 2 * HOUR]
    assert result.candles[0].close == Decimal("100.25") and result.candles[0].source is Source.OKX
    assert result.missing == [T0 + HOUR]  # T0+3h is not closed yet, so not missing


async def test_okx_daily_bars_use_utc_alignment() -> None:
    market = FakeOkxMarket([])
    await OkxCandleFeed(market.connect).fetch(
        SeriesKey(Source.OKX, "SOL", "SOL-USDT", Interval.DAY), T0, T0 + 24 * HOUR, now=T0
    )
    assert market.calls == [("SOL-USDT", "1Dutc")]


async def test_okx_first_date_is_the_first_day_of_the_first_month() -> None:
    listed = datetime(2020, 9, 17, tzinfo=UTC)

    class Listed(FakeOkxMarket):
        async def get_candles(self, inst_id: str, bar: Any, **dates: Any) -> list[Any]:
            self.calls.append((inst_id, bar))
            return [OkxBar(listed.replace(day=1))] if bar == "1Mutc" else [OkxBar(listed), OkxBar(listed + 24 * HOUR)]

    market = Listed([])
    assert await OkxCandleFeed(market.connect).first_date(BTC, T0) == listed
    assert [bar for _, bar in market.calls] == ["1Mutc", "1Dutc"]
    assert await OkxCandleFeed(FakeOkxMarket([]).connect).first_date(BTC, T0) is None


async def test_okx_reads_aware_times_as_utc_and_refuses_naive_ones() -> None:
    tokyo = T0.astimezone(ZoneInfo("Asia/Tokyo"))  # 18:00 in Tokyo
    market = FakeOkxMarket([OkxBar(tokyo)])
    result = await OkxCandleFeed(market.connect).fetch(BTC, T0, T0 + 10 * HOUR, now=T0 + 10 * HOUR)
    assert [c.period_start for c in result.candles] == [T0]
    assert result.candles[0].period_start.tzinfo is UTC

    naive = FakeOkxMarket([OkxBar(T0.replace(tzinfo=None))])
    with pytest.raises(ValueError, match="naive"):
        await OkxCandleFeed(naive.connect).fetch(BTC, T0, T0 + HOUR, now=T0 + HOUR)


async def test_okx_candle_client_reopens_after_a_failure() -> None:
    market = FakeOkxMarket([], fail=True)
    feed = OkxCandleFeed(market.connect)
    with pytest.raises(ConnectionError):
        await feed.fetch(BTC, T0, T0 + HOUR, now=T0 + HOUR)
    market.fail = False
    await feed.fetch(BTC, T0, T0 + HOUR, now=T0 + HOUR)
    await feed.fetch(BTC, T0, T0 + HOUR, now=T0 + HOUR)
    assert market.opened == 2


async def test_a_failed_okx_read_does_not_break_the_one_beside_it() -> None:
    class Slow(FakeOkxMarket):
        reading = 0

        async def get_candles(self, *args: Any, **kwargs: Any) -> list[Any]:
            self.reading += 1
            assert self.reading == 1, "two reads share the client"
            await asyncio.sleep(0.01)
            self.reading -= 1
            return await super().get_candles(*args, **kwargs)

    market = Slow([], fail=True)
    feed = OkxCandleFeed(market.connect)
    failed = asyncio.ensure_future(feed.forming(BTC, T0))
    await asyncio.sleep(0)
    beside = asyncio.ensure_future(feed.fetch(BTC, T0, T0 + HOUR, now=T0 + HOUR))
    with pytest.raises(ConnectionError):
        await failed
    market.fail = False
    assert (await beside).candles == []
    assert market.opened == 2


@dataclass
class OkxTicker:
    ts: datetime
    bid_px: Decimal
    ask_px: Decimal
    last: Decimal = Decimal("3400")


class FakeOkxStreams:
    def __init__(self, tickers: dict[str, list[OkxTicker]]) -> None:
        self.tickers, self.subscribed = tickers, []

    async def stream_tickers(self, inst_id: str | None = None) -> AsyncIterator[Any]:
        assert inst_id is not None
        self.subscribed.append(inst_id)
        for t in self.tickers.get(inst_id, []):
            yield t

    @asynccontextmanager
    async def connect(self) -> AsyncIterator[FakeOkxStreams]:
        yield self


async def test_okx_quotes_map_instrument_price_and_ms_sequence() -> None:
    streams = FakeOkxStreams({"ETH-USDT": [OkxTicker(T0, Decimal("3399.5"), Decimal("3400.5"))]})
    feed = OkxQuoteFeed(streams.connect, lambda: {"ETH": "ETH-USDT"})
    quotes = feed.quotes()
    q = await anext(quotes)
    assert (q.asset, q.source, q.bid, q.ask, q.event_time) == (
        "ETH",
        Source.OKX,
        Decimal("3399.5"),
        Decimal("3400.5"),
        T0,
    )
    assert q.source_sequence == int(T0.timestamp() * 1000)
    assert (q.last_trade_price, q.last_trade_time) == (Decimal(3400), T0)
    assert streams.subscribed == ["ETH-USDT"]
    await quotes.aclose()


async def test_okx_quotes_end_when_the_usable_markets_change() -> None:
    markets: dict[str, str] = {}
    streams = FakeOkxStreams({m: [OkxTicker(T0, Decimal(1), Decimal(2))] for m in ("BTC-USDT", "ETH-USDT")})
    feed = OkxQuoteFeed(streams.connect, lambda: markets, retry_seconds=0.01)
    # All suspended: end, so that the publisher asks again, instead of waiting on nothing.
    async with asyncio.timeout(1):
        assert [q async for q in feed.quotes()] == []
        markets = {"BTC": "BTC-USDT"}
        quotes = feed.quotes()
        assert (await anext(quotes)).asset == "BTC"
        markets = {"BTC": "BTC-USDT", "ETH": "ETH-USDT"}
        assert [q async for q in quotes] == []
        quotes = feed.quotes()
        assert {(await anext(quotes)).asset for _ in range(2)} == {"BTC", "ETH"}
        await quotes.aclose()


async def test_an_okx_market_that_is_refused_does_not_stop_the_others() -> None:
    class Refuses(FakeOkxStreams):
        async def stream_tickers(self, inst_id: str | None = None) -> AsyncIterator[Any]:
            if inst_id == "OLD-USDT":
                raise ConnectionError("no such market")
            async for ticker in super().stream_tickers(inst_id):
                yield ticker

    streams = Refuses({"BTC-USDT": [OkxTicker(T0, Decimal(1), Decimal(2))]})
    feed = OkxQuoteFeed(streams.connect, lambda: {"OLD": "OLD-USDT", "BTC": "BTC-USDT"}, retry_seconds=0.01)
    quotes = feed.quotes()
    assert [(await anext(quotes)).asset for _ in range(3)] == ["BTC"] * 3  # reconnects after each stream ends
    await quotes.aclose()


@dataclass
class IndexAnswer:
    index_price: Any


class FakeDeribit:
    def __init__(self, prices: dict[str, Any]) -> None:
        self.prices, self.opened = prices, 0

    async def get_index_price(self, index_name: str) -> IndexAnswer:
        return IndexAnswer(self.prices[index_name])

    @asynccontextmanager
    async def connect(self) -> AsyncIterator[FakeDeribit]:
        self.opened += 1
        yield self


async def test_deribit_index_becomes_a_zero_spread_quote_with_rising_sequence() -> None:
    deribit = FakeDeribit({"btc_usd": Decimal("95000.12"), "eth_usd": Decimal("3400.5")})
    feed = DeribitIndexQuoteFeed(
        deribit.connect, poll_seconds=0, instruments=lambda: {"BTC": "btc_usd", "ETH": "eth_usd"}
    )
    quotes = feed.quotes()
    got = [await anext(quotes) for _ in range(3)]
    assert [(q.asset, q.bid, q.ask) for q in got] == [
        ("BTC", Decimal("95000.12"), Decimal("95000.12")),
        ("ETH", Decimal("3400.5"), Decimal("3400.5")),
        ("BTC", Decimal("95000.12"), Decimal("95000.12")),
    ]
    assert [q.source_sequence for q in got] == [1, 2, 3]
    assert all(q.source is Source.DERIBIT and q.event_time.tzinfo is UTC for q in got)
    assert deribit.opened == 1


async def test_deribit_refuses_a_float_price() -> None:
    feed = DeribitIndexQuoteFeed(FakeDeribit({"btc_usd": 95000.12}).connect, lambda: {"BTC": "btc_usd"})
    with pytest.raises(TypeError, match="not Decimal"):
        await anext(feed.quotes())


async def test_a_malformed_bar_counts_as_missing() -> None:
    market = FakeOkxMarket([OkxBar(T0), OkxBar(T0 + HOUR, high=Decimal("99"))])
    result = await OkxCandleFeed(market.connect).fetch(BTC, T0, T0 + 2 * HOUR, now=T0 + 3 * HOUR)
    assert [c.period_start for c in result.candles] == [T0]
    assert result.missing == [T0 + HOUR]


async def test_one_bad_deribit_index_does_not_stop_the_others() -> None:
    class OneBad(FakeDeribit):
        async def get_index_price(self, index_name: str) -> IndexAnswer:
            if index_name == "bad":
                raise ConnectionError("no such index")
            return IndexAnswer(Decimal("3400.5"))

    service = OneBad([])
    feed = DeribitIndexQuoteFeed(service.connect, lambda: {"BTC": "bad", "ETH": "eth_usd"}, poll_seconds=0)
    assert (await anext(aiter(feed.quotes()))).asset == "ETH"
    dead = DeribitIndexQuoteFeed(service.connect, lambda: {"BTC": "bad"}, poll_seconds=0)
    with pytest.raises(ConnectionError):
        await anext(aiter(dead.quotes()))


async def test_instrument_checks() -> None:
    class Unknown(Exception):
        code = "51001"

    class Venue:
        async def get_instrument(self, inst_type: Any, inst_id: str) -> Any:
            if inst_id == "NOPE-USDT":
                raise Unknown
            if inst_id == "DOWN-USDT":
                raise ConnectionError
            return type("Found", (), {"state": "live" if inst_id == "BTC-USDT" else "suspend"})

        async def get_index_price_names(self) -> list[str]:
            return ["btc_usd"]

        @asynccontextmanager
        async def connect(self) -> AsyncIterator[Venue]:
            yield self

    okx, deribit = OkxInstrumentChecker(Venue().connect), DeribitIndexChecker(Venue().connect)
    assert await okx.problem("BTC-USDT") is None
    assert await okx.problem("OLD-USDT") == "OKX reports it suspend"
    assert await okx.problem("NOPE-USDT") == "OKX does not list it"
    with pytest.raises(ConnectionError):
        await okx.problem("DOWN-USDT")
    assert await deribit.problem("btc_usd") is None
    assert await deribit.problem("xyz_usd") == "Deribit has no such index"
