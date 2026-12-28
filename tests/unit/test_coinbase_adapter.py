"""The Coinbase adapters map gateway values to oracle values without touching prices."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from coinbase_client_gw import Candle as CbCandle
from coinbase_client_gw import CandleSeries, Granularity, Product, Ticker

from pricing_oracle.adapters.coinbase import CoinbaseCandleFeed, CoinbaseQuoteFeed
from pricing_oracle.domain.candles import Interval, SeriesKey
from pricing_oracle.domain.prices import Source

from ..conftest import HOUR, T0

SOL = SeriesKey(Source.COINBASE, "SOL", "SOL-USD", Interval.HOUR)


class FakeClient:
    async def __aenter__(self) -> FakeClient:
        return self

    async def get_candles(
        self, product_id: str, granularity: Granularity, start: datetime, end: datetime, *, now: datetime
    ) -> CandleSeries:
        assert (product_id, granularity) == ("SOL-USD", Granularity.ONE_HOUR)
        candle = CbCandle(product_id, start, granularity, *(Decimal("180.12"),) * 4, Decimal("7.5"))
        return CandleSeries(product_id, granularity, start, end, (candle,), (start + HOUR,))

    async def get_product(self, product_id: str) -> Product | None:
        return {
            "BTC-USD": Product("BTC-USD", "online", False),
            "OLD-USD": Product("OLD-USD", "delisted", True),
        }.get(product_id)


class FakeStream:
    async def tickers(self) -> AsyncIterator[Ticker]:
        yield Ticker("DOGE-USD", 1, T0, Decimal(1), Decimal(1), Decimal(1))
        yield Ticker("ETH-USD", 9, T0, Decimal("3400.5"), Decimal("3400.25"), Decimal("3400.75"))


async def test_candle_feed_maps_assets_and_missing() -> None:
    feed = CoinbaseCandleFeed(FakeClient())  # type: ignore[arg-type]
    result = await feed.fetch(SOL, T0, T0 + 2 * HOUR, T0 + 5 * HOUR)
    [candle] = result.candles
    assert (candle.source, candle.close, candle.volume) == (Source.COINBASE, Decimal("180.12"), Decimal("7.5"))
    assert result.missing == [T0 + HOUR]


async def test_first_date_is_found_past_empty_years_and_not_misled_by_a_later_gap() -> None:
    listed = datetime(2019, 2, 26, tzinfo=UTC)
    asked: list[datetime] = []

    class Listed(FakeClient):
        async def get_candles(
            self, product_id: str, granularity: Granularity, start: datetime, end: datetime, *, now: datetime
        ) -> CandleSeries:
            assert granularity is Granularity.ONE_DAY
            asked.append(start)
            found = [CbCandle(product_id, listed, granularity, *(Decimal(1),) * 4, Decimal(1))]
            return CandleSeries(product_id, granularity, start, end, tuple(found if start <= listed < end else ()), ())

    feed = CoinbaseCandleFeed(Listed())  # type: ignore[arg-type]
    assert await feed.first_date(SOL, T0) == listed
    assert len(asked) == 6 and asked[0].year == 2015
    asked.clear()
    assert await feed.first_date(SOL, datetime(2019, 1, 1, tzinfo=UTC)) is None


async def test_instrument_check() -> None:
    feed = CoinbaseCandleFeed(FakeClient())  # type: ignore[arg-type]
    assert await feed.problem("BTC-USD") is None
    assert await feed.problem("OLD-USD") == "Coinbase reports it delisted, trading disabled"
    assert await feed.problem("NONE-USD") == "Coinbase does not list it"


class Connections:
    def __init__(self, stream: Any) -> None:
        self.stream, self.asked = stream, []

    def __call__(self, products: list[str]) -> Any:
        self.asked.append(products)
        return self.stream


async def test_quote_feed_keeps_known_products_only() -> None:
    connect = Connections(FakeStream())
    feed = CoinbaseQuoteFeed(lambda: {"ETH": "ETH-USD"}, connect)
    quotes = [q async for q in feed.quotes()]
    assert [(q.asset, q.mid, q.source_sequence) for q in quotes] == [("ETH", Decimal("3400.5"), 9)]
    assert (quotes[0].last_trade_price, quotes[0].last_trade_time) == (Decimal("3400.5"), T0)
    assert connect.asked == [["ETH-USD"]]


async def test_quote_feed_ends_to_resubscribe_when_the_markets_change() -> None:
    markets = {"ETH": "ETH-USD"}

    class Endless:
        async def tickers(self) -> AsyncIterator[Ticker]:
            while True:
                yield Ticker("ETH-USD", 1, T0, Decimal(1), Decimal(1), Decimal(1))

    connect = Connections(Endless())
    feed = CoinbaseQuoteFeed(lambda: markets, connect)
    quotes = feed.quotes()
    await anext(quotes)
    markets = {"ETH": "ETH-USD", "XRP": "XRP-USD"}
    assert [q async for q in quotes] == []
    await anext(feed.quotes())
    assert connect.asked[-1] == ["ETH-USD", "XRP-USD"]


async def test_quote_feed_ends_when_nothing_arrives() -> None:
    class Silent:
        async def tickers(self) -> AsyncIterator[Ticker]:
            await asyncio.sleep(60)
            yield Ticker("ETH-USD", 1, T0, Decimal(1), Decimal(1), Decimal(1))

    feed = CoinbaseQuoteFeed(lambda: {"ETH": "ETH-USD"}, Connections(Silent()), silence_seconds=0.01)
    assert [q async for q in feed.quotes()] == []


async def test_a_malformed_bar_counts_as_missing() -> None:
    class Bad(FakeClient):
        async def get_candles(self, *args: Any, **kwargs: Any) -> CandleSeries:
            series = await super().get_candles(*args, **kwargs)
            [candle] = series.candles
            object.__setattr__(candle, "high", Decimal(1))
            return series

    result = await CoinbaseCandleFeed(Bad()).fetch(SOL, T0, T0 + 2 * HOUR, T0 + 5 * HOUR)  # type: ignore[arg-type]
    assert (result.candles, result.missing) == ([], [T0, T0 + HOUR])
