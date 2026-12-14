"""The Coinbase adapters map gateway values to oracle values without touching prices."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from decimal import Decimal

from coinbase_client_gw import Candle as CbCandle
from coinbase_client_gw import CandleSeries, Granularity, Ticker

from pricing_oracle.adapters.coinbase import CoinbaseCandleFeed, CoinbaseQuoteFeed
from pricing_oracle.domain.candles import Interval
from pricing_oracle.domain.prices import Asset, Source

from ..conftest import HOUR, T0


class FakeClient:
    async def __aenter__(self) -> FakeClient:
        return self

    async def get_candles(
        self, product_id: str, granularity: Granularity, start: datetime, end: datetime, *, now: datetime
    ) -> CandleSeries:
        assert (product_id, granularity) == ("SOL-USD", Granularity.ONE_HOUR)
        candle = CbCandle(product_id, start, granularity, *(Decimal("180.12"),) * 4, Decimal("7.5"))
        return CandleSeries(product_id, granularity, start, end, (candle,), (start + HOUR,))


class FakeStream:
    async def tickers(self) -> AsyncIterator[Ticker]:
        yield Ticker("DOGE-USD", 1, T0, Decimal(1), Decimal(1), Decimal(1))
        yield Ticker("ETH-USD", 9, T0, Decimal("3400.5"), Decimal("3400.25"), Decimal("3400.75"))


async def test_candle_feed_maps_assets_and_missing() -> None:
    feed = CoinbaseCandleFeed(FakeClient())  # type: ignore[arg-type]
    result = await feed.fetch(Asset.SOL, Interval.HOUR, T0, T0 + 2 * HOUR, T0 + 5 * HOUR)
    [candle] = result.candles
    assert (candle.source, candle.close, candle.volume) == (Source.COINBASE, Decimal("180.12"), Decimal("7.5"))
    assert result.missing == [T0 + HOUR]


async def test_quote_feed_keeps_known_products_only() -> None:
    feed = CoinbaseQuoteFeed(FakeStream())  # type: ignore[arg-type]
    quotes = [q async for q in feed.quotes()]
    assert [(q.asset, q.mid, q.source_sequence) for q in quotes] == [(Asset.ETH, Decimal("3400.5"), 9)]
