"""Coinbase through coinbase-client-gw: candles for the historic path, ticker for the event path."""

from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import UTC, datetime

from coinbase_client_gw import CoinbaseCandleClient, CoinbaseTickerStream, Granularity

from ..application.ports import FetchResult
from ..domain.candles import Candle, Interval
from ..domain.prices import Asset, Quote, Source

PRODUCTS = {Asset.BTC: "BTC-USD", Asset.ETH: "ETH-USD", Asset.SOL: "SOL-USD"}
ASSETS = {product: asset for asset, product in PRODUCTS.items()}
GRANULARITY = {Interval.HOUR: Granularity.ONE_HOUR, Interval.DAY: Granularity.ONE_DAY}


class CoinbaseCandleFeed:
    source = Source.COINBASE

    def __init__(self, client: CoinbaseCandleClient | None = None) -> None:
        self._client = client or CoinbaseCandleClient()
        self._open = False

    async def fetch(
        self, asset: Asset, interval: Interval, start: datetime, end: datetime, now: datetime
    ) -> FetchResult:
        if not self._open:
            await self._client.__aenter__()
            self._open = True
        series = await self._client.get_candles(PRODUCTS[asset], GRANULARITY[interval], start, end, now=now)
        return FetchResult(
            candles=[
                Candle(
                    asset=asset,
                    interval=interval,
                    period_start=c.start,
                    open=c.open,
                    high=c.high,
                    low=c.low,
                    close=c.close,
                    volume=c.volume,
                    source=Source.COINBASE,
                )
                for c in series.candles
            ],
            missing=list(series.missing),
        )


class CoinbaseQuoteFeed:
    source = Source.COINBASE

    def __init__(self, stream: CoinbaseTickerStream | None = None) -> None:
        self._stream = stream or CoinbaseTickerStream(list(PRODUCTS.values()))

    async def quotes(self) -> AsyncIterator[Quote]:
        async for ticker in self._stream.tickers():
            asset = ASSETS.get(ticker.product_id)
            if asset is None:
                continue
            yield Quote(
                asset=asset,
                source=Source.COINBASE,
                bid=ticker.best_bid,
                ask=ticker.best_ask,
                event_time=ticker.time,
                ingestion_time=datetime.now(UTC),
                source_sequence=ticker.sequence,
            )
