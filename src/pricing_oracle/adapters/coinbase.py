"""Coinbase through coinbase-client-gw: candles for the historic path, ticker for the event path."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import UTC, datetime

from coinbase_client_gw import CoinbaseCandleClient, CoinbaseTickerStream, Granularity

from ..application.ports import FetchResult
from ..domain.candles import Candle, Interval, SeriesKey
from ..domain.prices import Asset, Quote, Source

GRANULARITY = {Interval.HOUR: Granularity.ONE_HOUR, Interval.DAY: Granularity.ONE_DAY}


class CoinbaseCandleFeed:
    source = Source.COINBASE

    def __init__(self, client: CoinbaseCandleClient | None = None) -> None:
        self._client = client or CoinbaseCandleClient()
        self._open = False
        self._opening = asyncio.Lock()

    async def _ready(self) -> CoinbaseCandleClient:
        async with self._opening:
            if not self._open:
                await self._client.__aenter__()
                self._open = True
        return self._client

    async def problem(self, instrument: str) -> str | None:
        """Catalogue AC-05: why Coinbase cannot price this market, or None."""
        product = await (await self._ready()).get_product(instrument)
        if product is None:
            return "Coinbase does not list it"
        if not product.usable:
            return f"Coinbase reports it {product.status}" + (", trading disabled" if product.trading_disabled else "")
        return None

    async def fetch(self, key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult:
        client = await self._ready()
        series = await client.get_candles(key.instrument, GRANULARITY[key.interval], start, end, now=now)
        return FetchResult(
            candles=[
                Candle(
                    asset=key.asset,
                    interval=key.interval,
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
    """Tickers for the markets that can be used now. Resubscribes when that set changes.

    Coinbase refuses a whole subscription when one market in it is unknown, so the set is read again at each
    subscription, when it changes, and when nothing has arrived for a while.
    """

    source = Source.COINBASE

    def __init__(
        self,
        instruments: Callable[[], Mapping[Asset, str]],
        connect: Callable[[list[str]], CoinbaseTickerStream] = CoinbaseTickerStream,
        *,
        silence_seconds: float = 60.0,
    ) -> None:
        self._instruments = instruments
        self._connect = connect
        self._silence = silence_seconds

    async def quotes(self) -> AsyncIterator[Quote]:
        instruments = dict(self._instruments())
        if not instruments:
            return
        assets = {product: asset for asset, product in instruments.items()}
        tickers = self._connect(list(assets)).tickers()
        while True:
            try:
                ticker = await asyncio.wait_for(anext(tickers), self._silence)
            except (TimeoutError, StopAsyncIteration):
                return
            if self._instruments() != instruments:
                return
            asset = assets.get(ticker.product_id)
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
                last_trade_price=ticker.price,
                last_trade_time=ticker.time,
            )
