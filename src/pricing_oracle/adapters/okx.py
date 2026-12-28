"""OKX through okx-client-gw: confirmed spot candles (historic path) and tickers (event path).

USDT quotes are treated as USD (contract v0.2.0 §5). Daily bars use OKX's UTC-aligned `1Dutc`, because plain `1D`
aligns to Hong Kong midnight. Connections are opened by the adapters: the candle feed opens its HTTP client on first
use and reopens it after a failure; each `quotes()` call opens one ticker connection per asset, so the publisher's
resubscribe reconnects.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from datetime import UTC, datetime
from typing import Any, Protocol

from ..application.ports import FetchResult
from ..domain.candles import Candle, Interval, SeriesKey
from ..domain.prices import Asset, Quote, Source

BARS = {Interval.HOUR: "1H", Interval.DAY: "1Dutc"}


def _utc(stamp: datetime) -> datetime:
    """Gateway times must carry a zone; a naive one would be read as the host's local time."""
    if stamp.tzinfo is None:
        raise ValueError("OKX gateway returned a naive timestamp; need okx-client-gw with UTC-aware times")
    return stamp.astimezone(UTC)


class OkxCandles(Protocol):
    """The part of okx_client_gw's MarketDataService this adapter uses."""

    async def get_candles(
        self, inst_id: str, bar: Any, *, start_date: datetime | None = None, end_date: datetime | None = None
    ) -> list[Any]: ...


class OkxTickers(Protocol):
    def stream_tickers(self, inst_id: str | None = None) -> AsyncIterator[Any]: ...


class OkxCandleFeed:
    source = Source.OKX

    def __init__(
        self, connect: Callable[[], AbstractAsyncContextManager[OkxCandles]], bar_type: Callable[[str], Any] = str
    ) -> None:
        self._connect = connect
        self._bar = bar_type
        self._stack: AsyncExitStack | None = None
        self._service: OkxCandles | None = None

    async def close(self) -> None:
        if self._stack is not None:
            stack, self._stack, self._service = self._stack, None, None
            await stack.aclose()

    async def fetch(self, key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult:
        interval = key.interval
        if self._service is None:
            self._stack = AsyncExitStack()
            self._service = await self._stack.enter_async_context(self._connect())
        try:
            raw = await self._service.get_candles(
                key.instrument, self._bar(BARS[interval]), start_date=start, end_date=end
            )
        except Exception:
            await self.close()
            raise
        found: dict[datetime, Candle] = {}
        for c in raw:
            stamp = _utc(c.timestamp)
            # Only confirmed (closed) candles inside the range; OKX returns the open one too.
            if not c.confirm or not (start <= stamp < end) or stamp + interval.delta > now:
                continue
            found[stamp] = Candle(
                asset=key.asset,
                interval=interval,
                period_start=stamp,
                open=c.open,
                high=c.high,
                low=c.low,
                close=c.close,
                volume=c.volume,
                source=Source.OKX,
            )
        expected = [s for s in interval.starts(start, end) if s + interval.delta <= now]
        return FetchResult([found[k] for k in sorted(found)], [s for s in expected if s not in found])


class OkxQuoteFeed:
    """One ticker subscription per instrument, merged. The ticker's millisecond `ts` orders messages."""

    source = Source.OKX

    def __init__(
        self,
        connect: Callable[[], AbstractAsyncContextManager[OkxTickers]],
        instruments: Callable[[], Mapping[Asset, str]],
    ) -> None:
        self._connect = connect
        self._instruments = instruments

    async def quotes(self) -> AsyncIterator[Quote]:
        queue: asyncio.Queue[Quote] = asyncio.Queue(maxsize=256)

        async def pump(asset: Asset, instrument: str) -> None:
            async with self._connect() as stream:
                async for ticker in stream.stream_tickers(instrument):
                    event_time = _utc(ticker.ts)
                    await queue.put(
                        Quote(
                            asset=asset,
                            source=Source.OKX,
                            bid=ticker.bid_px,
                            ask=ticker.ask_px,
                            event_time=event_time,
                            ingestion_time=datetime.now(UTC),
                            source_sequence=int(event_time.timestamp() * 1000),
                            last_trade_price=ticker.last,
                            last_trade_time=event_time,
                        )
                    )
            raise ConnectionError(f"OKX ticker stream for {asset} ended")

        async with asyncio.TaskGroup() as group:
            for asset, instrument in self._instruments().items():
                group.create_task(pump(asset, instrument))
            while True:
                yield await queue.get()
