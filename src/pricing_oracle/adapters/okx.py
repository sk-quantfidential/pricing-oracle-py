"""OKX through okx-client-gw: confirmed spot candles (historic path) and tickers (event path).

USDT quotes are treated as USD (contract v0.2.0 §5). Daily bars use OKX's UTC-aligned `1Dutc`, because plain `1D`
aligns to Hong Kong midnight. Connections are opened by the adapters: the candle feed opens its HTTP client on first
use and reopens it after a failure; each `quotes()` call opens one ticker connection per asset, so the publisher's
resubscribe reconnects.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager, AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from ..application.ports import FetchResult
from ..domain.candles import Candle, Interval, SeriesKey
from ..domain.prices import Asset, Quote, Source
from .bars import to_candle

log = logging.getLogger(__name__)

OKX_UNKNOWN_INSTRUMENT = "51001"
BARS = {Interval.HOUR: "1H", Interval.DAY: "1Dutc"}
MONTH = "1Mutc"
OPENED = datetime(2017, 1, 1, tzinfo=UTC)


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
        # One read at a time: a read that fails closes the client, which must not be in use by another.
        self._turn = asyncio.Lock()

    async def close(self) -> None:
        if self._stack is not None:
            stack, self._stack, self._service = self._stack, None, None
            await stack.aclose()

    async def fetch(self, key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult:
        interval = key.interval
        raw = await self._read(key, BARS[interval], start, end)
        found: dict[datetime, Candle] = {}
        for c in raw:
            stamp = _utc(c.timestamp)
            # Only confirmed (closed) candles inside the range; OKX returns the open one too.
            if not c.confirm or not (start <= stamp < end) or stamp + interval.delta > now:
                continue
            if candle := to_candle(key, stamp, c):
                found[stamp] = candle
        expected = [s for s in interval.starts(start, end) if s + interval.delta <= now]
        return FetchResult([found[k] for k in sorted(found)], [s for s in expected if s not in found])

    async def first_date(self, key: SeriesKey, now: datetime) -> datetime | None:
        """The first monthly bar gives the month, and the daily bars of that month give the day."""
        months = [_utc(c.timestamp) for c in await self._read(key, MONTH, OPENED, now)]
        if not months:
            return None
        month = min(months)
        days = [_utc(c.timestamp) for c in await self._read(key, BARS[Interval.DAY], month, month + timedelta(days=31))]
        return min(days, default=month)

    async def forming(self, key: SeriesKey, now: datetime) -> Candle | None:
        start = key.interval.floor(now)
        raw = await self._read(key, BARS[key.interval], start, start + key.interval.delta)
        return next((to_candle(key, start, c) for c in raw if _utc(c.timestamp) == start), None)

    async def _read(self, key: SeriesKey, bar: str, start: datetime, end: datetime) -> list[Any]:
        async with self._turn:
            if self._service is None:
                self._stack = AsyncExitStack()
                self._service = await self._stack.enter_async_context(self._connect())
            try:
                return await self._service.get_candles(key.instrument, self._bar(bar), start_date=start, end_date=end)
            except Exception:
                await self.close()
                raise


class OkxInstruments(Protocol):
    async def get_instrument(self, inst_type: Any, inst_id: str) -> Any: ...


class OkxInstrumentChecker:
    """Catalogue AC-05 for OKX spot markets."""

    def __init__(self, connect: Callable[[], AbstractAsyncContextManager[OkxInstruments]], spot: Any = "SPOT") -> None:
        self._connect = connect
        self._spot = spot

    async def problem(self, instrument: str) -> str | None:
        async with self._connect() as service:
            try:
                found = await service.get_instrument(self._spot, instrument)
            except Exception as exc:
                if getattr(exc, "code", None) == OKX_UNKNOWN_INSTRUMENT:
                    return "OKX does not list it"
                raise
        return None if found.state == "live" else f"OKX reports it {found.state}"


class OkxQuoteFeed:
    """One ticker subscription per market that can be used now, merged; `ts` in milliseconds orders messages.

    Each market reconnects on its own, so one that OKX refuses does not cut the others off. The feed ends when the set
    of usable markets changes, and the publisher subscribes again.
    """

    source = Source.OKX

    def __init__(
        self,
        connect: Callable[[], AbstractAsyncContextManager[OkxTickers]],
        instruments: Callable[[], Mapping[Asset, str]],
        *,
        retry_seconds: float = 5.0,
    ) -> None:
        self._connect = connect
        self._instruments = instruments
        self._retry = retry_seconds

    async def quotes(self) -> AsyncIterator[Quote]:
        instruments = dict(self._instruments())
        queue: asyncio.Queue[Quote] = asyncio.Queue(maxsize=256)
        pumps = [asyncio.create_task(self._pump(asset, name, queue)) for asset, name in instruments.items()]
        try:
            while instruments and self._instruments() == instruments:
                try:
                    quote = await asyncio.wait_for(queue.get(), self._retry)
                except TimeoutError:
                    continue
                yield quote
        finally:
            for pump in pumps:
                pump.cancel()
            await asyncio.gather(*pumps, return_exceptions=True)

    async def _pump(self, asset: Asset, instrument: str, queue: asyncio.Queue[Quote]) -> None:
        while True:
            try:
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
                log.warning("OKX ticker stream for %s ended; reconnecting", instrument)
            except Exception as exc:
                log.warning("OKX ticker stream for %s failed; reconnecting: %s", instrument, exc)
            await asyncio.sleep(self._retry)
