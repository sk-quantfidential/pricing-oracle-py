"""OKX and Deribit adapters against fake gateway services (no network)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from pricing_oracle.adapters.deribit import DeribitIndexQuoteFeed
from pricing_oracle.adapters.okx import OkxCandleFeed, OkxQuoteFeed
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
    # The stream then ends, which the feed reports as a dropped connection so the publisher resubscribes.
    with pytest.raises(ExceptionGroup) as raised:
        await anext(quotes)
    assert raised.group_contains(ConnectionError)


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
