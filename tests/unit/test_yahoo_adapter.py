"""Yahoo adapter: gateway bars become trad-fi candles from source yahoo (no network)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from yfinance_client_gw import DailyBar, DailySeries

from pricing_oracle.adapters.yahoo import YahooTradFiFeed
from pricing_oracle.domain.prices import Source


class FakeChartClient:
    def __init__(self) -> None:
        self.entered = 0

    async def __aenter__(self) -> FakeChartClient:
        self.entered += 1
        return self

    async def get_daily(self, symbol: str, first: date, last: date) -> DailySeries:
        p = Decimal("52.37")
        day = date(2026, 12, 14)
        return DailySeries(symbol, "USD", "America/New_York", (DailyBar(symbol, day, p, p, p, p, None),), ())


async def test_bars_map_to_candles_and_the_client_opens_once() -> None:
    client = FakeChartClient()
    feed = YahooTradFiFeed(client)  # type: ignore[arg-type]
    [candle] = await feed.fetch("IBIT", date(2026, 12, 14), date(2026, 12, 14))
    await feed.fetch("IBIT", date(2026, 12, 14), date(2026, 12, 14))
    assert (candle.instrument, candle.session, candle.close, candle.source) == (
        "IBIT",
        date(2026, 12, 14),
        Decimal("52.37"),
        Source.YAHOO,
    )
    assert candle.volume is None and client.entered == 1
