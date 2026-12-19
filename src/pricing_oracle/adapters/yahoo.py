"""Yahoo daily bars through yfinance-client-gw (H2). Not a licensed feed: demonstration use (contract §5)."""

from __future__ import annotations

from datetime import date

from yfinance_client_gw import YahooChartClient

from ..domain.prices import Source
from ..domain.tradfi import TradFiCandle


class YahooTradFiFeed:
    source = Source.YAHOO

    def __init__(self, client: YahooChartClient | None = None) -> None:
        self._client = client or YahooChartClient()
        self._open = False

    async def fetch(self, instrument: str, first: date, last: date) -> list[TradFiCandle]:
        if not self._open:
            await self._client.__aenter__()
            self._open = True
        series = await self._client.get_daily(instrument, first, last)
        return [
            TradFiCandle(
                instrument=instrument,
                session=bar.session,
                open=bar.open,
                high=bar.high,
                low=bar.low,
                close=bar.close,
                volume=bar.volume,
                source=Source.YAHOO,
            )
            for bar in series.bars
        ]
