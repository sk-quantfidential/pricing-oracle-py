"""Synthetic prices for development and tests without a network (service spec §5.1). Never used outside DEVELOPMENT.

A price is a fixed function of asset and time, so live prices, bars and restarts agree with each other.
"""

from __future__ import annotations

import asyncio
import math
import zlib
from collections.abc import AsyncIterator, Callable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from ..application.ports import Clock, FetchResult
from ..domain.candles import Candle, SeriesKey
from ..domain.catalogue import HOUSE, SYNTHETIC_HOUSE, MarketConfig
from ..domain.prices import Asset, Quote, Source

# Rough levels, so screens look plausible. Any other asset gets 10.
LEVELS = {"BTC": 50000, "ETH": 1600, "SOL": 60, "ZEC": 800, "TAO": 180, "HYPE": 70, "VVV": 30}
# (period in hours, amplitude): slow swings, a daily cycle and movement within the minute.
WAVES = ((2203.0, 0.25), (167.0, 0.06), (23.0, 0.02), (1.7, 0.004), (0.011, 0.0004))
SAMPLES = 8
FIRST_DATE = datetime(2015, 1, 1, tzinfo=UTC)


def with_synthetic(config: MarketConfig) -> MarketConfig:
    """The configuration with a synthetic instrument for every asset and the `synthetic-house` policy."""
    data = config.model_dump(mode="json")
    symbols = [a["symbol"] for a in data["assets"]]
    for asset in data["assets"]:
        asset["instruments"].append(
            {
                "provider": Source.SYNTHETIC,
                "instrument": f"SYNTHETIC-{asset['symbol']}",
                "quote": "USD",
                "live": True,
                "history": True,
            }
        )
    everywhere = {symbol: [Source.SYNTHETIC] for symbol in symbols}
    house = next(p for p in data["policies"] if p["policy_id"] == HOUSE)
    data["policies"].append(
        {
            **house,
            "policy_id": SYNTHETIC_HOUSE,
            "version": 1,
            "freshness_seconds_by_asset": {},
            "live_providers": everywhere,
            "history_providers": everywhere,
        }
    )
    return MarketConfig.model_validate(data)


def price_at(asset: Asset, moment: datetime) -> Decimal:
    hours = moment.timestamp() / 3600
    phase = zlib.crc32(asset.encode()) / 2**32 * math.tau
    swing = sum(size * math.sin(math.tau * hours / period + phase * n) for n, (period, size) in enumerate(WAVES, 1))
    level = LEVELS.get(asset, 10)
    return Decimal(level * math.exp(swing)).quantize(Decimal("0.01") if level >= 1000 else Decimal("0.0001"))


class SyntheticCandleFeed:
    source = Source.SYNTHETIC

    async def fetch(self, key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult:
        delta = key.interval.delta
        starts = [s for s in key.interval.starts(start, end) if s + delta <= now]
        return FetchResult([_bar(key, s, s + delta) for s in starts], [])

    async def first_date(self, key: SeriesKey, now: datetime) -> datetime | None:
        return FIRST_DATE

    async def forming(self, key: SeriesKey, now: datetime) -> Candle | None:
        start = key.interval.floor(now)
        return _bar(key, start, now) if now > start else None


def _bar(key: SeriesKey, start: datetime, end: datetime) -> Candle:
    prices = [price_at(key.asset, start + (end - start) * n / SAMPLES) for n in range(SAMPLES + 1)]
    return Candle(
        asset=key.asset,
        interval=key.interval,
        period_start=start,
        open=prices[0],
        high=max(prices),
        low=min(prices),
        close=prices[-1],
        volume=Decimal(int((end - start) / timedelta(seconds=36))),
        source=Source.SYNTHETIC,
    )


class SyntheticQuoteFeed:
    source = Source.SYNTHETIC

    def __init__(
        self, instruments: Callable[[], Mapping[Asset, str]], clock: Clock, *, every_seconds: float = 1.0
    ) -> None:
        self._instruments = instruments
        self._clock = clock
        self._every = every_seconds

    async def quotes(self) -> AsyncIterator[Quote]:
        while True:
            for asset in self._instruments():
                now = self._clock.now()
                price = price_at(asset, now)
                yield Quote(
                    asset=asset,
                    source=Source.SYNTHETIC,
                    bid=price,
                    ask=price,
                    event_time=now,
                    ingestion_time=now,
                    source_sequence=int(now.timestamp() * 1000),
                    last_trade_price=price,
                    last_trade_time=now,
                )
            await asyncio.sleep(self._every)
