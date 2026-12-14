from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.ports import FetchResult
from pricing_oracle.domain.candles import Candle, Interval
from pricing_oracle.domain.prices import Asset, Quote, Source

T0 = datetime(2026, 12, 14, 9, 0, tzinfo=UTC)
HOUR = timedelta(hours=1)


class FakeClock:
    def __init__(self, now: datetime = T0) -> None:
        self.current = now

    def now(self) -> datetime:
        return self.current

    def advance(self, **kwargs: float) -> None:
        self.current += timedelta(**kwargs)


def quote(
    source: Source = Source.DERIBIT,
    mid: str = "95000",
    *,
    asset: Asset = Asset.BTC,
    at: datetime = T0,
    seq: int = 1,
) -> Quote:
    price = Decimal(mid)
    return Quote(asset, source, price - 1, price + 1, at, at, seq)


def bar(start: datetime, source: Source = Source.COINBASE, close: str = "100", *, asset: Asset = Asset.BTC) -> Candle:
    price = Decimal(close)
    return Candle(asset, Interval.HOUR, start, price, price, price, price, Decimal("1.5"), source)


@dataclass
class FakeCandleFeed:
    """Serves the bars it holds; reports closed hours it does not hold as missing."""

    source: Source
    bars: dict[datetime, Candle] = field(default_factory=dict)
    fail: bool = False
    calls: int = 0

    def hold(self, *starts: datetime, close: str = "100") -> None:
        for start in starts:
            self.bars[start] = bar(start, self.source, close)

    async def fetch(
        self, asset: Asset, interval: Interval, start: datetime, end: datetime, now: datetime
    ) -> FetchResult:
        self.calls += 1
        if self.fail:
            raise ConnectionError("down")
        starts = [s for s in interval.starts(start, end) if s + interval.delta <= now]
        return FetchResult(
            candles=[self.bars[s] for s in starts if s in self.bars],
            missing=[s for s in starts if s not in self.bars],
        )


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store() -> Iterator[SqliteCandleStore]:
    s = SqliteCandleStore(":memory:")
    yield s
    s.close()
