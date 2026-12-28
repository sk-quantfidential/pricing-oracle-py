"""Stored candles on the historic path, with backfill and gaps (contract H1, §3.1, §3.2)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum

from .prices import Asset, Source

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MAX_CANDLES_PER_CALL = 2000


class Interval(StrEnum):
    HOUR = "1h"
    DAY = "1d"

    @property
    def delta(self) -> timedelta:
        return timedelta(hours=1) if self is Interval.HOUR else timedelta(days=1)

    def floor(self, moment: datetime) -> datetime:
        return EPOCH + ((moment - EPOCH) // self.delta) * self.delta

    def ceil(self, moment: datetime) -> datetime:
        start = self.floor(moment)
        return start if start == moment else start + self.delta

    def starts(self, start: datetime, end: datetime) -> list[datetime]:
        """Interval starts in [start, end)."""
        moments = []
        moment = self.ceil(start)
        while moment < end:
            moments.append(moment)
            moment += self.delta
        return moments


class ChangeReason(StrEnum):
    CLOSED = "CLOSED"
    REPAIRED = "REPAIRED"
    CORRECTED = "CORRECTED"
    LOADED = "LOADED"


@dataclass(frozen=True)
class BarChanged:
    """Contract E4: bars of a curated series were stored. A hint to read them; it carries no prices."""

    asset: Asset
    policy: str
    interval: Interval
    period_start: datetime
    version: int
    period_end: datetime
    reason: ChangeReason


class GapReason(StrEnum):
    NO_SOURCE = "no_source"
    VENUE_OUTAGE = "venue_outage"


@dataclass(frozen=True)
class Candle:
    asset: Asset
    interval: Interval
    period_start: datetime
    open: Decimal | None
    high: Decimal | None
    low: Decimal | None
    close: Decimal | None
    volume: Decimal | None
    source: Source | None
    backfilled: bool = False
    gap_reason: GapReason | None = None
    version: int = 1  # 0: a gap shown in an answer but not stored
    corrected: bool = False
    recorded_at: datetime | None = None
    # Set only on a calculated candle (contract §3.5): its algorithm, and the start of the market bar it comes from.
    calculation: str | None = None
    based_on: datetime | None = None

    @property
    def calculated(self) -> bool:
        return self.calculation is not None

    @property
    def period_end(self) -> datetime:
        return self.period_start + self.interval.delta

    @property
    def is_gap(self) -> bool:
        return self.gap_reason is not None

    def __post_init__(self) -> None:
        prices = (self.open, self.high, self.low, self.close)
        if self.is_gap:
            if any(p is not None for p in prices) or self.backfilled:
                raise ValueError("A gap has no prices and is not a backfill")
            return
        if (self.source is None) != self.calculated or any(p is None or p <= 0 for p in prices):
            raise ValueError("A candle needs four positive prices, and either a source or a calculation")
        o, h, low, c = (p for p in prices if p is not None)
        if not (low <= min(o, c) and h >= max(o, c)):
            raise ValueError("Candle high and low must bound open and close")

    @classmethod
    def gap(cls, asset: Asset, interval: Interval, period_start: datetime, reason: GapReason) -> Candle:
        return cls(asset, interval, period_start, None, None, None, None, None, None, gap_reason=reason)

    def same_bar(self, other: Candle) -> bool:
        return (
            self.source,
            self.open,
            self.high,
            self.low,
            self.close,
            self.volume,
            self.backfilled,
            self.gap_reason,
            self.calculation,
            self.based_on,
        ) == (
            other.source,
            other.open,
            other.high,
            other.low,
            other.close,
            other.volume,
            other.backfilled,
            other.gap_reason,
            other.calculation,
            other.based_on,
        )


@dataclass(frozen=True)
class SeriesKey:
    """One provider's bars for one asset and interval."""

    provider: Source
    asset: Asset
    instrument: str
    interval: Interval


@dataclass(frozen=True)
class MissingBar:
    """A closed interval the provider has not delivered, and since when we have been waiting."""

    period_start: datetime
    first_seen: datetime


def latest_event_time(candles: list[Candle]) -> datetime | None:
    """`period_end` of the last candle with a market price. Freshness runs from the close (contract §2)."""
    for candle in reversed(candles):
        if candle.source is not None:
            return candle.period_end
    return None
