"""Candles calculated where no provider has one (contract §3.5). Kept apart from market data and always marked."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from .candles import Candle, Interval
from .prices import Asset

# Change the name whenever the result changes: stored candles made under another name are calculated again (CC-05).
ALGORITHM = "flat-last-close-v1"


@dataclass(frozen=True)
class SeriesRef:
    """One series whose holes are filled: a policy's, or one provider's instrument."""

    name: str
    asset: Asset
    interval: Interval


def fill(ref: SeriesRef, market: Iterable[Candle], end: datetime) -> list[Candle]:
    """A candle for each period before `end` that has none in `market`, after the first: flat at the last close."""
    filled: list[Candle] = []
    last: Candle | None = None
    bars = sorted(market, key=lambda c: c.period_start)
    for following in [*bars, None]:
        until = end if following is None else following.period_start
        if last is not None:
            filled += [_flat(ref, last, start) for start in ref.interval.starts(last.period_end, until)]
        last = following
    return filled


def _flat(ref: SeriesRef, last: Candle, start: datetime) -> Candle:
    close = last.close
    return Candle(
        ref.asset,
        ref.interval,
        start,
        open=close,
        high=close,
        low=close,
        close=close,
        volume=Decimal(0),
        source=None,
        calculation=ALGORITHM,
        based_on=last.period_start,
    )


def overlay(market: Sequence[Candle], calculated: Sequence[Candle]) -> list[Candle]:
    """One series: a market bar wherever there is one (CC-04), and a calculated candle elsewhere."""
    merged = {c.period_start: c for c in calculated} | {c.period_start: c for c in market}
    return [merged[start] for start in sorted(merged)]
