"""Provider bars into candles. A bar that breaks a candle's rules counts as missing, so it cannot block its series."""

from __future__ import annotations

import logging
from datetime import datetime
from decimal import Decimal
from typing import Protocol

from ..domain.candles import Candle, SeriesKey

log = logging.getLogger(__name__)


class RawBar(Protocol):
    @property
    def open(self) -> Decimal: ...
    @property
    def high(self) -> Decimal: ...
    @property
    def low(self) -> Decimal: ...
    @property
    def close(self) -> Decimal: ...
    @property
    def volume(self) -> Decimal | None: ...


def to_candle(key: SeriesKey, start: datetime, bar: RawBar) -> Candle | None:
    try:
        return Candle(
            asset=key.asset,
            interval=key.interval,
            period_start=start,
            open=bar.open,
            high=bar.high,
            low=bar.low,
            close=bar.close,
            volume=bar.volume,
            source=key.provider,
        )
    except ValueError as exc:
        log.error("%s sent a bad %s bar for %s at %s: %s", key.provider, key.interval, key.instrument, start, exc)
        return None
