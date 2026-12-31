"""Trad-fi daily candles (contract H2) and the exchange calendar that says which sessions should exist.

Until Reference Data holds exchange calendars, every MVP instrument uses the NYSE calendar built from its published
holiday rules (contract v0.2.1). One-off closures are not in the rules and show as gaps.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from functools import lru_cache
from zoneinfo import ZoneInfo

from .candles import GapReason
from .prices import Source

NEW_YORK = ZoneInfo("America/New_York")
SESSION_CLOSE = time(16, 0)
DEFAULT_INSTRUMENTS = {"IBIT": "USD", "ETHA": "USD", "^GSPC": "USD", "^VIX": "USD", "DX-Y.NYB": "USD", "^IRX": "USD"}
# Yields in percent, not prices: they can be zero or negative (contract H2).
YIELDS = frozenset({"^IRX"})


def _easter(year: int) -> date:
    """Gregorian Easter Sunday (anonymous Gregorian algorithm)."""
    a, b, c = year % 19, year // 100, year % 100
    d, e = b // 4, b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = c // 4, c % 4
    m = (32 + 2 * e + 2 * i - h - k) % 7
    n = (a + 11 * h + 22 * m) // 451
    month = (h + m - 7 * n + 114) // 31
    day = (h + m - 7 * n + 114) % 31 + 1
    return date(year, month, day)


def _nth_weekday(year: int, month: int, weekday: int, n: int) -> date:
    first = date(year, month, 1)
    return first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    last = date(year + month // 12, month % 12 + 1, 1) - timedelta(days=1)
    return last - timedelta(days=(last.weekday() - weekday) % 7)


def _observed(day: date, *, saturday_to_friday: bool = True) -> date | None:
    if day.weekday() == 5:
        return day - timedelta(days=1) if saturday_to_friday else None
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day


@lru_cache(maxsize=64)
def nyse_holidays(year: int) -> frozenset[date]:
    mon, thu = 0, 3
    days: list[date | None] = [
        # NYSE does not close on Friday 31 December for a Saturday New Year's Day.
        _observed(date(year, 1, 1), saturday_to_friday=False),
        _nth_weekday(year, 1, mon, 3),  # Martin Luther King Jr. Day
        _nth_weekday(year, 2, mon, 3),  # Washington's Birthday
        _easter(year) - timedelta(days=2),  # Good Friday
        _last_weekday(year, 5, mon),  # Memorial Day
        _observed(date(year, 6, 19)) if year >= 2022 else None,  # Juneteenth
        _observed(date(year, 7, 4)),
        _nth_weekday(year, 9, mon, 1),  # Labor Day
        _nth_weekday(year, 11, thu, 4),  # Thanksgiving
        _observed(date(year, 12, 25)),
    ]
    return frozenset(d for d in days if d is not None and d.year == year)


class NyseCalendar:
    def is_session(self, day: date) -> bool:
        return day.weekday() < 5 and day not in nyse_holidays(day.year)

    def close(self, day: date) -> datetime:
        return datetime.combine(day, SESSION_CLOSE, tzinfo=NEW_YORK).astimezone(UTC)

    def sessions(self, first: date, last: date) -> list[date]:
        """Sessions from `first` to `last`, both included."""
        out, day = [], first
        while day <= last:
            if self.is_session(day):
                out.append(day)
            day += timedelta(days=1)
        return out

    def next_session(self, day: date) -> date:
        day += timedelta(days=1)
        while not self.is_session(day):
            day += timedelta(days=1)
        return day

    def last_closed_session(self, now: datetime) -> date:
        day = now.astimezone(NEW_YORK).date()
        while not (self.is_session(day) and self.close(day) <= now):
            day -= timedelta(days=1)
        return day


def session_start(day: date) -> datetime:
    """A daily candle's `period_start`: the session date at 00:00 UTC (contract v0.2.1)."""
    return datetime.combine(day, time(), tzinfo=UTC)


@dataclass(frozen=True)
class TradFiCandle:
    instrument: str
    session: date
    open: Decimal | None
    high: Decimal | None
    low: Decimal | None
    close: Decimal | None
    volume: Decimal | None
    source: Source | None
    gap_reason: GapReason | None = None
    version: int = 1

    @property
    def is_gap(self) -> bool:
        return self.gap_reason is not None

    @property
    def period_start(self) -> datetime:
        return session_start(self.session)

    def __post_init__(self) -> None:
        prices = (self.open, self.high, self.low, self.close)
        if self.is_gap:
            if any(p is not None for p in prices):
                raise ValueError("A gap has no prices")
            return
        if self.source is None or any(p is None for p in prices):
            raise ValueError("A candle needs a source and four values")
        if self.instrument not in YIELDS and any(p is not None and p <= 0 for p in prices):
            raise ValueError("Prices must be positive")
        o, h, low, c = (p for p in prices if p is not None)
        if not (low <= min(o, c) and h >= max(o, c)):
            raise ValueError("Candle high and low must bound open and close")

    @classmethod
    def gap(cls, instrument: str, session: date) -> TradFiCandle:
        return cls(instrument, session, None, None, None, None, None, None, gap_reason=GapReason.NO_SOURCE)

    def same_bar(self, other: TradFiCandle) -> bool:
        fields = ("source", "open", "high", "low", "close", "volume", "gap_reason")
        return all(getattr(self, f) == getattr(other, f) for f in fields)
