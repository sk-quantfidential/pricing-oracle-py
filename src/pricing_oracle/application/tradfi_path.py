"""H2 GetTradFiSeries: daily trad-fi candles from Yahoo, with closed sessions skipped and missing sessions as gaps."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timedelta

from ..domain.candles import MAX_CANDLES_PER_CALL
from ..domain.tradfi import NyseCalendar, TradFiCandle
from .historic_path import RangeTooLong, SourceUnavailable
from .ports import Clock, TradFiFeed, TradFiStore

log = logging.getLogger(__name__)

# Re-read this many recent days on every ingest, so a session Yahoo filled late is picked up.
REFETCH_DAYS = 7


class UnknownInstrument(ValueError):
    """Not on the trad-fi allowlist (Reference Data stand-in)."""


@dataclass(frozen=True)
class TradFiSeries:
    instrument: str
    currency: str
    candles: list[TradFiCandle]
    latest_event_time: datetime | None
    stale: bool


class TradFiService:
    def __init__(
        self,
        feed: TradFiFeed,
        store: TradFiStore,
        clock: Clock,
        instruments: dict[str, str],
        *,
        calendar: NyseCalendar | None = None,
        history_start: date = date(2020, 1, 1),
    ) -> None:
        self._feed, self._store, self._clock = feed, store, clock
        self._instruments = dict(instruments)
        self._calendar = calendar or NyseCalendar()
        self._history_start = history_start

    @property
    def instruments(self) -> list[str]:
        return list(self._instruments)

    def _check(self, instrument: str) -> str:
        if instrument not in self._instruments:
            raise UnknownInstrument(f"{instrument!r} is not on the trad-fi allowlist")
        return self._instruments[instrument]

    async def ingest(self, instrument: str) -> int:
        """Fetch closed sessions not yet stored (and the last few days again). Returns new versions stored."""
        self._check(instrument)
        last = self._calendar.last_closed_session(self._clock.now())
        stored = await self._store.last_tradfi_session(instrument)
        first = self._history_start if stored is None else max(self._history_start, stored - timedelta(REFETCH_DAYS))
        if first > last:
            return 0
        written = 0
        for candle in await self._feed.fetch(instrument, first, last):
            # Only closed trading sessions count; Yahoo's bar for a session in progress is not used.
            if candle.instrument != instrument:
                raise ValueError(f"Feed returned {candle.instrument!r} for {instrument!r}")
            if candle.session > last or not self._calendar.is_session(candle.session):
                continue
            if await self._store.put_tradfi(candle) is not None:
                written += 1
        return written

    async def series(self, instrument: str, start: datetime, end: datetime | None) -> TradFiSeries:
        """Sessions whose `period_start` (session date 00:00 UTC) is in [start, end)."""
        currency = self._check(instrument)
        if start.tzinfo is None or (end is not None and end.tzinfo is None):
            raise ValueError("from and to must carry a UTC offset")
        last_closed = self._calendar.last_closed_session(self._clock.now())
        first_day = start.date() if start.time() == datetime.min.time() else start.date() + timedelta(days=1)
        last_day = last_closed if end is None else min(last_closed, (end - timedelta(microseconds=1)).date())
        if end is not None and end <= start:
            raise ValueError("from must be before to")
        sessions = self._calendar.sessions(first_day, last_day) if first_day <= last_day else []
        if len(sessions) > MAX_CANDLES_PER_CALL:
            raise RangeTooLong(f"At most {MAX_CANDLES_PER_CALL} sessions per call")
        try:
            stored = {c.session: c for c in await self._store.latest_tradfi(instrument, first_day, last_day)}
        except Exception as exc:
            raise SourceUnavailable("Candle store unavailable") from exc
        candles = [stored.get(day) or TradFiCandle.gap(instrument, day) for day in sessions]
        latest = await self._store.last_tradfi_session(instrument)
        return TradFiSeries(
            instrument=instrument,
            currency=currency,
            candles=candles,
            latest_event_time=None if latest is None else self._calendar.close(latest),
            stale=self._stale(latest),
        )

    def _stale(self, latest: date | None) -> bool:
        """Stale once the first session after the latest candle closed more than a day ago (contract H2)."""
        if latest is None:
            return True
        due = self._calendar.close(self._calendar.next_session(latest)) + timedelta(days=1)
        return self._clock.now() >= due
