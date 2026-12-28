"""Ports the use cases depend on. Gateway adapters, the candle store and the clock implement them."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Protocol

from ..domain.calculated import SeriesRef
from ..domain.candles import Candle, Interval, MissingBar, SeriesKey
from ..domain.prices import Asset, Quote, Source
from ..domain.tradfi import TradFiCandle


class Clock(Protocol):
    def now(self) -> datetime: ...


class QuoteFeed(Protocol):
    """A venue's live best bid and offer (event path), through its market-data gateway."""

    @property
    def source(self) -> Source: ...

    def quotes(self) -> AsyncIterator[Quote]: ...


@dataclass(frozen=True)
class FetchResult:
    candles: list[Candle]
    missing: list[datetime]


class CandleFeed(Protocol):
    """A venue's candles (historic path). `missing` lists closed intervals the venue did not return."""

    @property
    def source(self) -> Source: ...

    async def fetch(self, key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult: ...

    async def first_date(self, key: SeriesKey, now: datetime) -> datetime | None:
        """The first day the provider has bars for, or None when it has none at all. Raises when it did not answer."""
        ...

    async def forming(self, key: SeriesKey, now: datetime) -> Candle | None:
        """The provider's own unfinished bar, or None when it has none yet."""
        ...


class InstrumentChecker(Protocol):
    async def problem(self, instrument: str) -> str | None:
        """Why the instrument cannot be used, or None when it can. Raises when the provider did not answer."""
        ...


@dataclass(frozen=True)
class LoadState:
    """The one unbroken range of a provider's series that it has been asked for, bars or not.

    `complete` once the first load has caught up with the clock.
    """

    loaded_from: datetime
    loaded_to: datetime
    complete: bool
    # When bars missing for longer than the hourly retries last were asked for again.
    gaps_checked: datetime | None = None


@dataclass(frozen=True)
class FirstDate:
    """Where a provider's history of an instrument begins, and when the provider was asked."""

    day: datetime
    found_at: datetime


@dataclass(frozen=True)
class Around:
    """Period starts of the market bars on each side of a range. None where there is none."""

    before: datetime | None
    after: datetime | None


class CandleStore(Protocol):
    """Two append-only layers: provider bars as received, and curated bars per policy (contract §3.2).

    A changed bar is a new version. `known_at` reads the versions recorded by that time.
    """

    async def put_provider(self, key: SeriesKey, candles: Sequence[Candle], recorded_at: datetime) -> int:
        """Store bars that differ from their latest version. Returns how many were stored."""
        ...

    async def provider_bars(
        self, key: SeriesKey, start: datetime, end: datetime, known_at: datetime | None = None
    ) -> list[Candle]: ...

    async def first_provider_bar(self, key: SeriesKey) -> datetime | None: ...

    async def provider_around(self, key: SeriesKey, start: datetime, end: datetime) -> Around:
        """The nearest bars before `start` and from `end` on."""
        ...

    async def curated_around(
        self, policy: str, asset: Asset, interval: Interval, start: datetime, end: datetime
    ) -> Around: ...

    async def put_calculated(self, ref: SeriesRef, candles: Sequence[Candle], recorded_at: datetime) -> list[Candle]:
        """Store candles that differ from their latest version. Returns the versions stored."""
        ...

    async def calculated_bars(
        self, ref: SeriesRef, start: datetime, end: datetime, known_at: datetime | None = None
    ) -> list[Candle]: ...

    async def outdated_calculations(self, ref: SeriesRef, algorithm: str) -> tuple[datetime, datetime] | None:
        """First and last period whose latest version was made by another algorithm."""
        ...

    async def put_curated(self, policy: str, candles: Sequence[Candle], recorded_at: datetime) -> int: ...

    async def curated_bars(
        self,
        policy: str,
        asset: Asset,
        interval: Interval,
        start: datetime,
        end: datetime,
        known_at: datetime | None = None,
    ) -> list[Candle]: ...

    async def first_date(self, key: SeriesKey) -> FirstDate | None: ...

    async def set_first_date(self, key: SeriesKey, first: FirstDate) -> None: ...

    async def load_state(self, key: SeriesKey, default_from: datetime) -> LoadState | None:
        """`default_from` is where a load recorded before `loaded_from` was kept is taken to have started."""
        ...

    async def set_load_state(self, key: SeriesKey, state: LoadState) -> None: ...

    async def add_missing(self, key: SeriesKey, bars: Sequence[MissingBar]) -> None:
        """Record missing bars; keeps the first `first_seen` of one already recorded."""
        ...

    async def missing(self, key: SeriesKey) -> list[MissingBar]: ...

    async def resolve_missing(self, key: SeriesKey, period_starts: Sequence[datetime]) -> None: ...


class TradFiFeed(Protocol):
    """A trad-fi source's daily bars (H2). Sessions it did not return are simply absent."""

    async def fetch(self, instrument: str, first: date, last: date) -> list[TradFiCandle]: ...


class TradFiStore(Protocol):
    """Append-only, like CandleStore, keyed by instrument and session."""

    async def put_tradfi(self, candle: TradFiCandle) -> TradFiCandle | None: ...

    async def latest_tradfi(self, instrument: str, first: date, last: date) -> list[TradFiCandle]: ...

    async def last_tradfi_session(self, instrument: str) -> date | None: ...
