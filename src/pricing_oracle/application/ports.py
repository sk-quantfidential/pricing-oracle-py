"""Ports the use cases depend on. Gateway adapters, the candle store and the clock implement them."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from ..domain.candles import Candle, Interval, MissingBar
from ..domain.prices import Asset, Quote, Source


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

    async def fetch(
        self, asset: Asset, interval: Interval, start: datetime, end: datetime, now: datetime
    ) -> FetchResult: ...


class CandleStore(Protocol):
    """Append-only: a changed bar is a new version; nothing is updated or deleted."""

    async def put(self, candle: Candle) -> Candle | None:
        """Store the bar as a new version if it differs from the latest one. Returns the stored version, or None."""
        ...

    async def latest(self, asset: Asset, interval: Interval, start: datetime, end: datetime) -> list[Candle]: ...

    async def last_period_start(self, asset: Asset, interval: Interval) -> datetime | None: ...

    async def versions(self, asset: Asset, interval: Interval, period_start: datetime) -> list[Candle]: ...

    async def add_missing(self, bar: MissingBar) -> None:
        """Record a missing bar; keeps the first `first_seen` if it is already recorded."""
        ...

    async def missing(self, asset: Asset, interval: Interval) -> list[MissingBar]: ...

    async def resolve_missing(self, bar: MissingBar) -> None: ...
