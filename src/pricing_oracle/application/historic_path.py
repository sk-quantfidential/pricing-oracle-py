"""Historic path: ingest candles from the primary source and repair missing bars (contract §3.1); serve H1."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta

from ..domain.candles import MAX_CANDLES_PER_CALL, Candle, GapReason, Interval, MissingBar, latest_priced
from ..domain.prices import Asset, Path, PricePolicy, Source, SourceHierarchy
from .ports import CandleFeed, CandleStore, Clock

log = logging.getLogger(__name__)

RETRY_WINDOW = timedelta(days=7)


class RangeTooLong(ValueError):
    pass


class SourceUnavailable(RuntimeError):
    pass


@dataclass(frozen=True)
class Series:
    asset: Asset
    interval: Interval
    candles: list[Candle]
    latest_event_time: datetime | None
    stale: bool


@dataclass(frozen=True)
class RepairReport:
    from_primary: int = 0
    backfilled: int = 0
    gaps: int = 0


@dataclass
class HistoricService:
    feeds: dict[Source, CandleFeed]
    store: CandleStore
    hierarchy: SourceHierarchy
    clock: Clock
    policy: PricePolicy = field(default_factory=PricePolicy)
    retry_window: timedelta = RETRY_WINDOW

    def _order(self, asset: Asset) -> list[CandleFeed]:
        return [self.feeds[s] for s in self.hierarchy.order(asset, Path.HISTORIC) if s in self.feeds]

    async def ingest(self, asset: Asset, interval: Interval, start: datetime, end: datetime) -> int:
        """Load closed candles from the primary source and record what it did not return. Returns bars stored."""
        order = self._order(asset)
        if not order:
            raise SourceUnavailable(f"No historic source for {asset}")
        primary, now = order[0], self.clock.now()
        try:
            result = await primary.fetch(asset, interval, start, end, now)
        except Exception as exc:
            raise SourceUnavailable(f"{primary.source} did not answer") from exc
        stored = 0
        for candle in result.candles:
            if await self.store.put(replace(candle, backfilled=False, gap_reason=None, version=1)):
                stored += 1
            await self.store.resolve_missing(MissingBar(asset, interval, candle.period_start, now))
        for period_start in result.missing:
            await self.store.add_missing(MissingBar(asset, interval, period_start, first_seen=now))
        return stored

    async def catch_up(self, asset: Asset, interval: Interval, history_start: datetime) -> int:
        """Ingest from the last stored bar (or the history start) to now, then repair. Run each interval."""
        last = await self.store.last_period_start(asset, interval)
        start = history_start if last is None else last + interval.delta
        now = self.clock.now()
        stored = 0
        if interval.floor(now) > start:
            stored = await self.ingest(asset, interval, start, interval.floor(now))
        await self.repair(asset, interval)
        return stored

    async def repair(
        self, asset: Asset, interval: Interval, *, urgent_range: tuple[datetime, datetime] | None = None
    ) -> RepairReport:
        """Contract §3.1 steps 2 to 4 for every recorded missing bar.

        A bar is asked of the primary again first. Once the retry window has passed, or at once for a bar inside
        `urgent_range` (a query is waiting for it), it is filled from the next source with `backfilled: true`; with
        no source it is stored as a gap. Within the window the bar stays recorded, so a late primary bar still
        supersedes the backfill (step 5).
        """
        order = self._order(asset)
        now = self.clock.now()
        from_primary = backfilled = gaps = 0
        for bar in await self.store.missing(asset, interval):
            window_over = now - bar.first_seen >= self.retry_window
            urgent = urgent_range is not None and urgent_range[0] <= bar.period_start < urgent_range[1]
            primary_bar = await self._one(order[0], bar) if order else None
            if primary_bar is not None:
                await self.store.put(replace(primary_bar, backfilled=False))
                await self.store.resolve_missing(bar)
                from_primary += 1
                continue
            if not (window_over or urgent):
                continue
            filled = False
            for feed in order[1:]:
                other = await self._one(feed, bar)
                if other is not None:
                    await self.store.put(replace(other, backfilled=True))
                    backfilled += 1
                    filled = True
                    break
            if not filled:
                await self.store.put(Candle.gap(asset, interval, bar.period_start, GapReason.NO_SOURCE))
                gaps += 1
            if window_over:
                await self.store.resolve_missing(bar)
        return RepairReport(from_primary, backfilled, gaps)

    async def _one(self, feed: CandleFeed, bar: MissingBar) -> Candle | None:
        try:
            result = await feed.fetch(
                bar.asset, bar.interval, bar.period_start, bar.period_start + bar.interval.delta, self.clock.now()
            )
        except Exception:
            log.warning("%s could not supply %s %s", feed.source, bar.asset, bar.period_start)
            return None
        return next((c for c in result.candles if c.period_start == bar.period_start), None)

    async def series(self, asset: Asset, interval: Interval, start: datetime, end: datetime | None = None) -> Series:
        """Contract H1. Missing bars inside the range are repaired at once, so the caller never waits a week."""
        now = self.clock.now()
        end = end or now
        if start.tzinfo is None or end.tzinfo is None or start >= end:
            raise ValueError("from must be before to, both with a UTC offset")
        if len(interval.starts(start, end)) > MAX_CANDLES_PER_CALL:
            raise RangeTooLong(f"At most {MAX_CANDLES_PER_CALL} candles per call; page by from")
        await self.repair(asset, interval, urgent_range=(start, end))
        candles = await self.store.latest(asset, interval, start, end)
        latest = latest_priced(candles)
        stale = latest is None or now - latest > interval.delta + self.policy.historic_grace
        return Series(asset, interval, candles, latest, stale)
