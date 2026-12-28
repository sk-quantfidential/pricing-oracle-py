"""Historic path (contract §3): keep every provider's bars, and build each policy's curated series from them.

Loading reads providers and writes provider bars. Curating reads provider bars only, so a query never waits for a venue.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from enum import StrEnum

from ..domain.candles import (
    MAX_CANDLES_PER_CALL,
    BarChanged,
    Candle,
    ChangeReason,
    GapReason,
    Interval,
    MissingBar,
    SeriesKey,
    latest_event_time,
)
from ..domain.catalogue import HOUSE, MarketConfig
from ..domain.prices import Asset, Source
from .instruments import InstrumentRegistry
from .ports import CandleFeed, CandleStore, Clock, LoadState

log = logging.getLogger(__name__)

RETRY_WINDOW = timedelta(days=7)
# A bar is late, not missing, until this long after it closed (contract §2 freshness grace, spec §5 refresh).
SETTLE_TIME = timedelta(minutes=5)
CHUNK = 300
# An offered history with no bars at all is a fault, not a new listing. It is asked for again after this long.
EMPTY_RETRY = timedelta(hours=6)
# The bar in progress is read from its provider at most this often.
FORMING_EVERY = timedelta(seconds=10)
# How long a query waits for that read. Stored history is never held up for longer.
FORMING_WAIT_SECONDS = 1.0
# One held from an earlier read is shown for this long; a slow provider must not make an old one look current.
FORMING_KEPT = timedelta(seconds=30)
# A read that has not answered by then has failed.
FORMING_LIMIT_SECONDS = 10.0
# How far back to look for the provider of the latest closed bar when the range asked for holds none.
LATEST_BAR_SEARCH = 200


class RangeTooLong(ValueError):
    pass


class SeriesNotOffered(ValueError):
    """The asset has no history under that policy or at that provider."""


class SourceUnavailable(RuntimeError):
    pass


class HistoryStatus(StrEnum):
    READY = "READY"
    LOADING = "LOADING"


@dataclass(frozen=True)
class Series:
    asset: Asset
    interval: Interval
    policy: str | None
    policy_versions: list[int]
    provider: Source | None
    candles: list[Candle]
    latest_event_time: datetime | None
    stale: bool
    history_status: HistoryStatus
    forming: Candle | None = None


@dataclass
class HistoricService:
    config: MarketConfig
    registry: InstrumentRegistry
    feeds: dict[Source, CandleFeed]
    store: CandleStore
    clock: Clock
    retry_window: timedelta = RETRY_WINDOW
    grace: timedelta = field(default=SETTLE_TIME)
    # Told of every change to a curated series (contract E4).
    on_change: Callable[[BarChanged], None] | None = None
    forming_wait_seconds: float = FORMING_WAIT_SECONDS
    forming_limit_seconds: float = FORMING_LIMIT_SECONDS
    _forming: dict[SeriesKey, tuple[datetime, Candle | None]] = field(default_factory=dict)
    _forming_reads: dict[SeriesKey, asyncio.Task[None]] = field(default_factory=dict)
    # What a first load has changed in each policy's series so far: the first bar, and the end of the last.
    _load_changes: dict[tuple[str, SeriesKey], tuple[Candle, datetime]] = field(default_factory=dict)
    _empty: dict[SeriesKey, datetime] = field(default_factory=dict)
    _resumed: set[SeriesKey] = field(default_factory=set)
    _curating: dict[tuple[str, Asset, Interval], asyncio.Lock] = field(default_factory=dict)

    # Which series exist.

    def key(self, provider: Source, asset: Asset, interval: Interval) -> SeriesKey | None:
        """The provider's series for the asset, if the catalogue has its history."""
        entry = self.config.asset(asset)
        instrument = None if entry is None else entry.instrument(provider)
        if instrument is None or not instrument.history:
            return None
        return SeriesKey(provider, asset, instrument.instrument, interval)

    def keys(self, provider: Source) -> list[SeriesKey]:
        """Series to keep up to date at one provider: accepted collateral first, daily before hourly."""
        return [
            key
            for asset in self.config.active_assets
            for interval in (Interval.DAY, Interval.HOUR)
            if (key := self.key(provider, asset.symbol, interval)) and self.registry.usable(provider, asset.symbol)
        ]

    def usable(self, key: SeriesKey) -> bool:
        """The provider may still send bars: its feed is on, its market trades, and it has a history to give."""
        return key.provider in self.feeds and self.registry.usable(key.provider, key.asset) and key not in self._empty

    def empty_histories(self) -> list[SeriesKey]:
        return sorted(self._empty, key=lambda k: (k.provider, k.instrument, k.interval))

    def _order(self, policy: str, asset: Asset, interval: Interval, moment: datetime) -> list[SeriesKey]:
        version = self.config.policy_at(policy, moment)
        named = () if version is None else version.history_providers.get(asset, ())
        return [key for provider in named if (key := self.key(provider, asset, interval))]

    # Loading provider bars.

    async def advance(self, key: SeriesKey) -> bool:
        """Read the next chunk of closed bars and curate it. True once the series has caught up with the clock."""
        now = self.clock.now()
        if key in self._empty:
            if now - self._empty[key] < EMPTY_RETRY:
                return True
            del self._empty[key]
        target = key.interval.floor(now)
        state = await self.store.load_state(key)
        if state is None:
            state = LoadState(self._history_start(key), complete=False)
        start = state.loaded_to
        if start < target:
            end = min(start + CHUNK * key.interval.delta, target)
            candles, missing = await self._fetch(key, start, end, now)
            received = self.clock.now()
            await self.store.put_provider(key, candles, received)
            first = await self.store.first_provider_bar(key)
            if first is not None:
                # Before its first bar the provider did not list the asset, and a venue does not publish a bar that
                # is already older than the retry window, so neither is waited for.
                waiting = [
                    MissingBar(m, first_seen=received)
                    for m in missing
                    if m > first and now - (m + key.interval.delta) < self.retry_window
                ]
                await self.store.add_missing(key, waiting)
            state = LoadState(end, state.complete)
        else:
            end = start
        done = end >= target
        if done and not state.complete and await self.store.first_provider_bar(key) is None:
            # Forget the progress, so a repaired gateway is asked for the whole history again.
            log.error("%s returned no %s history for %s", key.provider, key.interval, key.instrument)
            self._empty[key] = now
            await self.store.set_load_state(key, LoadState(self._history_start(key), complete=False))
            return True
        if end != start or (done and not state.complete):
            await self.store.set_load_state(key, LoadState(end, state.complete or done))
        # A stop between saving a chunk and curating it leaves that chunk uncurated, so the first call after a start
        # or a failure goes over the last one again.
        again = start if key in self._resumed else max(self._history_start(key), start - CHUNK * key.interval.delta)
        self._resumed.discard(key)
        await self._curate_everywhere(key, again, end, announce=state.complete)
        self._resumed.add(key)
        if done:
            self._announce_loaded(key)
        return done

    def _history_start(self, key: SeriesKey) -> datetime:
        entry = self.config.asset(key.asset)
        if entry is None:
            raise SeriesNotOffered(f"{key.asset} is not in the catalogue")
        return entry.history_start(key.interval)

    async def _fetch(
        self, key: SeriesKey, start: datetime, end: datetime, now: datetime
    ) -> tuple[list[Candle], list[datetime]]:
        try:
            result = await self.feeds[key.provider].fetch(key, start, end, now)
        except Exception as exc:
            raise SourceUnavailable(f"{key.provider} did not answer for {key.instrument}") from exc
        return result.candles, result.missing

    async def loaded(self, key: SeriesKey) -> bool:
        state = await self.store.load_state(key)
        return state is not None and state.complete

    async def awaiting_newest(self, key: SeriesKey) -> bool:
        """The bar that closed last has not arrived."""
        newest = key.interval.floor(self.clock.now()) - key.interval.delta
        state = await self.store.load_state(key)
        if state is None or state.loaded_to <= newest:
            return True
        return any(bar.period_start == newest for bar in await self.store.missing(key))

    async def retry_missing(self, key: SeriesKey, *, newest_only: bool = False) -> int:
        """Ask the provider again for bars it owes (§3.1 step 2). Bars past the retry window are given up on."""
        now = self.clock.now()
        bars = await self.store.missing(key)
        if newest_only:
            newest = key.interval.floor(now) - key.interval.delta
            bars = [b for b in bars if b.period_start == newest]
        found: list[Candle] = []
        wanted = {b.period_start for b in bars}
        for start, end in _runs([b.period_start for b in bars], key.interval):
            candles, _ = await self._fetch(key, start, end, now)
            found += [c for c in candles if c.period_start in wanted]
        await self.store.put_provider(key, found, self.clock.now())
        arrived = {c.period_start for c in found}
        settled = sorted(arrived | {b.period_start for b in bars if now - b.first_seen >= self.retry_window})
        if settled:
            await self.store.resolve_missing(key, settled)
            await self._curate_everywhere(key, settled[0], settled[-1] + key.interval.delta)
        return len(arrived)

    # Curating.

    async def _curate_everywhere(
        self, key: SeriesKey, start: datetime, end: datetime, *, announce: bool = True
    ) -> None:
        for policy in self.config.policy_ids:
            if start < end:
                changed = await self.curate(policy, key.asset, key.interval, start, end, announce=announce)
                if changed and not announce:
                    first, _ = self._load_changes.get((policy, key), (changed[0], end))
                    self._load_changes[policy, key] = (first, changed[-1].period_end)

    def _announce_loaded(self, key: SeriesKey) -> None:
        """One event for a whole first load, not one for each chunk, and only for the policies it changed. What was
        stored before a restart is not named again: consumers read the bars anew when they connect again."""
        for policy in self.config.policy_ids:
            change = self._load_changes.pop((policy, key), None)
            if change is not None and self.on_change is not None:
                first, end = change
                self.on_change(
                    BarChanged(
                        key.asset, policy, key.interval, first.period_start, first.version, end, ChangeReason.LOADED
                    )
                )

    async def curate(
        self,
        policy: str,
        asset: Asset,
        interval: Interval,
        start: datetime,
        end: datetime,
        *,
        urgent: bool = False,
        announce: bool = True,
    ) -> list[Candle]:
        """Choose each period's bar by the policy's order (§3.1 steps 3 to 5). Returns the new versions stored.

        While the first provider may still deliver a bar, its place is left open unless `urgent` (a query needs it).
        A better-ranked bar that arrives later supersedes a backfill. A gap is stored only when every provider has
        been asked, and never replaces a price. A provider that is switched off keeps its rank and its stored bars.
        """
        async with self._curating.setdefault((policy, asset, interval), asyncio.Lock()):
            changed = await self._curate(policy, asset, interval, start, end, urgent)
        if changed and announce and self.on_change is not None:
            first, last = changed[0], changed[-1]
            just_closed = last.version == 1 and self.clock.now() - last.period_end < interval.delta
            reason = ChangeReason.CLOSED if just_closed else ChangeReason.REPAIRED
            self.on_change(
                BarChanged(asset, policy, interval, first.period_start, first.version, last.period_end, reason)
            )
        return changed

    async def _curate(
        self, policy: str, asset: Asset, interval: Interval, start: datetime, end: datetime, urgent: bool
    ) -> list[Candle]:
        now = self.clock.now()
        periods = interval.starts(start, min(end, interval.floor(now)))
        if not periods:
            return []
        providers: dict[Source, _ProviderView] = {}
        for key in self._offered(asset, interval):
            providers[key.provider] = await self._view(key, periods[0], periods[-1] + interval.delta)
        existing = {
            c.period_start: c
            for c in await self.store.curated_bars(policy, asset, interval, periods[0], periods[-1] + interval.delta)
        }
        changed: list[Candle] = []
        for period in periods:
            order = [key.provider for key in self._order(policy, asset, interval, period)]
            views = [providers[p] for p in order]
            # Before the first bar of any provider the policy names, it had no price to miss.
            if not any(v.first is not None and v.first <= period for v in views):
                continue
            rank = next((i for i, v in enumerate(views) if period in v.bars), None)
            primary = views[0]
            just_closed = period + interval.delta + self.grace > now
            if rank != 0 and primary.may_still_deliver(period) and (just_closed or not urgent):
                continue
            if rank is None:
                if just_closed or any(period >= v.loaded_to for v in views if v.usable):
                    continue
                chosen = Candle.gap(asset, interval, period, GapReason.NO_SOURCE)
            else:
                chosen = replace(views[rank].bars[period], backfilled=rank > 0, recorded_at=None)
            current = existing.get(period)
            if _supersedes(chosen, current, order):
                changed.append(replace(chosen, version=1 if current is None else current.version + 1))
        stored = await self.store.put_curated(policy, changed, self.clock.now()) if changed else 0
        return changed if stored else []

    def _offered(self, asset: Asset, interval: Interval) -> list[SeriesKey]:
        return [key for provider in Source if (key := self.key(provider, asset, interval))]

    async def _view(self, key: SeriesKey, start: datetime, end: datetime) -> _ProviderView:
        state = await self.store.load_state(key)
        return _ProviderView(
            bars={c.period_start: c for c in await self.store.provider_bars(key, start, end)},
            first=await self.store.first_provider_bar(key),
            loaded_to=start if state is None else state.loaded_to,
            owed={b.period_start for b in await self.store.missing(key)},
            usable=self.usable(key),
        )

    # Serving H1.

    async def series(
        self,
        asset: Asset,
        interval: Interval,
        start: datetime,
        end: datetime | None = None,
        *,
        policy: str = HOUSE,
        provider: Source | None = None,
        known_at: datetime | None = None,
        include_forming: bool = False,
    ) -> Series:
        now = self.clock.now()
        end = end or now
        if start.tzinfo is None or end.tzinfo is None or start >= end:
            raise ValueError("from must be before to, both with a UTC offset")
        if (interval.ceil(end) - interval.ceil(start)) / interval.delta > MAX_CANDLES_PER_CALL:
            raise RangeTooLong(f"At most {MAX_CANDLES_PER_CALL} candles per call; page by from")
        if provider is not None:
            key = self.key(provider, asset, interval)
            if key is None or (provider not in self.feeds and await self.store.first_provider_bar(key) is None):
                raise SeriesNotOffered(f"No {asset} history from {provider}")
            loading = self.usable(key) and not await self.loaded(key)
            candles = await self._provider_series(key, start, end, known_at)
            versions: list[int] = []
        else:
            order = self._order(policy, asset, interval, now)
            if not order:
                raise SeriesNotOffered(f"No {asset} history under policy {policy}")
            leading = next((k for k in order if self.usable(k)), None)
            loading = leading is not None and not await self.loaded(leading)
            if known_at is None and not loading:
                await self.curate(policy, asset, interval, start, end, urgent=True)
            candles = await self.store.curated_bars(policy, asset, interval, start, end, known_at)
            if known_at is None and not loading:
                candles = await self._with_gaps(
                    candles, policy, asset, interval, start, min(end, interval.floor(now - self.grace))
                )
            versions = self._versions_in_force(policy, start, end)
        latest = latest_event_time(candles)
        return Series(
            asset=asset,
            interval=interval,
            policy=None if provider else policy,
            policy_versions=versions,
            provider=provider,
            candles=candles,
            latest_event_time=latest,
            stale=latest is None or now - latest > interval.delta + self.grace,
            history_status=HistoryStatus.LOADING if loading else HistoryStatus.READY,
            forming=await self._bar_in_progress(await self._forming_key(asset, interval, policy, provider, candles))
            if include_forming and known_at is None and start <= interval.floor(now) < end
            else None,
        )

    async def _forming_key(
        self, asset: Asset, interval: Interval, policy: str, provider: Source | None, candles: Sequence[Candle]
    ) -> SeriesKey | None:
        """The bar in progress comes from the provider of the series' latest closed bar (contract §3)."""
        if provider is not None:
            return self.key(provider, asset, interval)
        latest = next((c for c in reversed(candles) if not c.is_gap), None)
        if latest is None:
            current = interval.floor(self.clock.now())
            recent = await self.store.curated_bars(
                policy, asset, interval, current - LATEST_BAR_SEARCH * interval.delta, current
            )
            latest = next((c for c in reversed(recent) if not c.is_gap), None)
        return None if latest is None or latest.source is None else self.key(latest.source, asset, interval)

    async def _bar_in_progress(self, key: SeriesKey | None) -> Candle | None:
        """The provider's unfinished bar. Never stored. All queries share one read, which goes on in the background
        when it is slow; meanwhile they get the bar read just before it, or none."""
        if key is None or not self.usable(key):
            return None
        held = self._forming.get(key)
        if held is None or self.clock.now() - held[0] >= FORMING_EVERY:
            read = self._forming_reads.get(key)
            if read is None:
                read = asyncio.create_task(self._read_forming(key), name=f"forming-{key.instrument}")
                self._forming_reads[key] = read
            await asyncio.wait({read}, timeout=self.forming_wait_seconds)
        now = self.clock.now()
        read_at, bar = self._forming.get(key, (now, None))
        current = bar is not None and bar.period_start == key.interval.floor(now) and now - read_at <= FORMING_KEPT
        return bar if current else None

    async def _read_forming(self, key: SeriesKey) -> None:
        bar = None
        try:
            async with asyncio.timeout(self.forming_limit_seconds):
                bar = await self.feeds[key.provider].forming(key, self.clock.now())
        except Exception:
            log.warning("%s gave no bar in progress for %s", key.provider, key.instrument)
        finally:
            del self._forming_reads[key]
        self._forming[key] = (self.clock.now(), bar)

    async def _with_gaps(
        self, candles: list[Candle], policy: str, asset: Asset, interval: Interval, start: datetime, end: datetime
    ) -> list[Candle]:
        """Show a period nobody has delivered as a gap. It is not stored while a provider may still have the bar."""
        firsts = {k.provider: await self.store.first_provider_bar(k) for k in self._offered(asset, interval)}
        bars = {c.period_start: c for c in candles}
        for period in interval.starts(start, end):
            listed = [firsts[k.provider] for k in self._order(policy, asset, interval, period)]
            if period not in bars and any(first is not None and first <= period for first in listed):
                bars[period] = replace(Candle.gap(asset, interval, period, GapReason.NO_SOURCE), version=0)
        return [bars[p] for p in sorted(bars)]

    async def _provider_series(
        self, key: SeriesKey, start: datetime, end: datetime, known_at: datetime | None
    ) -> list[Candle]:
        """The provider's bars as received, with a gap where it was asked and had none."""
        view = await self._view(key, start, end)
        if view.first is None:
            return []
        bars = {c.period_start: c for c in await self.store.provider_bars(key, start, end, known_at)}
        if known_at is not None:
            return list(bars.values())
        return [
            bars.get(p) or replace(Candle.gap(key.asset, key.interval, p, GapReason.NO_SOURCE), version=0)
            for p in key.interval.starts(max(start, view.first), min(end, view.loaded_to))
        ]

    def _versions_in_force(self, policy: str, start: datetime, end: datetime) -> list[int]:
        first = self.config.policy_at(policy, start)
        return [
            p.version
            for p in self.config.policy_versions(policy)
            if p.effective_from < end and (first is None or p.version >= first.version)
        ]


@dataclass(frozen=True)
class _ProviderView:
    """What one provider has delivered for a range, and what it still owes."""

    bars: dict[datetime, Candle]
    first: datetime | None
    loaded_to: datetime
    owed: set[datetime]
    usable: bool

    def may_still_deliver(self, period: datetime) -> bool:
        return period not in self.bars and self.usable and (period in self.owed or period >= self.loaded_to)


def _supersedes(chosen: Candle, current: Candle | None, order: Sequence[Source]) -> bool:
    if current is None:
        return True
    if current.corrected or current.same_bar(chosen):
        return False
    if chosen.source is None:
        return False
    if current.source is None or current.source not in order:
        return True
    return order.index(chosen.source) <= order.index(current.source)


def _runs(starts: Sequence[datetime], interval: Interval) -> list[tuple[datetime, datetime]]:
    """Ranges of at most one chunk that cover every start, so scattered bars share a request."""
    runs: list[tuple[datetime, datetime]] = []
    for moment in sorted(starts):
        if runs and moment < runs[-1][0] + CHUNK * interval.delta:
            runs[-1] = (runs[-1][0], moment + interval.delta)
        else:
            runs.append((moment, moment + interval.delta))
    return runs
