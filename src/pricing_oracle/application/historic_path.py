"""Historic path (contract §3): keep every provider's bars, and build each policy's curated series from them.

Loading reads providers and writes provider bars. Curating reads provider bars only, so a query never waits for a venue.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum

from ..domain.calculated import ALGORITHM, SeriesRef, fill, overlay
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
from .ports import Around, CandleFeed, CandleStore, Clock, FirstDate, LoadState

log = logging.getLogger(__name__)

RETRY_WINDOW = timedelta(days=7)
# A bar is late, not missing, until this long after it closed (contract §2 freshness grace, spec §5 refresh).
SETTLE_TIME = timedelta(minutes=5)
CHUNK = 300
# An offered history with no bars at all is a fault, not a new listing. It is asked for again after this long.
EMPTY_RETRY = timedelta(hours=6)
# A provider can add older history. Its first date is looked up again after this long, when an earlier one is asked for.
FIRST_DATE_KEPT = timedelta(days=30)
# Bars still missing after the retry window are asked for again this often.
GAP_CHECK_EVERY = timedelta(days=30)
# Those a provider failed to answer for are asked for again after this long, without the ones it did answer for.
GAP_RETRY = timedelta(hours=1)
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


# The end of a wish for older history that is not limited to one period.
NO_END = datetime.max.replace(tzinfo=UTC)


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
    # Where the series can begin: the earliest bar any of its providers has. None while that is not known.
    first_available: datetime | None = None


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
    # The older period asked for, per series. Kept in memory: after a restart the next query asks again.
    _older: dict[SeriesKey, tuple[datetime, datetime]] = field(default_factory=dict)
    # Old gaps the provider failed to answer for, and when to ask again.
    _gaps_left: dict[SeriesKey, tuple[datetime, list[tuple[datetime, datetime]]]] = field(default_factory=dict)
    _older_wanted: dict[Source, asyncio.Event] = field(default_factory=dict)
    _empty: dict[SeriesKey, datetime] = field(default_factory=dict)
    _resumed: set[SeriesKey] = field(default_factory=set)
    # Series whose calculated candles are known to be from the current algorithm.
    _recalculated: set[SeriesKey] = field(default_factory=set)
    _curating: dict[SeriesRef, asyncio.Lock] = field(default_factory=dict)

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
        state = await self._state(key)
        if state is None:
            first_date = await self._first_date(key)
            if first_date is None:
                return self._found_empty(key, now)
            begin = min(max(self._history_start(key), first_date), target)
            state = LoadState(begin, begin, complete=False)
        start = state.loaded_to
        if start < target:
            end = min(start + CHUNK * key.interval.delta, target)
            await self._read_chunk(key, start, end, now)
            state = replace(state, loaded_to=end)
        else:
            end = start
        done = end >= target
        if done and not state.complete and await self.store.first_provider_bar(key) is None:
            # Forget the progress, so a repaired gateway is asked for the whole history again.
            await self.store.set_load_state(key, LoadState(state.loaded_from, state.loaded_from, complete=False))
            return self._found_empty(key, now)
        if end != start or (done and not state.complete):
            await self.store.set_load_state(
                key, state if state.complete else replace(state, complete=done, gaps_checked=now if done else None)
            )
        # A stop between saving a chunk and curating it leaves that chunk uncurated, so the first call after a start
        # or a failure goes over the last one again.
        again = start if key in self._resumed else max(state.loaded_from, start - CHUNK * key.interval.delta)
        self._resumed.discard(key)
        await self._curate_everywhere(key, again, end, announce=state.complete)
        self._resumed.add(key)
        if done:
            self._announce_loaded(key)
        return done

    async def extend(self, key: SeriesKey) -> bool:
        """Read the next chunk of history older than what is stored, if it is wanted. True once none is left to read.

        It goes back from the stored history, so that what has been asked for stays one unbroken range, and stops at the
        provider's first date. A stop before curating is repaired by the next query, which curates what it returns.
        """
        state = await self._state(key)
        if state is None or not state.complete:
            return True
        end, wish = state.loaded_from, self._older.get(key)
        first_date = await self._first_date(key, None if wish is None else wish[0])
        if first_date is None:
            return True
        wanted = end if wish is None or wish[1] <= first_date else wish[0]
        target = max(min(wanted, self._history_start(key)), first_date)
        if end > target:
            start = max(target, end - CHUNK * key.interval.delta)
            await self._read_chunk(key, start, end, self.clock.now())
            await self.store.set_load_state(key, replace(state, loaded_from=start))
            await self._curate_everywhere(key, start, end, announce=False)
            if start > target:
                return False
        if self._older.get(key) == wish:
            self._older.pop(key, None)
        self._announce_loaded(key)
        return True

    def older_wanted(self, provider: Source) -> asyncio.Event:
        """Set when a query asks for history older than what is stored."""
        return self._older_wanted.setdefault(provider, asyncio.Event())

    async def _ask_older(self, keys: Sequence[SeriesKey], start: datetime, end: datetime) -> set[SeriesKey]:
        """Note that history from `start` is wanted. Returns the series of which some is still to be read.

        All of a policy's providers are asked, so that its series stays one block. A query that ends before the first
        date of them all is at most a reason to look an old first date up again.
        """
        start = keys[0].interval.ceil(start)
        known = {k: (s, await self.store.first_date(k)) for k in keys if self.usable(k) and (s := await self._state(k))}
        too_early = all(first is not None and end <= first.day for _, first in known.values())
        reading: set[SeriesKey] = set()
        for key, (state, first) in known.items():
            if start >= state.loaded_from:
                continue
            if not too_early and (first is None or first.day < state.loaded_from):
                reading.add(key)
            if key in reading or self._outdated(first, start):
                wish = (start, end if too_early else NO_END)
                held = self._older.get(key, wish)
                merged = (min(wish[0], held[0]), max(wish[1], held[1]))
                if self._older.get(key) != merged:
                    self._older[key] = merged
                    self.older_wanted(key.provider).set()
        return reading

    async def _waits_for_older(self, order: Sequence[SeriesKey], reading: set[SeriesKey], start: datetime) -> bool:
        """Whether history still being read can change the answer: not if a better one has it all."""
        for key in order:
            if key in reading:
                return True
            first = await self.store.first_date(key)
            if (
                self.usable(key)
                and first is not None
                and first.day <= key.interval.ceil(start)
                and await self.loaded(key)
            ):
                return False
        return False

    def _outdated(self, first: FirstDate | None, wanted: datetime) -> bool:
        return first is None or (wanted < first.day and self.clock.now() - first.found_at >= FIRST_DATE_KEPT)

    async def _first_date(self, key: SeriesKey, wanted: datetime | None = None) -> datetime | None:
        """The provider's first date, asked for once and stored. Nothing before it is ever requested."""
        known = await self.store.first_date(key)
        now = self.clock.now()
        if known is not None and not self._outdated(known, wanted or known.day):
            return known.day
        try:
            day = await self.feeds[key.provider].first_date(key, now)
        except Exception as exc:
            raise SourceUnavailable(f"{key.provider} did not answer for {key.instrument}") from exc
        if day is None:
            if known is None:
                return None
            day = known.day
        await self.store.set_first_date(key, FirstDate(day, now))
        return day

    async def _first_available(self, key: SeriesKey) -> datetime | None:
        """The first bar itself once history is stored back to the provider's first date; that date until then."""
        first, state = await self.store.first_date(key), await self._state(key)
        if first is None or state is None or state.loaded_from > first.day:
            return None if first is None else first.day
        return await self.store.first_provider_bar(key) or first.day

    def _found_empty(self, key: SeriesKey, now: datetime) -> bool:
        log.error("%s returned no %s history for %s", key.provider, key.interval, key.instrument)
        self._empty[key] = now
        return True

    async def _state(self, key: SeriesKey) -> LoadState | None:
        return await self.store.load_state(key, self._history_start(key))

    async def _read_chunk(self, key: SeriesKey, start: datetime, end: datetime, now: datetime) -> None:
        candles, missing = await self._fetch(key, start, end, now)
        received = self.clock.now()
        await self.store.put_provider(key, candles, received)
        first = await self.store.first_provider_bar(key)
        if first is not None:
            # Before its first bar the provider did not list the asset, and a venue does not publish a bar that is
            # already older than the retry window, so neither is waited for.
            waiting = [
                MissingBar(m, first_seen=received)
                for m in missing
                if m > first and now - (m + key.interval.delta) < self.retry_window
            ]
            await self.store.add_missing(key, waiting)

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
        state = await self._state(key)
        return state is not None and state.complete

    async def awaiting_newest(self, key: SeriesKey) -> bool:
        """The bar that closed last has not arrived."""
        newest = key.interval.floor(self.clock.now()) - key.interval.delta
        state = await self._state(key)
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
        if bars:
            # Those that did not come are filled from the next provider or calculated, once they are late.
            await self._curate_everywhere(key, bars[0].period_start, bars[-1].period_start + key.interval.delta)
        return len(arrived)

    async def settle(self, key: SeriesKey) -> None:
        """Fill what the provider has not answered for in time from the next one, without waiting for a query."""
        state = await self._state(key)
        if state is not None and state.complete:
            start = min([state.loaded_to, *(b.period_start for b in await self.store.missing(key))])
            await self._curate_everywhere(key, start, key.interval.floor(self.clock.now()))

    async def old_gaps(self, key: SeriesKey) -> list[tuple[datetime, datetime]] | None:
        """Ranges holding every bar missing for longer than the retry window. None when their next check is not due."""
        now = self.clock.now()
        if key in self._gaps_left:
            again, left = self._gaps_left[key]
            return left if now >= again else None
        state, first = await self._state(key), await self.store.first_provider_bar(key)
        if state is None or not state.complete or first is None:
            return None
        if state.gaps_checked is not None and now - state.gaps_checked < GAP_CHECK_EVERY:
            return None
        end = min(state.loaded_to, now - self.retry_window)
        have = {c.period_start for c in await self.store.provider_bars(key, first, end)}
        return _runs([p for p in key.interval.starts(first, end) if p not in have], key.interval)

    async def check_gap(self, key: SeriesKey, start: datetime, end: datetime) -> None:
        """Ask for old missing bars again. A bar found replaces the calculated one in every policy."""
        candles, _ = await self._fetch(key, start, end, self.clock.now())
        have = {c.period_start for c in await self.store.provider_bars(key, start, end)}
        await self.store.put_provider(key, [c for c in candles if c.period_start not in have], self.clock.now())
        await self._curate_everywhere(key, start, end)

    async def gaps_checked(self, key: SeriesKey, failed: list[tuple[datetime, datetime]]) -> None:
        if failed:
            self._gaps_left[key] = (self.clock.now() + GAP_RETRY, failed)
            return
        self._gaps_left.pop(key, None)
        state = await self._state(key)
        if state is not None:
            await self.store.set_load_state(key, replace(state, gaps_checked=self.clock.now()))

    # Curating.

    async def _curate_everywhere(
        self, key: SeriesKey, start: datetime, end: datetime, *, announce: bool = True
    ) -> None:
        if start < end:
            await self._fill_provider(key, start, end, changed=bool(await self.store.provider_bars(key, start, end)))
        for policy in self.config.policy_ids:
            if start < end:
                changed = await self.curate(policy, key.asset, key.interval, start, end, announce=announce)
                if changed and not announce:
                    first, last = self._load_changes.get((policy, key), (changed[0], changed[-1].period_end))
                    first = min(first, changed[0], key=lambda c: c.period_start)
                    self._load_changes[policy, key] = (first, max(last, changed[-1].period_end))

    def _announce_loaded(self, key: SeriesKey) -> None:
        """One event for a whole load, not one for each chunk, and only for the policies it changed. What was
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
        announce: bool = True,
    ) -> list[Candle]:
        """Choose each period's bar by the policy's order (§3.1 steps 3 to 5), and calculate those no provider has.
        Returns the new versions stored.

        A place is left open while the first provider's first load or older history has yet to reach it, or while the
        bar is only just late. A better-ranked bar that arrives later supersedes a backfill. A provider that
        is switched off keeps its rank and its stored bars.
        """
        ref = SeriesRef(policy, asset, interval)
        async with self._curating.setdefault(ref, asyncio.Lock()):
            market = await self._curate(policy, asset, interval, start, end)
            around = await self.store.curated_around(policy, asset, interval, start, end)
            limit = await self._limit(ref, around, start, await self._answered_to(ref), bool(market))
            if market:
                # The holes on either side are calculated again too, but only where no provider has a bar.
                market += await self._curate(policy, asset, interval, around.before or start, start)
                market += await self._curate(policy, asset, interval, end, limit)
            filled = await self._fill(ref, around.before, start, end, limit, bool(market), await self._unread(ref))
            changed = sorted([*market, *filled], key=lambda c: c.period_start)
        if changed and announce and self.on_change is not None:
            first, last = changed[0], changed[-1]
            just_closed = (
                not last.calculated and last.version == 1 and self.clock.now() - last.period_end < interval.delta
            )
            reason = ChangeReason.CLOSED if just_closed else ChangeReason.REPAIRED
            self.on_change(
                BarChanged(asset, policy, interval, first.period_start, first.version, last.period_end, reason)
            )
        return changed

    async def _curate(
        self, policy: str, asset: Asset, interval: Interval, start: datetime, end: datetime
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
            rank = next((i for i, v in enumerate(views) if period in v.bars), None)
            if rank is None:
                continue
            if rank > 0 and views[0].awaited(period, just_closed=period + interval.delta + self.grace > now):
                continue
            chosen = replace(views[rank].bars[period], backfilled=rank > 0, recorded_at=None)
            current = existing.get(period)
            if _supersedes(chosen, current, order) or self._from_closed_market(current):
                changed.append(replace(chosen, version=1 if current is None else current.version + 1))
        stored = await self.store.put_curated(policy, changed, self.clock.now()) if changed else 0
        return changed if stored else []

    # Calculated candles (contract §3.5).

    async def _fill(
        self,
        ref: SeriesRef,
        before: datetime | None,
        start: datetime,
        end: datetime,
        limit: datetime,
        changed: bool,
        unread: Sequence[tuple[datetime, datetime]] = (),
    ) -> list[Candle]:
        """Calculate what [start, end) lacks before `limit`, and when its market bars `changed`, the holes beside it.
        Nothing in `unread` is calculated: those bars may still come."""
        market = await self._market_bars(ref, before or start, max(limit, end))
        if market:
            limit = max(limit, market[-1].period_start)  # A hole between two market bars never waits.
        found = fill(ref, market, limit) if changed else fill(ref, market, min(limit, end), start)
        found = [c for c in found if not any(a <= c.period_start < b for a, b in unread)]
        return await self.store.put_calculated(ref, found, self.clock.now())

    async def _limit(
        self, ref: SeriesRef, around: Around, start: datetime, answered_to: datetime | None, changed: bool
    ) -> datetime:
        """Where calculating stops: at the next market bar, or as far as every provider has answered, because a later
        bar may still be on its way. Candles calculated before are kept in step with a bar that `changed`."""
        if around.after is not None:
            return around.after
        settled = ref.interval.floor(self.clock.now() - self.grace)
        limit = around.before or start
        if answered_to is not None:
            limit = min(answered_to, settled)
        if changed and (made := await self.store.calculated_bars(ref, start, settled)):
            limit = max(limit, made[-1].period_end)
        return limit

    async def _market_bars(self, ref: SeriesRef, start: datetime, end: datetime) -> list[Candle]:
        if ref.name in self.config.policy_ids:
            bars = await self.store.curated_bars(ref.name, ref.asset, ref.interval, start, end)
            return [c for c in bars if not c.is_gap]
        key = next(k for k in self._offered(ref.asset, ref.interval) if _ref(k) == ref)
        return await self.store.provider_bars(key, start, end)

    async def _answered_to(self, ref: SeriesRef) -> datetime | None:
        """How far every provider the policy can use has answered."""
        reached: list[datetime] = []
        for key in self._order(ref.name, ref.asset, ref.interval, self.clock.now()):
            if self.usable(key):
                state = await self._state(key)
                if state is None:
                    return None
                reached.append(state.loaded_to)
        return min(reached, default=None)

    async def _unread(self, ref: SeriesRef) -> list[tuple[datetime, datetime]]:
        """Older history that providers the policy can use have, but have not been asked for."""
        found: list[tuple[datetime, datetime]] = []
        for key in self._order(ref.name, ref.asset, ref.interval, self.clock.now()):
            state, first = await self._state(key), await self.store.first_date(key)
            if self.usable(key) and state is not None and first is not None and first.day < state.loaded_from:
                found.append((first.day, state.loaded_from))
        return found

    async def _fill_provider(self, key: SeriesKey, start: datetime, end: datetime, *, changed: bool = False) -> None:
        ref = _ref(key)
        async with self._curating.setdefault(ref, asyncio.Lock()):
            state, around = await self._state(key), await self.store.provider_around(key, start, end)
            limit = await self._limit(ref, around, start, None if state is None else state.loaded_to, changed)
            await self._fill(ref, around.before, start, end, limit, changed)

    async def recalculate(self, key: SeriesKey) -> None:
        """Calculate again what an older algorithm made, once in each process (CC-05)."""
        if key in self._recalculated:
            return
        delta = key.interval.delta
        if old := await self.store.outdated_calculations(_ref(key), ALGORITHM):
            await self._fill_provider(key, old[0], old[1] + delta)
        for policy in self.config.policy_ids:
            ref = SeriesRef(policy, key.asset, key.interval)
            if old := await self.store.outdated_calculations(ref, ALGORITHM):
                await self.curate(policy, key.asset, key.interval, old[0], old[1] + delta)
        self._recalculated.add(key)

    def _from_closed_market(self, bar: Candle | None) -> bool:
        """The provider returned it for a time when its market did not trade. Kept as received, never curated."""
        if bar is None or bar.source is None or bar.corrected:
            return False
        entry = self.config.asset(bar.asset)
        instrument = None if entry is None else entry.instrument(bar.source)
        return instrument is not None and instrument.was_closed(bar.period_start)

    def _offered(self, asset: Asset, interval: Interval) -> list[SeriesKey]:
        return [key for provider in Source if (key := self.key(provider, asset, interval))]

    async def _view(self, key: SeriesKey, start: datetime, end: datetime) -> _ProviderView:
        state, first_date = await self._state(key), await self.store.first_date(key)
        return _ProviderView(
            bars={
                c.period_start: c
                for c in await self.store.provider_bars(key, start, end)
                if not self._from_closed_market(c)
            },
            first_date=None if first_date is None else first_date.day,
            loaded_from=start if state is None else state.loaded_from,
            loaded_to=start if state is None else state.loaded_to,
            complete=state is not None and state.complete,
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
        include_calculated: bool = False,
    ) -> Series:
        now = self.clock.now()
        end = end or now
        if start.tzinfo is None or end.tzinfo is None or start >= end:
            raise ValueError("from must be before to, both with a UTC offset")
        if (interval.ceil(end) - interval.ceil(start)) / interval.delta > MAX_CANDLES_PER_CALL:
            raise RangeTooLong(f"At most {MAX_CANDLES_PER_CALL} candles per call; page by from")
        older: set[SeriesKey] = set()
        if provider is not None:
            key = self.key(provider, asset, interval)
            if key is None or (provider not in self.feeds and await self.store.first_provider_bar(key) is None):
                raise SeriesNotOffered(f"No {asset} history from {provider}")
            keys = [key]
            loading = self.usable(key) and not await self.loaded(key)
            if known_at is None and await self._ask_older(keys, start, end):
                loading = True
            ref = _ref(key)
            if known_at is None:
                await self._fill_provider(key, start, end)
            market = await self.store.provider_bars(key, start, end, known_at)
            around = await self.store.provider_around(key, start, end)
            state = await self._state(key)
            shown_to = start if state is None else state.loaded_to
            versions: list[int] = []
        else:
            order = self._order(policy, asset, interval, now)
            if not order:
                raise SeriesNotOffered(f"No {asset} history under policy {policy}")
            leading = next((k for k in order if self.usable(k)), None)
            keys = order
            first_load = loading = leading is not None and not await self.loaded(leading)
            if known_at is None:
                older = await self._ask_older(order, start, end)
                loading = first_load or await self._waits_for_older(order, older, start)
            if known_at is None and not first_load:
                await self.curate(policy, asset, interval, start, end)
            ref = SeriesRef(policy, asset, interval)
            market = await self.store.curated_bars(policy, asset, interval, start, end, known_at)
            around = await self.store.curated_around(policy, asset, interval, start, end)
            shown_to = start if first_load else interval.floor(now - self.grace)
            versions = self._versions_in_force(policy, start, end)
        candles = overlay(market, await self.store.calculated_bars(ref, start, end, known_at))
        if known_at is None:
            candles = _with_gaps(ref, candles, start if around.before else None, min(end, shown_to))
            # A better provider may have the range but for a bar that one still being read can give.
            unread = await self._unread(ref) if older and not loading else []
            loading = loading or any(c.is_gap and a <= c.period_start < b for c in candles for a, b in unread)
        if not include_calculated:
            candles = [_gap(ref, c.period_start) if c.calculated else c for c in candles]
        latest = latest_event_time(candles)
        begins = [begin for k in keys if (begin := await self._first_available(k))]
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
            first_available=min(begins, default=None),
        )

    async def _forming_key(
        self, asset: Asset, interval: Interval, policy: str, provider: Source | None, candles: Sequence[Candle]
    ) -> SeriesKey | None:
        """The bar in progress comes from the provider of the series' latest closed bar (contract §3)."""
        if provider is not None:
            return self.key(provider, asset, interval)
        latest = next((c for c in reversed(candles) if c.source is not None), None)
        if latest is None:
            current = interval.floor(self.clock.now())
            recent = await self.store.curated_bars(
                policy, asset, interval, current - LATEST_BAR_SEARCH * interval.delta, current
            )
            latest = next((c for c in reversed(recent) if c.source is not None), None)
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
    first_date: datetime | None
    loaded_from: datetime
    loaded_to: datetime
    complete: bool
    owed: set[datetime]
    usable: bool

    def awaited(self, period: datetime, *, just_closed: bool) -> bool:
        """Its bar for the period may still come, and it is too early to use another provider's."""
        if not self.usable:
            return False
        if period < self.loaded_from:
            return self.first_date is None or period >= self.first_date
        if period >= self.loaded_to:
            return just_closed or not self.complete
        return just_closed and period in self.owed


def _ref(key: SeriesKey) -> SeriesRef:
    # Policy names have no colon, so the two kinds cannot be taken for each other.
    return SeriesRef(f"{key.provider}:{key.instrument}", key.asset, key.interval)


def _gap(ref: SeriesRef, period: datetime) -> Candle:
    return replace(Candle.gap(ref.asset, ref.interval, period, GapReason.NO_SOURCE), version=0)


def _with_gaps(ref: SeriesRef, candles: list[Candle], start: datetime | None, end: datetime) -> list[Candle]:
    """Show as a gap any period still without a candle, from `start` or else from the first candle."""
    bars = {c.period_start: c for c in candles}
    first = start or min(bars, default=end)
    for period in ref.interval.starts(first, end):
        bars.setdefault(period, _gap(ref, period))
    return [bars[p] for p in sorted(bars)]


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
