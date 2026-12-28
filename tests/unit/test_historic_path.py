"""Historic path: provider bars, curated series, repair, supersede, gaps, known_at, store immutability (contract §3)."""

from __future__ import annotations

import asyncio
import sqlite3
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.historic_path import (
    HistoricService,
    HistoryStatus,
    RangeTooLong,
    SeriesNotOffered,
    SourceUnavailable,
)
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.domain.calculated import SeriesRef, fill
from pricing_oracle.domain.candles import BarChanged, Candle, ChangeReason, GapReason, Interval, SeriesKey
from pricing_oracle.domain.catalogue import MarketConfig
from pricing_oracle.domain.prices import Source

from ..conftest import HOUR, START, T0, FakeCandleFeed, FakeClock, bar, market

H1 = Interval.HOUR
REF = SeriesRef("house", "BTC", H1)
# History starts at midnight; bars begin at START (03:00), so 00:00 to 02:00 is before the first bar.
ALL = [START + i * HOUR for i in range(6)]


def service(
    store: SqliteCandleStore, clock: FakeClock, *feeds: FakeCandleFeed, config: MarketConfig | None = None
) -> HistoricService:
    config = config or market()
    return HistoricService(config, InstrumentRegistry(config), {f.source: f for f in feeds}, store, clock)


def key(source: Source = Source.COINBASE) -> SeriesKey:
    return SeriesKey(source, "BTC", f"BTC-{source}", H1)


async def load(svc: HistoricService) -> None:
    for source in svc.feeds:
        while not await svc.advance(key(source)):
            pass


def feed(source: Source, *starts: datetime, close: str = "100") -> FakeCandleFeed:
    f = FakeCandleFeed(source)
    f.hold(*starts, close=close)
    return f


class TestLoading:
    async def test_stores_bars_and_records_what_the_provider_owes(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL[:2], *ALL[3:]))
        await load(svc)
        assert len(await store.provider_bars(key(), START, T0)) == 5
        # Hours before the provider's first bar are not missing: it did not list the asset yet.
        assert [m.period_start for m in await store.missing(key())] == [ALL[2]]

    async def test_provider_failure_keeps_the_place(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)
        coinbase.fail = True
        with pytest.raises(SourceUnavailable):
            await svc.advance(key())
        assert await store.load_state(key(), T0) is None

    async def test_long_history_is_read_in_chunks(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase = feed(Source.COINBASE, T0 - timedelta(days=30), *ALL)
        svc = service(store, clock, coinbase, config=market(start=T0 - timedelta(days=30)))
        assert not await svc.advance(key())
        assert (await svc.series("BTC", H1, START)).history_status is HistoryStatus.LOADING
        await load(svc)
        assert coinbase.calls == 3
        assert (await svc.series("BTC", H1, START)).history_status is HistoryStatus.READY

    async def test_act_mdp_19_a_restart_serves_history_and_asks_only_for_new_bars(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        await load(service(store, clock, feed(Source.COINBASE, *ALL)))
        coinbase = feed(Source.COINBASE, *ALL, T0)
        restarted = service(store, clock, coinbase)
        assert len((await restarted.series("BTC", H1, START, T0)).candles) == 6
        assert coinbase.calls == 0
        clock.advance(hours=1)
        await load(restarted)
        assert coinbase.calls == 1 and coinbase.asked == [(T0, T0 + HOUR)]

    async def test_act_mdp_20_every_providers_bars_are_kept(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL), feed(Source.OKX, *ALL, close="101"))
        await load(svc)
        for source, close in ((Source.COINBASE, "100"), (Source.OKX, "101")):
            series = await svc.series("BTC", H1, START, T0, provider=source)
            assert {(c.source, c.close) for c in series.candles} == {(source, Decimal(close))}
            assert len(series.candles) == 6 and series.policy is None


class TestCurating:
    async def test_a_bar_the_first_provider_owes_is_backfilled_meanwhile(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL[1:4], ALL[5], ALL[0]), feed(Source.OKX, *ALL))
        await load(svc)
        curated = await store.curated_bars("house", "BTC", H1, START, T0)
        assert [(c.period_start, c.source) for c in curated if c.backfilled] == [(ALL[4], Source.OKX)]
        assert [m.period_start for m in await store.missing(key())] == [ALL[4]], "it is still asked for"

    async def test_act_mdp_15_backfills_from_the_next_provider_after_the_window(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL[:2], *ALL[3:])
        svc = service(store, clock, coinbase, feed(Source.OKX, *ALL, close="101"))
        await load(svc)
        clock.advance(days=7)
        await svc.retry_missing(key())
        [filled] = await store.curated_bars("house", "BTC", H1, ALL[2], ALL[3])
        assert (filled.source, filled.backfilled, filled.is_gap) == (Source.OKX, True, False)
        assert await store.missing(key()) == []

    async def test_act_mdp_15_no_provider_gives_a_calculated_candle_or_a_gap(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL[:2], *ALL[3:]))
        await load(svc)
        clock.advance(days=8)
        await svc.retry_missing(key())
        assert await store.curated_bars("house", "BTC", H1, ALL[2], ALL[3]) == []
        gap = (await svc.series("BTC", H1, START, T0)).candles[2]
        assert gap.is_gap and gap.gap_reason is GapReason.NO_SOURCE and gap.close is None
        filled = (await svc.series("BTC", H1, START, T0, include_calculated=True)).candles[2]
        assert filled.calculated and filled.close == Decimal(100)

    async def test_an_old_hole_is_filled_at_the_first_load(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        old = T0 - timedelta(days=9)
        config = market(start=old - HOUR)
        hours = [old + i * HOUR for i in range(4)]
        for feeds in ([Source.COINBASE, Source.OKX], [Source.OKX, Source.COINBASE]):
            own = SqliteCandleStore(":memory:")
            parts = {
                Source.COINBASE: feed(Source.COINBASE, hours[0], *hours[2:]),
                Source.OKX: feed(Source.OKX, *hours, close="101"),
            }
            svc = service(own, clock, *(parts[f] for f in feeds), config=config)
            await load(svc)
            [filled] = await own.curated_bars("house", "BTC", H1, hours[1], hours[2])
            assert filled.source is Source.OKX and filled.backfilled
            own.close()

    async def test_act_mdp_16_a_late_bar_supersedes_a_backfill(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL[:2], *ALL[3:])
        svc = service(store, clock, coinbase, feed(Source.OKX, *ALL, close="101"))
        await load(svc)
        # A query needs the bar now, so it is filled at once.
        series = await svc.series("BTC", H1, START, T0)
        assert (series.candles[2].source, series.candles[2].backfilled) == (Source.OKX, True)
        assert len(await store.missing(key())) == 1
        before = clock.now()
        clock.advance(minutes=30)
        coinbase.hold(ALL[2])
        assert await svc.retry_missing(key()) == 1
        [now] = await store.curated_bars("house", "BTC", H1, ALL[2], ALL[3])
        [then] = await store.curated_bars("house", "BTC", H1, ALL[2], ALL[3], before)
        assert (now.version, now.source, now.backfilled) == (2, Source.COINBASE, False)
        assert (then.version, then.source, then.backfilled) == (1, Source.OKX, True)

    async def test_act_mdp_22_a_corrected_bar_is_kept_and_known_at_shows_the_original(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)
        await load(svc)
        before = clock.now()
        clock.advance(minutes=1)
        await store.put_curated("house", [replace(bar(ALL[1], close="99"), corrected=True, version=2)], clock.now())
        clock.advance(minutes=1)
        # The provider restating its bar does not undo an approved correction.
        await store.put_provider(key(), [bar(ALL[1], close="98")], clock.now())
        latest = (await svc.series("BTC", H1, START, T0)).candles[1]
        original = (await svc.series("BTC", H1, START, T0, known_at=before)).candles[1]
        assert (latest.close, latest.corrected) == (Decimal(99), True)
        assert (original.close, original.corrected) == (Decimal(100), False)

    async def test_a_just_closed_bar_is_late_not_a_gap(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL[:5]))
        await load(svc)
        clock.advance(minutes=4)
        assert len((await svc.series("BTC", H1, START, T0)).candles) == 5
        clock.advance(minutes=1)
        assert (await svc.series("BTC", H1, START, T0)).candles[5].is_gap

    async def test_policies_keep_separate_series(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        term = {"policy_id": "okx-only", "history_providers": {"BTC": ["okx"]}}
        config = market(extra_policies=(term,))
        svc = service(store, clock, feed(Source.COINBASE, *ALL), feed(Source.OKX, *ALL, close="101"), config=config)
        await load(svc)
        house = await svc.series("BTC", H1, START, T0)
        only = await svc.series("BTC", H1, START, T0, policy="okx-only")
        assert {c.close for c in house.candles} == {Decimal(100)}
        assert {(c.close, c.backfilled) for c in only.candles} == {(Decimal(101), False)}


class TestSeries:
    @pytest.mark.parametrize(("minutes", "stale"), [(0, False), (59, False), (65, False), (66, True)])
    async def test_act_mdp_02_freshness_runs_from_the_close(
        self, store: SqliteCandleStore, clock: FakeClock, minutes: int, stale: bool
    ) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL))
        await load(svc)
        clock.advance(minutes=minutes)
        series = await svc.series("BTC", H1, START)
        assert series.latest_event_time == T0
        assert series.stale is stale

    async def test_range_limits(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, FakeCandleFeed(Source.COINBASE))
        with pytest.raises(RangeTooLong):
            await svc.series("BTC", H1, T0 - 2001 * HOUR, T0)
        with pytest.raises(ValueError):
            await svc.series("BTC", H1, T0, T0 - HOUR)

    async def test_a_provider_without_history_is_not_offered(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, FakeCandleFeed(Source.COINBASE))
        with pytest.raises(SeriesNotOffered):
            await svc.series("XRP", H1, START, provider=Source.OKX)
        with pytest.raises(SeriesNotOffered):
            await svc.series("BTC", H1, START, policy="nothing")


class TestStore:
    async def test_identical_bar_is_not_a_new_version(self, store: SqliteCandleStore) -> None:
        assert await store.put_provider(key(), [bar(START)], T0) == 1
        assert await store.put_provider(key(), [bar(START)], T0) == 0
        assert await store.put_provider(key(), [bar(START, close="99")], T0) == 1
        [latest] = await store.provider_bars(key(), START, T0)
        assert latest.version == 2

    async def test_rows_cannot_be_updated_or_deleted(self, store: SqliteCandleStore) -> None:
        await store.put_provider(key(), [bar(START)], T0)
        await store.put_curated("house", [bar(START)], T0)
        await store.put_calculated(REF, fill(REF, [bar(START)], T0), T0)
        for table in ("provider_bars", "curated_bars", "calculated_candle_data"):
            with pytest.raises(sqlite3.DatabaseError, match="append-only"):
                store._conn.execute(f"UPDATE {table} SET close='1'")
            with pytest.raises(sqlite3.DatabaseError, match="append-only"):
                store._conn.execute(f"DELETE FROM {table}")

    def test_candle_guards(self) -> None:
        with pytest.raises(ValueError):
            Candle("BTC", H1, START, *(None,) * 6, backfilled=True, gap_reason=GapReason.NO_SOURCE)
        with pytest.raises(ValueError):
            Candle("BTC", H1, START, *(None,) * 4, None, Source.COINBASE)


class TestTogether:
    """Queries, refreshes and corrections happen at once, and the process can stop at any point."""

    def holed(self, store: SqliteCandleStore, clock: FakeClock) -> tuple[HistoricService, FakeCandleFeed]:
        coinbase = feed(Source.COINBASE, *ALL[:2], *ALL[3:])
        return service(store, clock, coinbase, feed(Source.OKX, *ALL[:2], *ALL[3:], close="101")), coinbase

    async def load(self, svc: HistoricService) -> None:
        """OKX's bar for the hole is stored but not used yet, as when the process stopped in between."""
        await load(svc)
        await svc.store.put_provider(key(Source.OKX), [bar(ALL[2], Source.OKX, "101")], svc.clock.now())

    async def hole(self, store: SqliteCandleStore) -> Candle:
        [found] = await store.curated_bars("house", "BTC", H1, ALL[2], ALL[3])
        return found

    async def test_queries_at_once_store_one_version(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc, _ = self.holed(store, clock)
        await self.load(svc)
        await asyncio.gather(*(svc.series("BTC", H1, START, T0) for _ in range(5)))
        assert (await self.hole(store)).version == 1

    async def test_a_query_cannot_put_a_backfill_over_the_real_bar(
        self, store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        svc, coinbase = self.holed(store, clock)
        await self.load(svc)
        coinbase.hold(ALL[2])
        put, reached, go = store.put_curated, asyncio.Event(), asyncio.Event()

        async def slow(policy: str, bars: list[Candle], at: datetime) -> int:
            reached.set()
            await go.wait()
            return await put(policy, bars, at)

        monkeypatch.setattr(store, "put_curated", slow)
        query = asyncio.create_task(svc.series("BTC", H1, START, T0))
        await reached.wait()
        refresh = asyncio.create_task(svc.retry_missing(key()))
        await asyncio.sleep(0.05)
        go.set()
        await asyncio.gather(query, refresh)
        found = await self.hole(store)
        assert (found.source, found.version, found.backfilled) == (Source.COINBASE, 2, False)

    async def test_a_correction_made_meanwhile_is_kept(
        self, store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        svc, _ = self.holed(store, clock)
        await self.load(svc)
        put = store.put_curated

        async def after_a_correction(policy: str, bars: list[Candle], at: datetime) -> int:
            await put(policy, [replace(bar(ALL[2], close="99"), corrected=True)], at)
            return await put(policy, bars, at)

        monkeypatch.setattr(store, "put_curated", after_a_correction)
        shown = (await svc.series("BTC", H1, START, T0)).candles[2]
        assert (shown.close, shown.corrected) == (Decimal(99), True)

    async def test_a_stop_before_curating_is_made_good(
        self, store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)

        async def stop(*_: object, **__: object) -> int:
            raise asyncio.CancelledError

        monkeypatch.setattr(svc, "curate", stop)
        with pytest.raises(asyncio.CancelledError):
            await svc.advance(key())
        await load(service(store, clock, coinbase))
        assert len(await store.curated_bars("house", "BTC", H1, START, T0)) == 6

    async def test_known_at_is_when_the_bar_arrived(
        self, store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)
        await load(svc)
        clock.advance(hours=1, seconds=30)
        coinbase.hold(T0)
        fetch = coinbase.fetch

        async def slow(*args: object) -> object:
            clock.advance(seconds=10)
            return await fetch(*args)  # type: ignore[arg-type]

        monkeypatch.setattr(coinbase, "fetch", slow)
        asked = clock.now()
        await svc.advance(key())
        for provider in (None, Source.COINBASE):
            then = await svc.series("BTC", H1, START, T0 + HOUR, provider=provider, known_at=asked)
            assert [c.period_start for c in then.candles] == ALL


class TestProvidersThatGiveNothing:
    async def test_an_empty_history_is_a_fault_not_a_finished_load(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase, okx = feed(Source.COINBASE), feed(Source.OKX, *ALL, close="101")
        svc = service(store, clock, coinbase, okx)
        await load(svc)
        assert svc.empty_histories() == [key()]
        assert not await svc.loaded(key())
        assert [c.source for c in (await svc.series("BTC", H1, START, T0)).candles] == [Source.OKX] * 6
        # Repaired: the whole history is read again.
        coinbase.hold(*ALL)
        clock.advance(hours=6)
        await load(svc)
        assert svc.empty_histories() == []
        assert len(await store.provider_bars(key(), START, T0)) == 6

    async def test_a_switched_off_provider_keeps_its_bars_and_rank(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        okx = feed(Source.OKX, *ALL, close="101")
        await load(service(store, clock, feed(Source.COINBASE, *ALL), okx))
        shown = (await service(store, clock, okx).series("BTC", H1, START, T0)).candles
        assert {(c.source, c.backfilled, c.version) for c in shown} == {(Source.COINBASE, False, 1)}

    async def test_act_mdp_02_a_missing_last_bar_is_a_gap_and_not_fresh(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL[:5]), feed(Source.OKX, *ALL))
        while not await svc.advance(key()):
            pass
        clock.advance(minutes=6)  # OKX has not been asked yet, so the gap is shown but not stored.
        shown = await svc.series("BTC", H1, START)
        assert [(c.period_start, c.version, c.recorded_at) for c in shown.candles if c.is_gap] == [(ALL[5], 0, None)]
        assert shown.latest_event_time == ALL[5]
        assert shown.stale

    async def test_a_bar_just_closed_is_not_taken_from_the_next_provider(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL), feed(Source.OKX, *ALL, T0, close="101"))
        await load(svc)
        clock.advance(hours=1, minutes=1)
        await svc.advance(key(Source.OKX))
        assert (await svc.series("BTC", H1, T0)).candles == []
        clock.advance(minutes=5)
        assert [c.source for c in (await svc.series("BTC", H1, T0)).candles] == [Source.OKX]


async def test_a_policy_has_no_gaps_before_its_own_providers_or_start(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    config = market(
        extra_policies=(
            {
                "policy_id": "okx-only",
                "effective_from": ALL[2].isoformat(),
                "live_providers": {"BTC": ["okx"]},
                "history_providers": {"BTC": ["okx"]},
            },
        )
    )
    svc = service(store, clock, feed(Source.COINBASE, *ALL), feed(Source.OKX, *ALL[4:], close="101"), config=config)
    await load(svc)
    shown = (await svc.series("BTC", H1, START, T0, policy="okx-only")).candles
    assert [(c.period_start, c.is_gap) for c in shown] == [(ALL[4], False), (ALL[5], False)]


class TestBarInProgress:
    async def test_act_mdp_24_only_on_request_from_the_same_provider_and_not_stored(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase, okx = feed(Source.COINBASE, *ALL), feed(Source.OKX, *ALL)
        svc = service(store, clock, coinbase, okx)
        await load(svc)
        clock.advance(minutes=10)
        assert (await svc.series("BTC", H1, START)).forming is None
        shown = await svc.series("BTC", H1, START, include_forming=True)
        assert shown.forming is not None
        assert (shown.forming.period_start, shown.forming.source, shown.latest_event_time) == (T0, Source.COINBASE, T0)
        assert await store.provider_bars(key(), T0, T0 + HOUR) == []
        assert await store.curated_bars("house", "BTC", H1, T0, T0 + HOUR) == []
        assert okx.formed == 0

    async def test_act_mdp_24_it_follows_the_provider_that_gave_the_latest_bar(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase, okx = feed(Source.COINBASE, *ALL[:5]), feed(Source.OKX, *ALL, close="101")
        svc = service(store, clock, coinbase, okx)
        await load(svc)
        clock.advance(minutes=10)
        shown = await svc.series("BTC", H1, START, include_forming=True)
        assert shown.candles[-1].source is Source.OKX
        assert shown.forming is not None and shown.forming.source is Source.OKX
        assert coinbase.formed == 0

    async def test_a_range_without_a_closed_bar_still_has_it(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, feed(Source.COINBASE, *ALL), feed(Source.OKX, *ALL))
        await load(svc)
        clock.advance(minutes=1)
        for provider, source in ((None, Source.COINBASE), (Source.OKX, Source.OKX)):
            shown = await svc.series("BTC", H1, T0, provider=provider, include_forming=True)
            assert shown.candles == []
            assert shown.forming is not None and shown.forming.source is source

    async def test_a_provider_that_hangs_does_not_hold_up_stored_history(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)
        svc.forming_wait_seconds = 0.02
        await load(svc)
        clock.advance(minutes=1)
        coinbase.hold_forming = asyncio.Event()
        for _ in range(3):
            async with asyncio.timeout(1):
                shown = await svc.series("BTC", H1, START, include_forming=True)
            assert (shown.forming, len(shown.candles)) == (None, 6)
            clock.advance(seconds=11)
        assert coinbase.formed == 1  # one read, shared, however long it takes
        coinbase.hold_forming.set()
        await asyncio.sleep(0.01)
        assert (await svc.series("BTC", H1, START, include_forming=True)).forming is not None
        assert coinbase.formed == 1
        # While the next read is slow the bar just read is shown, but not once it is old.
        coinbase.hold_forming = asyncio.Event()
        clock.advance(seconds=30)
        assert (await svc.series("BTC", H1, START, include_forming=True)).forming is not None
        clock.advance(seconds=1)
        assert (await svc.series("BTC", H1, START, include_forming=True)).forming is None

    async def test_a_read_that_never_answers_is_given_up_and_tried_again(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)
        svc.forming_limit_seconds = 0.01
        await load(svc)
        clock.advance(minutes=1)
        coinbase.hold_forming = asyncio.Event()
        assert (await svc.series("BTC", H1, START, include_forming=True)).forming is None
        coinbase.hold_forming = None
        clock.advance(seconds=10)
        assert (await svc.series("BTC", H1, START, include_forming=True)).forming is not None

    async def test_it_is_read_at_most_every_ten_seconds(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)
        await load(svc)
        await asyncio.gather(*(svc.series("BTC", H1, START, T0 + HOUR, include_forming=True) for _ in range(5)))
        assert coinbase.formed == 1
        clock.advance(seconds=10)
        await svc.series("BTC", H1, START, include_forming=True)
        assert coinbase.formed == 2

    async def test_none_for_the_past_or_when_the_provider_fails(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase = feed(Source.COINBASE, *ALL)
        svc = service(store, clock, coinbase)
        await load(svc)
        clock.advance(minutes=1)
        assert (await svc.series("BTC", H1, START, T0, include_forming=True)).forming is None
        assert (await svc.series("BTC", H1, START, known_at=clock.now(), include_forming=True)).forming is None
        coinbase.fail = True
        shown = await svc.series("BTC", H1, START, include_forming=True)
        assert (shown.forming, len(shown.candles)) == (None, 6)


class TestBarChanged:
    async def test_one_event_for_a_load_then_one_for_each_close_and_repair(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        changes: list[BarChanged] = []
        coinbase = feed(Source.COINBASE, *ALL[:2], *ALL[3:])
        svc = service(store, clock, coinbase)
        svc.on_change = changes.append
        await load(svc)
        assert [(c.period_start, c.period_end, c.reason) for c in changes] == [(START, T0, ChangeReason.LOADED)]
        clock.advance(hours=1, seconds=30)
        coinbase.hold(T0)
        await svc.advance(key())
        assert changes[1:] == [BarChanged("BTC", "house", H1, T0, 1, T0 + HOUR, ChangeReason.CLOSED)]
        coinbase.hold(ALL[2])
        await svc.retry_missing(key())
        assert (changes[2].period_start, changes[2].reason) == (ALL[2], ChangeReason.REPAIRED)
        await svc.advance(key())
        assert len(changes) == 3

    async def test_a_load_is_announced_even_if_its_end_fails_once(
        self, store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        changes: list[BarChanged] = []
        monkeypatch.setattr("pricing_oracle.application.historic_path.CHUNK", 5)
        svc = service(store, clock, feed(Source.COINBASE, *ALL))
        svc.on_change = changes.append
        assert not await svc.advance(key())
        put = store.put_curated

        async def fail(*_: object) -> int:
            raise sqlite3.OperationalError("disk full")

        monkeypatch.setattr(store, "put_curated", fail)
        with pytest.raises(sqlite3.OperationalError):
            await svc.advance(key())
        monkeypatch.setattr(store, "put_curated", put)
        assert await svc.advance(key())
        assert (START, ChangeReason.LOADED) in [(c.period_start, c.reason) for c in changes]

    async def test_a_load_that_changes_nothing_in_a_policy_says_nothing_about_it(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        changes: list[BarChanged] = []
        config = market(extra_policies=({"policy_id": "okx-only", "history_providers": {"BTC": ["okx"]}},))
        coinbase, okx = feed(Source.COINBASE, *ALL), feed(Source.OKX, *ALL[2:])
        svc = service(store, clock, coinbase, okx, config=config)
        svc.on_change = changes.append
        await load(svc)
        assert [(c.policy, c.period_start, c.period_end, c.reason) for c in changes] == [
            ("house", START, T0, ChangeReason.LOADED),
            ("okx-only", ALL[2], T0, ChangeReason.LOADED),
        ]
