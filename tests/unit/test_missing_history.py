"""A provider is asked only for history that is not stored (contract §3.4)."""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import datetime, timedelta
from itertools import pairwise
from pathlib import Path

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.historic_path import HistoricService, HistoryStatus
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.application.ports import FetchResult
from pricing_oracle.application.schedule import HistorySchedule
from pricing_oracle.domain.calculated import SeriesRef
from pricing_oracle.domain.candles import BarChanged, ChangeReason, Interval, SeriesKey
from pricing_oracle.domain.catalogue import MarketConfig
from pricing_oracle.domain.prices import Source

from ..conftest import HOUR, T0, FakeCandleFeed, FakeClock, market

H1 = Interval.HOUR
DAY = timedelta(days=1)
BTC = SeriesKey(Source.COINBASE, "BTC", "BTC-coinbase", H1)
MIDNIGHT = Interval.DAY.floor(T0)
# The catalogue loads the last 2 days in advance. The provider has 40.
PRELOAD = MIDNIGHT - 2 * DAY
LISTED = MIDNIGHT - 40 * DAY


def coinbase(*missing: datetime, first: datetime = LISTED) -> FakeCandleFeed:
    feed = FakeCandleFeed(Source.COINBASE)
    feed.hold(*(s for s in H1.starts(first, T0) if s not in missing))
    return feed


def plan(
    store: SqliteCandleStore, clock: FakeClock, *feeds: FakeCandleFeed, config: MarketConfig | None = None
) -> tuple[HistoricService, HistorySchedule, list[BarChanged]]:
    config = config or market(start=PRELOAD, live={"XRP": ["coinbase"]})
    registry = InstrumentRegistry(config)
    told: list[BarChanged] = []
    history = HistoricService(config, registry, {f.source: f for f in feeds}, store, clock, on_change=told.append)
    return history, HistorySchedule(history, registry, clock), told


def btc_hours(feed: FakeCandleFeed) -> list[tuple[datetime, datetime]]:
    return [
        r
        for r, name, i in zip(feed.asked, feed.instruments, feed.intervals, strict=True)
        if (name, i) == ("BTC-coinbase", H1)
    ]


async def test_act_mdp_28_older_history_is_read_once_and_only_the_missing_part(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    feed = coinbase()
    history, schedule, told = plan(store, clock, feed)
    await schedule.load(Source.COINBASE)
    assert btc_hours(feed) == [(PRELOAD, T0)]
    feed.reset()
    told.clear()

    wanted = MIDNIGHT - 30 * DAY
    before = await history.series("BTC", H1, wanted, T0)
    assert before.history_status is HistoryStatus.LOADING and before.candles[0].period_start == PRELOAD
    assert feed.calls == 0, "a query never waits for the provider"
    await history.series("BTC", H1, wanted + DAY, T0)
    await schedule.load(Source.COINBASE)
    asked = sorted(btc_hours(feed))
    assert (asked[0][0], asked[-1][1]) == (wanted, PRELOAD)
    assert all(a[1] == b[0] for a, b in pairwise(asked)), "no hour is asked for twice"
    [event] = [e for e in told if e.asset == "BTC" and e.interval is H1]
    assert (event.reason, event.period_start, event.period_end) == (ChangeReason.LOADED, wanted, PRELOAD)

    feed.reset()
    after = await history.series("BTC", H1, wanted, T0)
    await schedule.load(Source.COINBASE)
    assert after.history_status is HistoryStatus.READY and after.candles[0].period_start == wanted
    assert len(after.candles) == (T0 - wanted) / HOUR and not any(c.is_gap for c in after.candles)
    assert feed.calls == 0


async def test_act_mdp_29_nothing_before_the_first_date_is_requested(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    listed = MIDNIGHT - DAY
    feed = coinbase(first=listed + 5 * HOUR)
    history, schedule, _ = plan(store, clock, feed)
    await schedule.load(Source.COINBASE)
    assert btc_hours(feed) == [(listed, T0)], "the first load starts at the first date too"
    feed.reset()
    for _ in range(3):
        series = await history.series("BTC", H1, listed - 60 * DAY, listed - 50 * DAY)
        assert (series.history_status, series.candles) == (HistoryStatus.READY, [])
        assert series.first_available == listed + 5 * HOUR
        await schedule.load(Source.COINBASE)
    assert (feed.calls, feed.first_asked) == (0, 0)


async def test_older_history_stops_at_the_first_date(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed = coinbase()
    history, schedule, _ = plan(store, clock, feed)
    await schedule.load(Source.COINBASE)
    assert (await history.series("BTC", H1, T0 - DAY)).first_available == LISTED
    feed.reset()
    start = LISTED - 1000 * DAY
    for _ in range(3):
        early = await history.series("BTC", H1, start, start + DAY)
        assert (early.history_status, early.first_available) == (HistoryStatus.READY, LISTED)
        await schedule.load(Source.COINBASE)
    assert feed.calls == 0, "a query that ends before the first date starts no read"
    start = LISTED - 10 * DAY
    assert (await history.series("BTC", H1, start, LISTED + DAY)).history_status is HistoryStatus.LOADING
    await schedule.load(Source.COINBASE)
    assert min(btc_hours(feed))[0] == LISTED
    assert (await history.series("BTC", H1, start, LISTED + DAY)).history_status is HistoryStatus.READY


async def test_act_mdp_30_a_failure_is_not_an_empty_answer(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed = coinbase()
    history, schedule, _ = plan(store, clock, feed)
    await schedule.load(Source.COINBASE)
    wanted = PRELOAD - DAY
    await history.series("BTC", H1, wanted)
    feed.fail = True
    await schedule.load(Source.COINBASE)
    assert (await history.series("BTC", H1, wanted)).history_status is HistoryStatus.LOADING
    feed.fail = False
    await schedule.load(Source.COINBASE)
    series = await history.series("BTC", H1, wanted, T0)
    assert series.history_status is HistoryStatus.READY and series.candles[0].period_start == wanted


async def test_act_mdp_31_an_old_gap_is_checked_every_30_days(store: SqliteCandleStore, clock: FakeClock) -> None:
    hole = PRELOAD - 20 * DAY
    feed = coinbase(hole)
    _, schedule, _ = plan(store, clock, feed, config=market(start=LISTED))
    await schedule.load(Source.COINBASE)
    assert await store.curated_bars("house", "BTC", H1, hole, hole + HOUR) == []
    feed.hold(hole)

    def asked_again() -> bool:
        return any(start <= hole < end for start, end in btc_hours(feed))

    feed.reset()
    clock.advance(days=29)
    await schedule.load(Source.COINBASE)
    assert not asked_again()
    clock.advance(days=1)
    await schedule.load(Source.COINBASE)
    assert asked_again()
    [found] = await store.curated_bars("house", "BTC", H1, hole, hole + HOUR)
    assert (found.version, found.source) == (1, Source.COINBASE)
    feed.reset()
    await schedule.load(Source.COINBASE)
    assert not asked_again()


async def test_an_earlier_start_date_in_the_catalogue_reads_the_extra_years(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    await plan(store, clock, coinbase())[1].load(Source.COINBASE)
    feed = coinbase()
    _, schedule, _ = plan(store, clock, feed, config=market(start=PRELOAD - 5 * DAY))
    await schedule.load(Source.COINBASE)
    assert btc_hours(feed) == [(PRELOAD - 5 * DAY, PRELOAD)]


async def test_a_first_date_is_looked_up_again_after_30_days_when_older_is_asked_for(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    listed = MIDNIGHT - DAY
    feed = coinbase(first=listed)
    history, schedule, _ = plan(store, clock, feed)
    await schedule.load(Source.COINBASE)
    feed.hold(*H1.starts(LISTED, T0))
    clock.advance(days=30)
    await schedule.load(Source.COINBASE)
    assert (await history.series("BTC", H1, T0 - DAY)).first_available == listed
    feed.reset()
    await history.series("BTC", H1, LISTED, T0)
    await schedule.load(Source.COINBASE)
    assert feed.first_asked == 1
    assert (await history.series("BTC", H1, LISTED, T0)).candles[0].period_start == LISTED


async def test_a_backfill_waits_until_the_first_provider_was_asked(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed, okx = coinbase(), FakeCandleFeed(Source.OKX)
    okx.hold(*H1.starts(LISTED, T0), close="101")
    history, schedule, _ = plan(store, clock, feed, okx)
    for source in (Source.COINBASE, Source.OKX):
        await schedule.load(source)
    wanted = PRELOAD - DAY
    await history.series("BTC", H1, wanted)
    await schedule.load(Source.OKX)
    loading = await history.series("BTC", H1, wanted, T0)
    assert loading.history_status is HistoryStatus.LOADING and loading.candles[0].period_start == PRELOAD
    await schedule.load(Source.COINBASE)
    ready = await history.series("BTC", H1, wanted, T0)
    assert {(c.source, c.version) for c in ready.candles} == {(Source.COINBASE, 1)}


async def test_a_query_wakes_the_loader(store: SqliteCandleStore, clock: FakeClock) -> None:
    history, schedule, told = plan(store, clock, coinbase())
    await schedule.load(Source.COINBASE)
    told.clear()
    loader = asyncio.create_task(schedule._load_forever(Source.COINBASE))
    await asyncio.sleep(0.2)
    await history.series("BTC", H1, PRELOAD - DAY)
    async with asyncio.timeout(5):
        while not told:  # noqa: ASYNC110
            await asyncio.sleep(0.01)
    loader.cancel()


async def test_a_store_from_before_this_version_is_kept(tmp_path: Path, clock: FakeClock) -> None:
    path = tmp_path / "old.db"
    old = sqlite3.connect(path)
    old.execute(
        "CREATE TABLE load_state (provider TEXT NOT NULL, instrument TEXT NOT NULL, interval TEXT NOT NULL,"
        " loaded_to TEXT NOT NULL, complete INTEGER NOT NULL, PRIMARY KEY (provider, instrument, interval))"
    )
    old.execute("INSERT INTO load_state VALUES ('coinbase','BTC-coinbase','1h',?,1)", (T0.isoformat(),))
    old.commit()
    old.close()
    store = SqliteCandleStore(path)
    feed = coinbase()
    history, schedule, _ = plan(store, clock, feed)
    await schedule.load(Source.COINBASE)
    assert btc_hours(feed) == [], "what was loaded is not loaded again"
    await history.series("BTC", H1, PRELOAD - DAY)
    await schedule.load(Source.COINBASE)
    assert btc_hours(feed) == [(PRELOAD - DAY, PRELOAD)]
    store.close()


async def two_providers(
    store: SqliteCandleStore, clock: FakeClock, first: datetime = LISTED
) -> tuple[FakeCandleFeed, HistoricService, HistorySchedule, list[BarChanged]]:
    """Coinbase from `first`, OKX from LISTED and past now, both loaded."""
    feed, okx = coinbase(first=first), FakeCandleFeed(Source.OKX)
    okx.hold(*H1.starts(LISTED, T0 + DAY), close="101")
    history, schedule, told = plan(store, clock, feed, okx)
    for source in (Source.COINBASE, Source.OKX):
        await schedule.load(source)

    async def pass_time(seconds: float) -> None:
        clock.advance(seconds=seconds)

    schedule.sleep = pass_time
    return feed, history, schedule, told


async def test_during_an_outage_the_next_provider_fills_in_without_a_query(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    feed, history, schedule, told = await two_providers(store, clock)
    feed.fail = True
    clock.advance(hours=5, minutes=1)
    told.clear()
    await schedule._refresh_provider(Source.OKX)
    await schedule._refresh_provider(Source.COINBASE)
    late = await store.curated_bars("house", "BTC", H1, T0, T0 + DAY)
    assert [(c.period_start, c.source) for c in late] == [(T0 + i * HOUR, Source.OKX) for i in range(5)]
    assert any(e.asset == "BTC" and e.interval is H1 for e in told)
    # Asking for older history, which cannot be read now, does not hide those bars.
    wide = await history.series("BTC", H1, PRELOAD - DAY, include_calculated=True)
    assert (wide.history_status, wide.stale) == (HistoryStatus.LOADING, False)
    assert wide.candles[-1].period_start == T0 + 4 * HOUR and not any(c.calculated for c in wide.candles)


async def test_nothing_is_calculated_where_the_next_provider_has_the_bar(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    feed, history, _, _ = await two_providers(store, clock)
    feed.fail = True
    clock.advance(hours=5, minutes=10)
    okx = history.key(Source.OKX, "BTC", H1)
    assert okx is not None
    await history.advance(okx)
    await history.series("BTC", H1, T0 + 3 * HOUR)
    assert await store.calculated_bars(SeriesRef("house", "BTC", H1), LISTED, T0 + DAY) == []


async def test_older_history_of_the_next_provider_is_loading_too(store: SqliteCandleStore, clock: FakeClock) -> None:
    listed = PRELOAD - 5 * DAY
    _, history, schedule, _ = await two_providers(store, clock, listed)
    assert (await history.series("BTC", H1, LISTED, T0)).history_status is HistoryStatus.LOADING
    await schedule.load(Source.OKX)
    half = await history.series("BTC", H1, LISTED, T0, include_calculated=True)
    assert half.history_status is HistoryStatus.LOADING and not any(c.calculated for c in half.candles)
    await schedule.load(Source.COINBASE)
    full = await history.series("BTC", H1, LISTED, T0, include_calculated=True)
    assert full.history_status is HistoryStatus.READY
    assert [c.source for c in full.candles] == [
        Source.OKX if p < listed else Source.COINBASE for p in H1.starts(LISTED, T0)
    ]
    assert await store.calculated_bars(SeriesRef("house", "BTC", H1), LISTED, T0) == []


async def test_a_first_date_looked_up_in_vain_is_not_looked_up_again(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    feed = coinbase()
    history, schedule, _ = plan(store, clock, feed)
    await schedule.load(Source.COINBASE)
    clock.advance(days=31)
    await schedule.load(Source.COINBASE)
    feed.reset()
    for _ in range(3):
        early = await history.series("BTC", H1, LISTED - 9 * DAY, LISTED - 8 * DAY)
        assert early.history_status is HistoryStatus.READY
        await schedule.load(Source.COINBASE)
        clock.advance(minutes=1)
    assert (feed.first_asked, [r for r in btc_hours(feed) if r[0] < PRELOAD]) == (1, [])


async def test_only_old_gaps_that_failed_are_asked_for_again(
    store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    holes = [LISTED + DAY, LISTED + 15 * DAY]
    feed = coinbase(*holes)
    history, schedule, _ = plan(store, clock, feed, config=market(start=LISTED))
    await schedule.load(Source.COINBASE)
    clock.advance(days=31)
    await history.advance(BTC)
    feed.reset()
    answer = feed.fetch

    async def fetch(key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult:
        result = await answer(key, start, end, now)
        if start == holes[1]:
            raise ConnectionError
        return result

    monkeypatch.setattr(feed, "fetch", fetch)

    def asked() -> list[datetime]:
        return [start for start, _ in btc_hours(feed) if start in holes]

    for _ in range(3):
        await schedule.load(Source.COINBASE)
    assert asked() == holes
    clock.advance(hours=1)
    await schedule.load(Source.COINBASE)
    assert asked() == [*holes, holes[1]]


async def test_a_storage_fault_does_not_end_the_schedule(
    store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fails(*_: object) -> None:
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr(store, "outdated_calculations", fails)
    _, schedule, _ = plan(store, clock, coinbase())
    await schedule.load(Source.COINBASE)


async def test_a_query_between_two_hours_is_ready_once_the_next_hour_is_read(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    history, schedule, _ = plan(store, clock, coinbase())
    await schedule.load(Source.COINBASE)
    start = PRELOAD - DAY + timedelta(minutes=30)
    assert (await history.series("BTC", H1, start, T0)).history_status is HistoryStatus.LOADING
    await schedule.load(Source.COINBASE)
    assert (await history.series("BTC", H1, start, T0)).history_status is HistoryStatus.READY
    assert not history.older_wanted(Source.COINBASE).is_set()


async def test_a_hole_is_calculated_while_the_next_provider_has_never_answered(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    hole = T0 - 5 * HOUR
    okx = FakeCandleFeed(Source.OKX)
    okx.fail = True
    history, schedule, _ = plan(store, clock, coinbase(hole), okx)
    for source in (Source.COINBASE, Source.OKX):
        await schedule.load(source)
    series = await history.series("BTC", H1, PRELOAD, include_calculated=True)
    assert series.history_status is HistoryStatus.READY
    assert [c.period_start for c in series.candles if c.calculated or c.is_gap] == [hole]
    assert not any(c.is_gap for c in series.candles)


async def test_a_hole_the_next_provider_may_fill_is_loading(store: SqliteCandleStore, clock: FakeClock) -> None:
    hole, wanted = PRELOAD - 5 * HOUR, PRELOAD - DAY
    okx = FakeCandleFeed(Source.OKX)
    okx.hold(*H1.starts(LISTED, T0), close="101")
    history, schedule, _ = plan(store, clock, coinbase(hole), okx)
    for source in (Source.COINBASE, Source.OKX):
        await schedule.load(source)
    await history.series("BTC", H1, wanted, T0, provider=Source.COINBASE)
    await schedule.load(Source.COINBASE)
    assert (await history.series("BTC", H1, wanted, T0)).history_status is HistoryStatus.LOADING
    await schedule.load(Source.OKX)
    series = await history.series("BTC", H1, wanted, T0)
    assert series.history_status is HistoryStatus.READY
    assert [c.period_start for c in series.candles if c.source is Source.OKX] == [hole]


async def test_old_gaps_are_left_alone_while_the_provider_is_down(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed = coinbase(*(LISTED + i * 13 * DAY + DAY for i in range(3)))
    history, schedule, _ = plan(store, clock, feed, config=market(start=LISTED))
    await schedule.load(Source.COINBASE)
    clock.advance(days=31)
    await history.advance(BTC)
    feed.reset()
    feed.fail = True
    await schedule.load(Source.COINBASE)
    assert len([r for r in btc_hours(feed) if r[0] < PRELOAD]) == 2
