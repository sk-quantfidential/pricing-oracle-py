"""History is refreshed just after each close, whenever the process started (ACT-MDP-21)."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.historic_path import HistoricService
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.application.ports import FetchResult
from pricing_oracle.application.schedule import HistorySchedule, next_refresh
from pricing_oracle.domain.candles import Interval, SeriesKey
from pricing_oracle.domain.prices import Source

from ..conftest import HOUR, START, T0, FakeCandleFeed, FakeClock, market

BTC = SeriesKey(Source.COINBASE, "BTC", "BTC-coinbase", Interval.HOUR)


@pytest.mark.parametrize(
    ("now", "every", "expected"),
    [
        ((10, 0, 0), 60, (10, 0, 30)),
        ((10, 0, 30), 60, (11, 0, 30)),
        ((10, 47, 12), 60, (11, 0, 30)),
        ((10, 47, 12), 15, (11, 0, 30)),
        ((10, 31, 0), 15, (10, 45, 30)),
    ],
)
def test_act_mdp_21_refreshes_follow_the_clock(
    now: tuple[int, int, int], every: int, expected: tuple[int, int, int]
) -> None:
    def at(t: tuple[int, int, int]) -> datetime:
        return datetime(2026, 12, 14, *t, tzinfo=UTC)

    assert next_refresh(at(now), timedelta(minutes=every)) == at(expected)


def schedule(
    store: SqliteCandleStore, clock: FakeClock, feed: FakeCandleFeed, on_sleep: object = None
) -> HistorySchedule:
    config = market()
    registry = InstrumentRegistry(config)

    async def sleep(seconds: float) -> None:
        clock.advance(seconds=seconds)
        if callable(on_sleep):
            on_sleep()

    history = HistoricService(config, registry, {feed.source: feed}, store, clock)
    return HistorySchedule(history, registry, clock, sleep=sleep)


async def test_first_loads_take_collateral_first(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed = FakeCandleFeed(Source.COINBASE)
    feed.hold(*(START + i * HOUR for i in range(6)))
    await schedule(store, clock, feed).load(Source.COINBASE)
    assert list(dict.fromkeys(feed.instruments)) == ["BTC-coinbase", "ETH-coinbase", "XRP-coinbase"]


async def test_a_late_bar_is_asked_for_each_minute(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed = FakeCandleFeed(Source.COINBASE)
    feed.hold(*(START + i * HOUR for i in range(6)))
    waits = 0

    def on_sleep() -> None:
        nonlocal waits
        waits += 1
        if waits == 2:
            feed.hold(T0)

    plan = schedule(store, clock, feed, on_sleep)
    await plan.load(Source.COINBASE)
    clock.advance(hours=1, seconds=30)
    await plan.refresh()
    assert waits == 2
    [newest] = await store.curated_bars("house", "BTC", Interval.HOUR, T0, T0 + HOUR)
    assert newest.source is Source.COINBASE
    assert newest.recorded_at is not None and newest.recorded_at - (T0 + HOUR) < timedelta(minutes=5)


async def test_a_bar_that_never_comes_does_not_hold_the_refresh(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed = FakeCandleFeed(Source.COINBASE)
    feed.hold(*(START + i * HOUR for i in range(6)))
    plan = schedule(store, clock, feed)
    await plan.load(Source.COINBASE)
    clock.advance(hours=1, seconds=30)
    await plan.refresh()
    assert clock.now() - (T0 + HOUR) <= timedelta(minutes=6)
    assert [m.period_start for m in await store.missing(BTC)] == [T0]


async def test_a_provider_that_is_down_is_caught_up_later(store: SqliteCandleStore, clock: FakeClock) -> None:
    feed = FakeCandleFeed(Source.COINBASE)
    feed.hold(*(START + i * HOUR for i in range(6)))
    plan = schedule(store, clock, feed)
    await plan.load(Source.COINBASE)
    clock.advance(hours=3)
    feed.fail = True
    await plan.refresh()
    feed.fail = False
    feed.hold(T0, T0 + HOUR, T0 + 2 * HOUR)
    await plan.refresh()
    assert len(await store.curated_bars("house", "BTC", Interval.HOUR, T0, T0 + 3 * HOUR)) == 3


async def test_act_mdp_21_a_start_just_before_the_hour_does_not_miss_the_next_close(
    store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    feed = FakeCandleFeed(Source.COINBASE)
    feed.hold(*(START + i * HOUR for i in range(6)))
    await schedule(store, clock, feed).load(Source.COINBASE)
    feed.hold(*(T0 + i * HOUR for i in range(4)))
    fetch = feed.fetch

    async def no_newest_xrp(key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult:
        answer = await fetch(key, start, end, now)
        late = [c.period_start for c in answer.candles if key.asset == "XRP" and c.period_start == T0]
        return FetchResult([c for c in answer.candles if c.period_start not in late], [*answer.missing, *late])

    monkeypatch.setattr(feed, "fetch", no_newest_xrp)
    # The first refresh waits for XRP's late bar past the next close.
    clock.current = T0 + HOUR + timedelta(minutes=57, seconds=40)
    sleeps = 0

    def stop_after_a_while() -> None:
        nonlocal sleeps
        sleeps += 1
        if sleeps > 7:
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await schedule(store, clock, feed, stop_after_a_while)._refresh_forever()
    [closed] = await store.curated_bars("house", "BTC", Interval.HOUR, T0 + HOUR, T0 + 2 * HOUR)
    assert closed.recorded_at is not None and closed.recorded_at - (T0 + 2 * HOUR) <= timedelta(minutes=5)
