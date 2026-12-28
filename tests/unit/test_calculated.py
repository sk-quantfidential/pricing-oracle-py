"""Calculated candles fill what no provider has, apart from market data and always marked (contract §3.5)."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application import historic_path
from pricing_oracle.application.historic_path import HistoricService
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.application.ports import LoadState
from pricing_oracle.domain import calculated
from pricing_oracle.domain.calculated import ALGORITHM, SeriesRef, fill
from pricing_oracle.domain.candles import BarChanged, Candle, GapReason, Interval, SeriesKey
from pricing_oracle.domain.catalogue import ClosedPeriod, MarketConfig
from pricing_oracle.domain.prices import Source

from ..conftest import HOUR, START, T0, FakeCandleFeed, FakeClock, bar, market

H1 = Interval.HOUR
ALL = [START + i * HOUR for i in range(6)]
KEY = SeriesKey(Source.COINBASE, "BTC", "BTC-coinbase", H1)
HOUSE = SeriesRef("house", "BTC", H1)
OWN = SeriesRef("coinbase:BTC-coinbase", "BTC", H1)


def service(
    store: SqliteCandleStore, clock: FakeClock, *feeds: FakeCandleFeed, told: list[BarChanged] | None = None
) -> HistoricService:
    config = market()
    listen = None if told is None else told.append
    return HistoricService(
        config, InstrumentRegistry(config), {f.source: f for f in feeds}, store, clock, on_change=listen
    )


def feed(closes: dict[datetime, str], source: Source = Source.COINBASE) -> FakeCandleFeed:
    held = FakeCandleFeed(source)
    for start, close in closes.items():
        held.hold(start, close=close)
    return held


async def load(svc: HistoricService) -> None:
    for provider in svc.feeds:
        key = svc.key(provider, "BTC", H1)
        assert key is not None
        while not await svc.advance(key):
            pass


async def shown(svc: HistoricService, *, known_at: datetime | None = None, provider: Source | None = None) -> list[str]:
    """Each candle's close, with a `*` on a calculated one and `-` for a gap."""
    series = await svc.series("BTC", H1, START, include_calculated=True, known_at=known_at, provider=provider)
    return ["-" if c.is_gap else f"{c.close}{'*' * c.calculated}" for c in series.candles]


@pytest.mark.parametrize("provider", [None, Source.COINBASE])
async def test_act_mdp_32_every_hour_between_market_bars_has_a_candle(
    store: SqliteCandleStore, clock: FakeClock, provider: Source | None
) -> None:
    svc = service(store, clock, feed({ALL[0]: "100", ALL[1]: "105", ALL[4]: "110", ALL[5]: "111"}))
    await load(svc)
    assert await shown(svc, provider=provider) == ["100", "105", "105*", "105*", "110", "111"]
    series = await svc.series("BTC", H1, START, include_calculated=True, provider=provider)
    c = series.candles[3]
    assert (c.open, c.high, c.low, c.volume, c.source) == (Decimal(105),) * 3 + (Decimal(0), None)
    assert (c.calculation, c.based_on, c.is_gap, c.version) == ("flat-last-close-v1", ALL[1], False, 1)
    plain = (await svc.series("BTC", H1, START, provider=provider)).candles
    assert [x.is_gap for x in plain] == [False, False, True, True, False, False]
    assert not any(x.calculated for x in plain)


async def test_they_are_stored_at_once_without_a_query(store: SqliteCandleStore, clock: FakeClock) -> None:
    svc = service(store, clock, feed({ALL[0]: "100", ALL[5]: "110"}))
    await load(svc)
    for ref in (HOUSE, OWN):
        assert [c.period_start for c in await store.calculated_bars(ref, START, T0)] == ALL[1:5]


async def test_act_mdp_33_a_late_bar_replaces_one_and_those_after_it_follow(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    coinbase, told = feed({ALL[0]: "100", ALL[4]: "110", ALL[5]: "111"}), list[BarChanged]()
    svc = service(store, clock, coinbase, told=told)
    await load(svc)
    before = clock.now()
    clock.advance(minutes=30)
    told.clear()
    coinbase.hold(ALL[2], close="107")
    await svc.retry_missing(KEY)
    assert await shown(svc) == ["100", "100*", "107", "107*", "110", "111"]
    assert await shown(svc, provider=Source.COINBASE) == await shown(svc)
    assert await shown(svc, known_at=before) == ["100", "100*", "100*", "100*", "110", "111"]
    [event] = told
    assert (event.period_start, event.period_end) == (ALL[2], ALL[4])
    for bars in (await store.provider_bars(KEY, START, T0), await store.curated_bars("house", "BTC", H1, START, T0)):
        assert len(bars) == 4 and not any(c.calculated for c in bars)


async def test_another_providers_bar_is_used_before_a_calculation(store: SqliteCandleStore, clock: FakeClock) -> None:
    coinbase = feed({ALL[0]: "100", ALL[3]: "110", ALL[4]: "110", ALL[5]: "111"})
    okx = feed({ALL[0]: "101", ALL[1]: "102", ALL[5]: "112"}, Source.OKX)
    svc = service(store, clock, coinbase, okx)
    await load(svc)
    assert await shown(svc) == ["100", "102", "102*", "110", "110", "111"]
    assert await shown(svc, provider=Source.COINBASE) == ["100", "100*", "100*", "110", "110", "111"]


async def test_act_mdp_34_an_outage_is_not_a_quiet_market(store: SqliteCandleStore, clock: FakeClock) -> None:
    coinbase = feed(dict.fromkeys(ALL, "100"))
    svc = service(store, clock, coinbase)
    await load(svc)
    clock.advance(hours=3)
    series = await svc.series("BTC", H1, START, include_calculated=True)
    assert series.stale and not any(c.calculated for c in series.candles)
    assert [c.is_gap for c in series.candles[6:]] == [True, True]
    # Coinbase answers again: nothing traded in the first two of those hours.
    coinbase.hold(T0 + 2 * HOUR, close="103")
    await load(svc)
    assert await shown(svc) == ["100"] * 6 + ["100*", "100*", "103"]


async def test_a_quiet_market_is_calculated_but_stays_stale(store: SqliteCandleStore, clock: FakeClock) -> None:
    svc = service(store, clock, feed(dict.fromkeys(ALL, "100")))
    await load(svc)
    clock.advance(hours=2, minutes=4)
    await load(svc)
    # The last hour is only 4 minutes late, so it is not given up on yet.
    assert await shown(svc) == ["100"] * 6 + ["100*"]
    clock.advance(minutes=1)
    await svc.retry_missing(KEY)
    assert len(await store.calculated_bars(HOUSE, T0, T0 + 2 * HOUR)) == 2
    series = await svc.series("BTC", H1, START, include_calculated=True)
    assert series.stale and series.latest_event_time == T0


async def test_nothing_is_calculated_before_the_first_bar(store: SqliteCandleStore, clock: FakeClock) -> None:
    svc = service(store, clock, feed({ALL[2]: "100", ALL[5]: "100"}))
    await load(svc)
    assert await shown(svc) == ["100", "100*", "100*", "100"]


async def test_act_mdp_35_a_new_algorithm_calculates_again(
    store: SqliteCandleStore, clock: FakeClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    held = feed({ALL[0]: "100", ALL[3]: "110", ALL[5]: "111"})
    await load(service(store, clock, held))
    before = clock.now()
    clock.advance(minutes=1)
    for module in (calculated, historic_path):
        monkeypatch.setattr(module, "ALGORITHM", "better-v2")
    svc = service(store, clock, held)
    await svc.recalculate(KEY)
    for ref in (HOUSE, OWN):
        now = await store.calculated_bars(ref, START, T0)
        assert {(c.version, c.calculation) for c in now} == {(2, "better-v2")} and len(now) == 3
        old = await store.calculated_bars(ref, START, T0, before)
        assert {(c.version, c.calculation) for c in old} == {(1, ALGORITHM)}


async def test_queries_do_not_store_the_same_candle_again(store: SqliteCandleStore, clock: FakeClock) -> None:
    svc = service(store, clock, feed({ALL[0]: "100", ALL[5]: "110"}))
    await load(svc)
    for _ in range(3):
        await shown(svc)
        await shown(svc, provider=Source.COINBASE)
    assert {c.version for c in await store.calculated_bars(HOUSE, START, T0)} == {1}


def test_a_candle_is_market_data_or_calculated_never_both() -> None:
    [made] = fill(HOUSE, [bar(START)], START + 2 * HOUR)
    prices = (made.open, made.high, made.low, made.close, made.volume)
    with pytest.raises(ValueError):
        Candle("BTC", H1, START, *prices, Source.COINBASE, calculation=ALGORITHM)
    with pytest.raises(ValueError):
        Candle("BTC", H1, START, *prices, None)
    assert fill(HOUSE, [], T0) == [] and fill(HOUSE, [bar(START)], START - timedelta(hours=1)) == []


async def test_a_gap_stored_by_an_earlier_version_is_calculated(store: SqliteCandleStore, clock: FakeClock) -> None:
    await store.put_curated("house", [Candle.gap("BTC", H1, ALL[2], GapReason.NO_SOURCE)], clock.now())
    svc = service(store, clock, feed({s: "100" for s in ALL if s != ALL[2]}))
    await load(svc)
    assert await shown(svc) == ["100", "100", "100*", "100", "100", "100"]


async def test_calculated_candles_follow_a_late_bar_while_another_provider_catches_up(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    coinbase, okx = feed(dict.fromkeys(ALL, "100")), feed(dict.fromkeys(ALL, "100"), Source.OKX)
    svc = service(store, clock, coinbase, okx)
    await load(svc)
    clock.advance(hours=5, minutes=10)
    await load(svc)
    assert (await shown(svc))[6:] == ["100*"] * 5
    # OKX is set back, as after a suspension.
    key = svc.key(Source.OKX, "BTC", H1)
    assert key is not None
    await store.set_load_state(key, LoadState(START, T0, complete=True, gaps_checked=clock.now()))
    coinbase.hold(T0 + HOUR, close="150")
    await svc.retry_missing(KEY)
    assert (await shown(svc))[6:] == ["100*", "150", "150*", "150*", "150*"]


async def test_a_bar_from_a_closed_market_is_kept_but_never_a_price(store: SqliteCandleStore, clock: FakeClock) -> None:
    closes = dict.fromkeys(ALL, "100") | {ALL[2]: "999"}
    before = service(store, clock, feed(closes), feed(dict.fromkeys(ALL, "101"), Source.OKX))
    await load(before)
    assert (await shown(before))[2] == "999"
    # The catalogue then says that Coinbase was closed in the third and fourth hour.
    data = before.config.model_dump(mode="json")
    [coinbase] = [
        i for a in data["assets"] if a["symbol"] == "BTC" for i in a["instruments"] if i["provider"] == "coinbase"
    ]
    coinbase["closed"] = [{"start": ALL[2].isoformat(), "end": ALL[4].isoformat()}]
    before.config = MarketConfig.model_validate(data)
    assert await shown(before) == ["100", "100", "101", "101", "100", "100"]
    assert (await shown(before, provider=Source.COINBASE))[2] == "999"


async def test_without_another_provider_a_closed_market_is_calculated(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    svc = service(store, clock, feed(dict.fromkeys(ALL, "100") | {ALL[2]: "999"}))
    data = svc.config.model_dump(mode="json")
    for asset in data["assets"]:
        for instrument in asset["instruments"]:
            instrument["closed"] = [{"start": ALL[2].isoformat(), "end": ALL[3].isoformat()}]
    svc.config = MarketConfig.model_validate(data)
    await load(svc)
    assert await shown(svc) == ["100", "100", "100*", "100", "100", "100"]


def test_a_closed_period_must_run_forward() -> None:
    with pytest.raises(ValueError, match="start before"):
        ClosedPeriod(start=T0, end=T0)
