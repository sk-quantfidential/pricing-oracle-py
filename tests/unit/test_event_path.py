"""Event path: price selection, divergence, staleness, source hierarchy, ordering, one event per second."""

from __future__ import annotations

import asyncio
from decimal import Decimal

import pytest

from pricing_oracle.application.event_path import BAR_CHANGES_KEPT, KeepAlive, PricePublisher
from pricing_oracle.domain.candles import BarChanged, ChangeReason, Interval
from pricing_oracle.domain.catalogue import MarketConfig
from pricing_oracle.domain.prices import PriceUpdated, Source

from ..conftest import HOUR, T0, FakeClock, market, quote


def publisher(clock: FakeClock) -> PricePublisher:
    return PricePublisher(market(), clock)


class TestSelection:
    def test_highest_ranked_fresh_source_wins(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(Source.COINBASE, "95100"))
        pub.receive(quote(Source.DERIBIT, "95000"))
        [update] = pub.tick()
        assert (update.source, update.mid, update.stale, update.divergent) == (
            Source.DERIBIT,
            Decimal(95000),
            False,
            False,
        )

    def test_act_mdp_13_divergence_over_one_percent(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(Source.DERIBIT, "95000"))
        pub.receive(quote(Source.OKX, "96000.01"))
        [update] = pub.tick()
        assert update.source is Source.DERIBIT and update.divergent

    def test_divergence_at_one_percent_is_not_flagged(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(Source.DERIBIT, "100000"))
        pub.receive(quote(Source.OKX, "101000"))
        assert not pub.tick()[0].divergent

    def test_stale_source_gives_way_to_a_fresh_lower_one(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(Source.DERIBIT, "95000"))
        clock.advance(seconds=61)
        pub.receive(quote(Source.OKX, "95050", at=clock.now()))
        [update] = pub.tick()
        assert update.source is Source.OKX and not update.stale

    def test_no_fresh_source_serves_last_known_as_stale(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(Source.DERIBIT, "95000"))
        first = pub.tick()[0]
        clock.advance(seconds=61)
        [update] = pub.tick()
        assert update.stale and update.mid == Decimal(95000)
        assert update.sequence == first.sequence + 1

    def test_act_mdp_14_source_outside_every_policy_is_rejected(self, clock: FakeClock) -> None:
        pub = PricePublisher(market(live={"BTC": ["deribit"]}), clock)
        assert not pub.receive(quote(Source.COINBASE))
        assert not pub.receive(quote(Source.YAHOO))
        assert pub.counters[Source.COINBASE].rejected == 1
        assert pub.tick() == []

    def test_act_mdp_09_out_of_order_venue_message_is_dropped(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        assert pub.receive(quote(mid="95000", seq=5))
        assert not pub.receive(quote(mid="1000", seq=5))
        assert not pub.receive(quote(mid="1000", seq=4))
        assert pub.tick()[0].mid == Decimal(95000)
        assert pub.counters[Source.DERIBIT].out_of_order == 2


class TestPublishing:
    def test_act_mdp_17_one_event_per_asset_per_tick_with_the_latest_price(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        for seq, mid in enumerate(["95000", "95010", "95020"], start=1):
            pub.receive(quote(mid=mid, seq=seq))
        pub.receive(quote(mid="3400", asset="ETH"))
        updates = pub.tick()
        assert sorted((u.asset, u.mid) for u in updates) == [("BTC", Decimal(95020)), ("ETH", Decimal(3400))]
        assert pub.tick() == []  # nothing changed, nothing sent

    def test_sequence_increases_per_asset(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(mid="95000", seq=1))
        pub.receive(quote(mid="3400", asset="ETH"))
        pub.tick()
        pub.receive(quote(mid="95001", seq=2))
        [btc] = pub.tick()
        assert btc.sequence == 2

    async def test_subscriber_gets_latest_first_then_live(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(mid="95000", seq=1))
        pub.tick()
        feed = pub.subscribe()
        first = await anext(feed)
        pub.receive(quote(mid="95500", seq=2))
        pub.tick()
        second = await asyncio.wait_for(anext(feed), 1)
        await feed.aclose()
        assert (first.mid, second.mid) == (Decimal(95000), Decimal(95500))
        assert pub.subscriber_count == 0

    async def test_slow_subscriber_keeps_the_newest(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        feed = pub.subscribe()
        pending = asyncio.ensure_future(anext(feed))
        await asyncio.sleep(0)
        for seq in range(1, 600):
            pub.receive(quote(mid=str(90000 + seq), seq=seq))
            pub.tick()
        received = [await pending]
        while received[-1].mid != Decimal(90599):
            received.append(await asyncio.wait_for(anext(feed), 1))
        await feed.aclose()
        assert len(received) == 1  # the ones before it were skipped

    async def test_a_slow_subscriber_still_gets_the_last_price_of_a_quiet_asset(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        feed = pub.subscribe()
        pending = asyncio.ensure_future(anext(feed))
        await asyncio.sleep(0)
        pub.receive(quote(seq=1))
        pub.receive(quote(mid="3400", asset="ETH", seq=1))
        pub.tick()
        await pending
        for seq in range(2, 600):
            pub.receive(quote(mid=str(90000 + seq), seq=seq))
            pub.tick()
        rest = [await asyncio.wait_for(anext(feed), 1) for _ in range(2)]
        await feed.aclose()
        assert {u.asset: u.mid for u in rest if isinstance(u, PriceUpdated)} == {
            "BTC": Decimal(90599),
            "ETH": Decimal(3400),
        }

    async def test_losing_a_bar_change_ends_the_stream(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        feed = pub.subscribe()
        pending = asyncio.ensure_future(anext(feed))
        await asyncio.sleep(0)
        pub.receive(quote(seq=1))
        pub.tick()
        await pending
        for version in range(BAR_CHANGES_KEPT + 1):
            pub.bar_changed(BarChanged("BTC", "house", Interval.HOUR, T0, version, T0 + HOUR, ChangeReason.REPAIRED))
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(anext(feed), 1)
        assert pub.subscriber_count == 0

    async def test_a_quiet_stream_says_it_is_there(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.keep_alive_seconds = 0.01
        feed = pub.subscribe()
        assert await asyncio.wait_for(anext(feed), 1) == KeepAlive()
        pub.receive(quote())
        pub.tick()
        assert isinstance(await asyncio.wait_for(anext(feed), 1), PriceUpdated)
        await feed.aclose()


class TestPolicies:
    def test_act_acp_03_each_policy_prices_the_asset_from_its_own_source(self, clock: FakeClock) -> None:
        term = {"policy_id": "coinbase-only", "live_providers": {"BTC": ["coinbase"]}}
        pub = PricePublisher(market(extra_policies=(term,)), clock)
        pub.receive(quote(Source.DERIBIT, "95000"))
        pub.receive(quote(Source.COINBASE, "95100"))
        prices = {u.policy: (u.source, u.mid, u.sequence) for u in pub.tick()}
        assert prices == {
            "house": (Source.DERIBIT, Decimal(95000), 1),
            "coinbase-only": (Source.COINBASE, Decimal(95100), 1),
        }

    def test_act_acp_04_a_one_provider_policy_never_switches(self, clock: FakeClock) -> None:
        term = {"policy_id": "coinbase-only", "live_providers": {"BTC": ["coinbase"]}}
        pub = PricePublisher(market(extra_policies=(term,)), clock)
        pub.receive(quote(Source.COINBASE, "95100"))
        pub.tick()
        clock.advance(seconds=61)
        pub.receive(quote(Source.DERIBIT, "95000", at=clock.now()))
        prices = {u.policy: u for u in pub.tick()}
        assert prices["house"].source is Source.DERIBIT and not prices["house"].stale
        only = prices["coinbase-only"]
        assert (only.source, only.mid, only.stale) == (Source.COINBASE, Decimal(95100), True)

    def test_a_restart_changes_the_stream_id(self, clock: FakeClock) -> None:
        before, after = publisher(clock), publisher(clock)
        for pub in (before, after):
            pub.receive(quote())
        [old], [new] = before.tick(), after.tick()
        assert old.sequence == new.sequence == 1 and old.stream_id != new.stream_id


def test_an_old_price_is_stale_even_if_ticking_has_stopped(clock: FakeClock) -> None:
    pub = PricePublisher(market(), clock)
    pub.receive(quote())
    pub.tick()
    assert [u.stale for u in pub.latest()] == [False]
    clock.advance(minutes=2)
    assert [u.stale for u in pub.latest()] == [True]


class TestDisplayWindow:
    """PP-08: a longer window delays the stale mark and changes nothing else."""

    def config(self) -> MarketConfig:
        data = market().model_dump(mode="json")
        data["policies"][0]["live_providers"]["XRP"] = ["okx", "coinbase"]
        xrp = next(a for a in data["assets"] if a["symbol"] == "XRP")
        xrp["instruments"].append({**xrp["instruments"][0], "provider": "okx", "instrument": "XRP-okx"})
        data["policies"][0]["freshness_seconds_by_asset"] = {"XRP": 1800}
        return MarketConfig.model_validate(data)

    def test_act_acp_08_stale_only_beyond_the_window(self, clock: FakeClock) -> None:
        pub = PricePublisher(self.config(), clock)
        pub.receive(quote(Source.COINBASE, "2", asset="XRP"))
        pub.receive(quote(Source.COINBASE))
        clock.advance(minutes=29)
        assert {u.asset: u.stale for u in pub.tick()} == {"XRP": False, "BTC": True}
        clock.advance(minutes=2)
        assert {u.asset: u.stale for u in pub.latest()} == {"XRP": True, "BTC": True}
        assert [(u.asset, u.stale) for u in pub.tick()] == [("XRP", True)]

    def test_act_acp_08_an_old_price_never_hides_a_fresh_one(self, clock: FakeClock) -> None:
        pub = PricePublisher(self.config(), clock)
        pub.receive(quote(Source.OKX, "3", asset="XRP"))
        clock.advance(minutes=2)
        pub.receive(quote(Source.COINBASE, "2", asset="XRP", at=clock.now()))
        [update] = pub.tick()
        assert (update.source, update.stale, update.divergent) == (Source.COINBASE, False, False)
