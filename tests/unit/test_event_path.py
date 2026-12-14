"""Event path: price selection, divergence, staleness, source hierarchy, ordering, one event per second."""

from __future__ import annotations

import asyncio
from decimal import Decimal

from pricing_oracle.application.event_path import PricePublisher
from pricing_oracle.domain.prices import Asset, PricePolicy, Source, SourceHierarchy

from ..conftest import FakeClock, quote


def publisher(clock: FakeClock) -> PricePublisher:
    return PricePublisher(SourceHierarchy(), PricePolicy(), clock)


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

    def test_act_mdp_14_source_outside_hierarchy_is_rejected(self, clock: FakeClock) -> None:
        hierarchy = SourceHierarchy(event={Asset.BTC: (Source.DERIBIT,)})
        pub = PricePublisher(hierarchy, PricePolicy(), clock)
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
        pub.receive(quote(mid="3400", asset=Asset.ETH))
        updates = pub.tick()
        assert sorted((u.asset, u.mid) for u in updates) == [(Asset.BTC, Decimal(95020)), (Asset.ETH, Decimal(3400))]
        assert pub.tick() == []  # nothing changed, nothing sent

    def test_sequence_increases_per_asset(self, clock: FakeClock) -> None:
        pub = publisher(clock)
        pub.receive(quote(mid="95000", seq=1))
        pub.receive(quote(mid="3400", asset=Asset.ETH))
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
        for seq in range(1, 200):
            pub.receive(quote(mid=str(90000 + seq), seq=seq))
            pub.tick()
        received = [await pending]
        while received[-1].mid != Decimal(90199):
            received.append(await asyncio.wait_for(anext(feed), 1))
        await feed.aclose()
        # The buffer holds 64: older events were dropped, the newest arrived.
        assert len(received) <= 65
        assert [u.sequence for u in received] == sorted(u.sequence for u in received)
