"""Event path: take quotes from every source, price each asset under each policy every second, publish E1.

`sequence` starts again at 1 in a new process. `stream_id` changes with it, so a consumer can tell a restart from an
out-of-order event; without it, consumers would drop live prices until the count passed its old value.
"""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections import deque
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass, field, replace

from ..domain.candles import BarChanged
from ..domain.catalogue import MarketConfig, PricePolicy
from ..domain.prices import Asset, PriceUpdated, Quote, Selection, Source, select_price
from .ports import Clock, QuoteFeed

log = logging.getLogger(__name__)

# Bar changes that may wait for one subscriber.
BAR_CHANGES_KEPT = 256
# A stream with nothing to say says so this often, so a consumer can tell a quiet oracle from a lost one.
KEEP_ALIVE_SECONDS = 15.0


@dataclass(frozen=True)
class KeepAlive:
    pass


type StreamEvent = PriceUpdated | BarChanged | KeepAlive


class _Subscriber:
    """What waits for one subscriber. A slow one skips prices, but always gets the newest of each asset and policy,
    because a quiet market may send no other for a long time. A bar change is never repeated, so one that no longer fits
    ends the stream; the consumer connects again and reads the bars anew (contract E4)."""

    def __init__(self) -> None:
        self._prices: dict[tuple[str, Asset], PriceUpdated] = {}
        self._bars: deque[BarChanged] = deque()
        self._waiting = asyncio.Event()
        self.lost_a_bar = False

    def offer(self, event: PriceUpdated | BarChanged) -> None:
        if isinstance(event, PriceUpdated):
            self._prices[event.policy, event.asset] = event
        elif len(self._bars) < BAR_CHANGES_KEPT:
            self._bars.append(event)
        else:
            self.lost_a_bar = True
        self._waiting.set()

    async def next(self) -> PriceUpdated | BarChanged:
        await self._waiting.wait()
        event = self._bars.popleft() if self._bars else self._prices.pop(next(iter(self._prices)))
        if not self._bars and not self._prices:
            self._waiting.clear()
        return event


@dataclass
class FeedCounters:
    received: int = 0
    rejected: int = 0
    out_of_order: int = 0


@dataclass
class PricePublisher:
    config: MarketConfig
    clock: Clock
    stream_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    keep_alive_seconds: float = KEEP_ALIVE_SECONDS
    _latest_quotes: dict[Asset, dict[Source, Quote]] = field(default_factory=dict)
    _published: dict[tuple[str, Asset], PriceUpdated] = field(default_factory=dict)
    _subscribers: set[_Subscriber] = field(default_factory=set)
    counters: dict[Source, FeedCounters] = field(default_factory=dict)

    def receive(self, quote: Quote) -> bool:
        """Take one normalised quote. Rejects a source no policy names for the asset, and out-of-order messages."""
        counters = self.counters.setdefault(quote.source, FeedCounters())
        counters.received += 1
        if not any(quote.source in p.live_providers.get(quote.asset, ()) for p in self._policies()):
            counters.rejected += 1
            log.warning("quote rejected: no policy prices %s from %s", quote.asset, quote.source)
            return False
        by_source = self._latest_quotes.setdefault(quote.asset, {})
        current = by_source.get(quote.source)
        if current is not None and quote.source_sequence <= current.source_sequence:
            counters.out_of_order += 1
            return False
        by_source[quote.source] = quote
        return True

    def tick(self) -> list[PriceUpdated]:
        """Run once per second: publish each asset and policy whose price or flags changed (ACT-MDP-17)."""
        now = self.clock.now()
        published = []
        for policy in self._policies():
            for asset, quotes in self._latest_quotes.items():
                selection = select_price(
                    policy.live_providers.get(asset, ()),
                    quotes,
                    now,
                    window=policy.window,
                    divergence=policy.divergence,
                    display_window=policy.display_window(asset),
                )
                if selection is None or not self._changed(policy, asset, selection):
                    continue
                update = self._update(policy, asset, selection)
                self._published[policy.policy_id, asset] = update
                published.append(update)
                self._send(update)
        return published

    def bar_changed(self, change: BarChanged) -> None:
        """Contract E4, on the same stream as the prices."""
        self._send(change)

    def _send(self, event: PriceUpdated | BarChanged) -> None:
        for subscriber in list(self._subscribers):
            subscriber.offer(event)

    def _policies(self) -> list[PricePolicy]:
        now = self.clock.now()
        in_force = (self.config.policy_at(policy_id, now) for policy_id in self.config.policy_ids)
        return [p for p in in_force if p is not None]

    def _update(self, policy: PricePolicy, asset: Asset, selection: Selection) -> PriceUpdated:
        quote = selection.quote
        previous = self._published.get((policy.policy_id, asset))
        return PriceUpdated(
            asset=asset,
            policy=policy.policy_id,
            policy_version=policy.version,
            stream_id=self.stream_id,
            mid=quote.mid,
            bid=quote.bid,
            ask=quote.ask,
            source=quote.source,
            event_time=quote.event_time,
            ingestion_time=quote.ingestion_time,
            sequence=(previous.sequence if previous else 0) + 1,
            stale=selection.stale,
            divergent=selection.divergent,
            last_trade_price=quote.last_trade_price,
            last_trade_time=quote.last_trade_time,
        )

    def _changed(self, policy: PricePolicy, asset: Asset, selection: Selection) -> bool:
        previous = self._published.get((policy.policy_id, asset))
        if previous is None:
            return True
        quote = selection.quote
        return (
            policy.version,
            quote.source,
            quote.mid,
            quote.bid,
            quote.ask,
            quote.event_time,
            selection.stale,
            selection.divergent,
        ) != (
            previous.policy_version,
            previous.source,
            previous.mid,
            previous.bid,
            previous.ask,
            previous.event_time,
            previous.stale,
            previous.divergent,
        )

    def latest(self) -> list[PriceUpdated]:
        """The last events, with age judged now: an old price is stale even if nothing has been published since."""
        now = self.clock.now()
        policies = {p.policy_id: p for p in self._policies()}
        return [
            replace(u, stale=u.stale or now - u.event_time > policies[u.policy].display_window(u.asset))
            for u in self._published.values()
        ]

    async def subscribe(self) -> AsyncIterator[StreamEvent]:
        """The latest price per asset and policy first, then live events. Ends when a bar change was lost."""
        subscriber = _Subscriber()
        for update in self.latest():
            subscriber.offer(update)
        self._subscribers.add(subscriber)
        try:
            while not subscriber.lost_a_bar:
                try:
                    event: StreamEvent = await asyncio.wait_for(subscriber.next(), self.keep_alive_seconds)
                except TimeoutError:
                    event = KeepAlive()
                yield event
            log.warning("a subscriber was too slow and lost a bar change; its stream has ended")
        finally:
            self._subscribers.discard(subscriber)

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    async def run(self, feeds: Iterable[QuoteFeed], *, tick_seconds: float = 1.0) -> None:
        async with asyncio.TaskGroup() as group:
            for feed in feeds:
                group.create_task(self._consume(feed), name=f"feed-{feed.source}")
            group.create_task(self._ticker(tick_seconds), name="price-tick")

    async def _ticker(self, tick_seconds: float) -> None:
        while True:
            self.tick()
            await asyncio.sleep(tick_seconds)

    async def _consume(self, feed: QuoteFeed) -> None:
        delay = 0.5
        while True:
            try:
                async for quote in feed.quotes():
                    self.receive(quote)
                    delay = 0.5
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("quote feed %s failed; resubscribing", feed.source)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30.0)
