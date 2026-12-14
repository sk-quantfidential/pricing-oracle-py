"""Event path: take quotes from every source, select a price per asset each second, publish PriceUpdated (E1)."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass, field

from ..domain.prices import (
    Asset,
    Path,
    PricePolicy,
    PriceUpdated,
    Quote,
    Selection,
    Source,
    SourceHierarchy,
    SourceRejected,
    select_price,
)
from .ports import Clock, QuoteFeed

log = logging.getLogger(__name__)

SUBSCRIBER_BUFFER = 64


@dataclass
class FeedCounters:
    received: int = 0
    rejected: int = 0
    out_of_order: int = 0


@dataclass
class PricePublisher:
    hierarchy: SourceHierarchy
    policy: PricePolicy
    clock: Clock
    _latest_quotes: dict[Asset, dict[Source, Quote]] = field(default_factory=dict)
    _published: dict[Asset, PriceUpdated] = field(default_factory=dict)
    _subscribers: set[asyncio.Queue[PriceUpdated]] = field(default_factory=set)
    counters: dict[Source, FeedCounters] = field(default_factory=dict)

    def receive(self, quote: Quote) -> bool:
        """Take one normalised quote. Rejects sources outside the hierarchy and out-of-order venue messages."""
        counters = self.counters.setdefault(quote.source, FeedCounters())
        counters.received += 1
        try:
            self.hierarchy.check(quote.asset, quote.source, Path.EVENT)
        except SourceRejected:
            counters.rejected += 1
            log.warning("quote rejected: %s is not an event source for %s", quote.source, quote.asset)
            return False
        by_source = self._latest_quotes.setdefault(quote.asset, {})
        current = by_source.get(quote.source)
        if current is not None and quote.source_sequence <= current.source_sequence:
            counters.out_of_order += 1
            return False
        by_source[quote.source] = quote
        return True

    def tick(self) -> list[PriceUpdated]:
        """Run once per second: publish each asset whose selected price or flags changed (ACT-MDP-17)."""
        now = self.clock.now()
        published = []
        for asset, quotes in self._latest_quotes.items():
            selection = select_price(asset, quotes, self.hierarchy, self.policy, now)
            if selection is None or not self._changed(asset, selection):
                continue
            previous = self._published.get(asset)
            update = PriceUpdated(
                asset=asset,
                mid=selection.quote.mid,
                bid=selection.quote.bid,
                ask=selection.quote.ask,
                source=selection.quote.source,
                event_time=selection.quote.event_time,
                ingestion_time=selection.quote.ingestion_time,
                sequence=(previous.sequence if previous else 0) + 1,
                stale=selection.stale,
                divergent=selection.divergent,
            )
            self._published[asset] = update
            published.append(update)
            for queue in list(self._subscribers):
                _offer(queue, update)
        return published

    def _changed(self, asset: Asset, selection: Selection) -> bool:
        previous = self._published.get(asset)
        if previous is None:
            return True
        quote = selection.quote
        return (
            quote.source,
            quote.mid,
            quote.bid,
            quote.ask,
            quote.event_time,
            selection.stale,
            selection.divergent,
        ) != (
            previous.source,
            previous.mid,
            previous.bid,
            previous.ask,
            previous.event_time,
            previous.stale,
            previous.divergent,
        )

    def latest(self) -> list[PriceUpdated]:
        return list(self._published.values())

    async def subscribe(self) -> AsyncIterator[PriceUpdated]:
        """The latest event per asset first, then live events. A slow subscriber loses the oldest, not the newest."""
        queue: asyncio.Queue[PriceUpdated] = asyncio.Queue(maxsize=SUBSCRIBER_BUFFER)
        for update in self.latest():
            _offer(queue, update)
        self._subscribers.add(queue)
        try:
            while True:
                yield await queue.get()
        finally:
            self._subscribers.discard(queue)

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


def _offer(queue: asyncio.Queue[PriceUpdated], update: PriceUpdated) -> None:
    if queue.full():
        with contextlib.suppress(asyncio.QueueEmpty):
            queue.get_nowait()
    queue.put_nowait(update)
