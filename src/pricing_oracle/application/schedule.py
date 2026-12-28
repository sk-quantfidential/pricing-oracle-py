"""When history is read (service spec §5): first loads in the background, then a refresh just after each close."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from ..domain.candles import EPOCH, SeriesKey
from ..domain.prices import Source
from .historic_path import HistoricService, SourceUnavailable
from .instruments import InstrumentRegistry
from .ports import Clock

log = logging.getLogger(__name__)

CLOSE_DELAY = timedelta(seconds=30)
RETRY_EVERY = timedelta(minutes=1)
RETRY_FOR = timedelta(minutes=5)


def next_refresh(now: datetime, every: timedelta) -> datetime:
    """The next refresh after `now`: a fixed delay past a UTC boundary, whenever the process started."""
    run = EPOCH + ((now - EPOCH) // every) * every + CLOSE_DELAY
    return run if run > now else run + every


@dataclass
class HistorySchedule:
    history: HistoricService
    registry: InstrumentRegistry
    clock: Clock
    every: timedelta = timedelta(hours=1)
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
    after_refresh: Callable[[], Awaitable[None]] | None = None
    _turns: dict[Source, asyncio.Lock] = field(default_factory=dict)

    async def run(self) -> None:
        """Catch up at once, then refresh on schedule while first loads continue."""
        async with asyncio.TaskGroup() as group:
            for provider in self.history.feeds:
                group.create_task(self._load_forever(provider), name=f"history-load-{provider}")
            group.create_task(self._refresh_forever(), name="history-refresh")

    async def _load_forever(self, provider: Source) -> None:
        while True:
            await self.load(provider)
            await self.sleep(60)

    async def load(self, provider: Source) -> None:
        """First loads, one series at a time. The provider's turn is given up between chunks, so refreshes get in."""
        for key in self.history.keys(provider):
            try:
                while not await self.history.loaded(key):
                    async with self._turn(provider):
                        await self.history.advance(key)
            except SourceUnavailable as exc:
                log.warning("first load paused; will retry: %s", exc)
            except Exception:
                log.exception("first load of %s %s failed; will retry", key.instrument, key.interval)

    async def _refresh_forever(self) -> None:
        while True:
            await self.refresh()
            now = self.clock.now()
            await self.sleep((next_refresh(now, self.every) - now).total_seconds())
            await self.registry.refresh()

    async def refresh(self) -> None:
        async with asyncio.TaskGroup() as group:
            for provider in self.history.feeds:
                group.create_task(self._refresh_provider(provider))
        if self.after_refresh is not None:
            try:
                await self.after_refresh()
            except Exception:
                log.exception("work after the refresh failed")

    async def _refresh_provider(self, provider: Source) -> None:
        keys = [k for k in self.history.keys(provider) if await self.history.loaded(k)]
        deadline = self.clock.now() + RETRY_FOR
        waiting = [k for k in keys if not await self._catch_up(k)]
        while waiting and self.clock.now() + RETRY_EVERY <= deadline:
            await self.sleep(RETRY_EVERY.total_seconds())
            waiting = [k for k in waiting if not await self._catch_up(k, retry_newest=True)]
        for key in keys:
            try:
                async with self._turn(provider):
                    await self.history.retry_missing(key)
            except SourceUnavailable as exc:
                log.warning("missing bars not retried: %s", exc)
            except Exception:
                log.exception("missing bars of %s %s not retried", key.instrument, key.interval)

    async def _catch_up(self, key: SeriesKey, *, retry_newest: bool = False) -> bool:
        """Read up to the newest closed bar. True when that bar has arrived."""
        try:
            async with self._turn(key.provider):
                while not await self.history.advance(key):
                    pass
                if retry_newest:
                    await self.history.retry_missing(key, newest_only=True)
        except SourceUnavailable as exc:
            log.warning("refresh failed: %s", exc)
            return False
        except Exception:
            log.exception("refresh of %s %s failed", key.instrument, key.interval)
            return False
        return not await self.history.awaiting_newest(key)

    def _turn(self, provider: Source) -> asyncio.Lock:
        return self._turns.setdefault(provider, asyncio.Lock())
