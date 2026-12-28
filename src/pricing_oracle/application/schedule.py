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
            await self._pause(provider)

    async def _pause(self, provider: Source) -> None:
        """A minute, or less when somebody asks for older history."""
        wanted = self.history.older_wanted(provider)
        waits = [asyncio.ensure_future(self.sleep(60)), asyncio.ensure_future(wanted.wait())]
        try:
            await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for wait in waits:
                wait.cancel()

    async def load(self, provider: Source) -> None:
        """First loads, one series at a time, then older history that was asked for, one chunk of each series in turn.
        The provider's turn is given up between chunks, so refreshes get in."""
        self.history.older_wanted(provider).clear()
        for key in self.history.keys(provider):
            try:
                caught_up = await self.history.loaded(key)
                while not caught_up:
                    async with self._turn(provider):
                        caught_up = await self.history.advance(key)
            except SourceUnavailable as exc:
                log.warning("first load paused; will retry: %s", exc)
            except Exception:
                log.exception("first load of %s %s failed; will retry", key.instrument, key.interval)
        pending = self.history.keys(provider)
        while pending:
            pending = [key for key in pending if not await self._extend(key)]
        for key in self.history.keys(provider):
            await self._check_old_gaps(key)
            try:
                await self.history.recalculate(key)
            except Exception:
                log.exception("%s %s not calculated again; will retry", key.instrument, key.interval)

    async def _check_old_gaps(self, key: SeriesKey) -> None:
        try:
            gaps = await self.history.old_gaps(key)
            failed: list[tuple[datetime, datetime]] = []
            in_a_row = 0
            for start, end in gaps or ():
                if in_a_row == 2:  # The provider is down. The rest is asked for next time.
                    failed.append((start, end))
                    continue
                try:
                    async with self._turn(key.provider):
                        await self.history.check_gap(key, start, end)
                    in_a_row = 0
                except SourceUnavailable as exc:
                    log.warning("an old gap was not checked; will retry: %s", exc)
                    failed.append((start, end))
                    in_a_row += 1
            if gaps is not None:
                async with self._turn(key.provider):
                    await self.history.gaps_checked(key, failed)
        except Exception:
            log.exception("old gaps of %s %s not checked; will retry", key.instrument, key.interval)

    async def _extend(self, key: SeriesKey) -> bool:
        """One chunk of older history. True when none is left to read, or it failed and waits for the next round."""
        try:
            async with self._turn(key.provider):
                return await self.history.extend(key)
        except SourceUnavailable as exc:
            log.warning("older history paused; will retry: %s", exc)
        except Exception:
            log.exception("older history of %s %s failed; will retry", key.instrument, key.interval)
        return True

    async def _refresh_forever(self) -> None:
        while True:
            started = self.clock.now()
            await self.refresh()
            # Counted from the start: a refresh that waits for a late bar past the next close must not skip it.
            wait = next_refresh(started, self.every) - self.clock.now()
            await self.sleep(max(0.0, wait.total_seconds()))
            await self.registry.refresh()

    async def refresh(self) -> None:
        async with asyncio.TaskGroup() as group:
            for provider in self.history.feeds:
                group.create_task(self._refresh_provider(provider))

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
            try:
                await self.history.settle(key)
            except Exception:
                log.exception("late bars of %s %s not filled", key.instrument, key.interval)

    async def _catch_up(self, key: SeriesKey, *, retry_newest: bool = False) -> bool:
        """Read up to the newest closed bar. True when that bar has arrived."""
        try:
            async with self._turn(key.provider):
                while not await self.history.advance(key):
                    pass
                if retry_newest:
                    await self.history.retry_missing(key, newest_only=True)
            return not await self.history.awaiting_newest(key)
        except SourceUnavailable as exc:
            log.warning("refresh failed: %s", exc)
            return False
        except Exception:
            log.exception("refresh of %s %s failed", key.instrument, key.interval)
            return False

    def _turn(self, provider: Source) -> asyncio.Lock:
        return self._turns.setdefault(provider, asyncio.Lock())
