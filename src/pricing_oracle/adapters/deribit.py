"""Deribit index price through deribit-client-gw (event path, first source).

The gateway's index call is request and response, so this adapter polls once a second ("fake async" for polling
backends, ADR 0007). An index has no book, so bid, ask and mid are the index value. The gateway gives no venue
timestamp for the index, so `event_time` is when the answer arrived; that is within a second of the market.

Each call to `quotes()` opens its own connection, so the publisher's resubscribe after a failure reconnects.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Protocol

from ..domain.prices import Asset, Quote, Source

log = logging.getLogger(__name__)


class DeribitIndex(Protocol):
    async def get_index_price(self, index_name: str) -> Any: ...


class DeribitIndexNames(Protocol):
    async def get_index_price_names(self) -> list[str]: ...


class DeribitIndexChecker:
    """Catalogue AC-05 for Deribit indexes."""

    def __init__(self, connect: Callable[[], AbstractAsyncContextManager[DeribitIndexNames]]) -> None:
        self._connect = connect

    async def problem(self, instrument: str) -> str | None:
        async with self._connect() as service:
            return None if instrument in await service.get_index_price_names() else "Deribit has no such index"


class DeribitIndexQuoteFeed:
    source = Source.DERIBIT

    def __init__(
        self,
        connect: Callable[[], AbstractAsyncContextManager[DeribitIndex]],
        instruments: Callable[[], Mapping[Asset, str]],
        *,
        poll_seconds: float = 1.0,
    ) -> None:
        self._connect = connect
        self._poll = poll_seconds
        self._instruments = instruments
        self._sequence = 0

    async def quotes(self) -> AsyncIterator[Quote]:
        async with self._connect() as service:
            while True:
                instruments = self._instruments()
                failed = 0
                for asset, index_name in instruments.items():
                    try:
                        answer = await service.get_index_price(index_name)
                    except Exception as exc:
                        # One bad index costs its own asset only. When none answers, raise so that we reconnect.
                        failed += 1
                        if failed == len(instruments):
                            raise
                        log.warning("no Deribit price for %s: %s", index_name, exc)
                        continue
                    price = answer.index_price
                    if not isinstance(price, Decimal):
                        # A float has already lost precision; refuse it rather than pass a rounded price on.
                        raise TypeError(f"Deribit index {index_name} price is {type(price).__name__}, not Decimal")
                    now = datetime.now(UTC)
                    self._sequence += 1
                    yield Quote(asset, Source.DERIBIT, price, price, now, now, self._sequence)
                await asyncio.sleep(self._poll)
