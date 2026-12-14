"""Deribit index price through deribit-client-gw (event path, first source).

The gateway's index call is request and response, so this adapter polls once a second ("fake async" for polling
backends, ADR 0007). An index has no book, so bid, ask and mid are the index value. The gateway gives no venue
timestamp for the index, so `event_time` is when the answer arrived; that is within a second of the market.

Each call to `quotes()` opens its own connection, so the publisher's resubscribe after a failure reconnects.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Protocol

from ..domain.prices import Asset, Quote, Source

INDEXES = {Asset.BTC: "btc_usd", Asset.ETH: "eth_usd", Asset.SOL: "sol_usd"}


class DeribitIndex(Protocol):
    async def get_index_price(self, index_name: str) -> Any: ...


class DeribitIndexQuoteFeed:
    source = Source.DERIBIT

    def __init__(
        self,
        connect: Callable[[], AbstractAsyncContextManager[DeribitIndex]],
        *,
        poll_seconds: float = 1.0,
        indexes: dict[Asset, str] | None = None,
    ) -> None:
        self._connect = connect
        self._poll = poll_seconds
        self._indexes = indexes or INDEXES
        self._sequence = 0

    async def quotes(self) -> AsyncIterator[Quote]:
        async with self._connect() as service:
            while True:
                for asset, index_name in self._indexes.items():
                    answer = await service.get_index_price(index_name)
                    price = answer.index_price
                    if not isinstance(price, Decimal):
                        # A float has already lost precision; refuse it rather than pass a rounded price on.
                        raise TypeError(f"Deribit index {index_name} price is {type(price).__name__}, not Decimal")
                    now = datetime.now(UTC)
                    self._sequence += 1
                    yield Quote(asset, Source.DERIBIT, price, price, now, now, self._sequence)
                await asyncio.sleep(self._poll)
