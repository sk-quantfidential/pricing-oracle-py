"""Prices as the Pricing Oracle sees them (TSE market_data_delivery_paths.md v0.3.0 §2, §4).

Every price is a Decimal. Freshness is judged on `event_time`. A named price policy decides which source wins; a
source the policy does not name never sets its price (PSAS BI-05).
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum

# A catalogue symbol, for example "BTC". Which symbols exist is configuration (TSE asset catalogue AC-03).
type Asset = str


class Source(StrEnum):
    DERIBIT = "deribit"
    OKX = "okx"
    COINBASE = "coinbase"
    YAHOO = "yahoo"
    SYNTHETIC = "synthetic"


@dataclass(frozen=True)
class Quote:
    """Best bid and offer from one source, normalised to an asset."""

    asset: Asset
    source: Source
    bid: Decimal
    ask: Decimal
    event_time: datetime
    ingestion_time: datetime
    source_sequence: int
    last_trade_price: Decimal | None = None
    last_trade_time: datetime | None = None

    def __post_init__(self) -> None:
        if self.bid <= 0 or self.ask <= 0 or self.bid > self.ask:
            raise ValueError("Quote needs positive bid and ask with bid <= ask")
        if self.event_time.tzinfo is None or self.ingestion_time.tzinfo is None:
            raise ValueError("Quote times must be timezone-aware")

    @property
    def mid(self) -> Decimal:
        return (self.bid + self.ask) / 2


@dataclass(frozen=True)
class PriceUpdated:
    """Contract E1. `sequence` counts per asset and policy within one `stream_id`."""

    asset: Asset
    policy: str
    policy_version: int
    stream_id: str
    mid: Decimal
    bid: Decimal
    ask: Decimal
    source: Source
    event_time: datetime
    ingestion_time: datetime
    sequence: int
    stale: bool
    divergent: bool
    last_trade_price: Decimal | None = None
    last_trade_time: datetime | None = None


@dataclass(frozen=True)
class Selection:
    quote: Quote
    stale: bool
    divergent: bool


def select_price(
    order: Sequence[Source],
    latest: dict[Source, Quote],
    now: datetime,
    *,
    window: timedelta,
    divergence: Decimal,
    display_window: timedelta | None = None,
) -> Selection | None:
    """Pick a price from the sources a policy names, in its order (service spec §4).

    The highest-ranked fresh source wins. With no fresh source, the most recent known quote is served stale. When the
    first two fresh sources differ by more than `divergence`, the winner is marked divergent. A longer
    `display_window` only delays the stale mark; it never affects which source is chosen (PP-08).
    """
    known = [latest[s] for s in order if s in latest]
    if not known:
        return None
    fresh = [q for q in known if now - q.event_time <= window]
    if not fresh:
        newest = max(known, key=lambda q: q.event_time)
        return Selection(newest, stale=now - newest.event_time > (display_window or window), divergent=False)
    winner = fresh[0]
    divergent = False
    if len(fresh) > 1:
        divergent = abs(fresh[1].mid - winner.mid) / winner.mid > divergence
    return Selection(winner, stale=False, divergent=divergent)
