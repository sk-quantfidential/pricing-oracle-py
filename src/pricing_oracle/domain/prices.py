"""Prices as the Pricing Oracle sees them (TSE market_data_delivery_paths.md v0.2.0 §2, §4).

Every price is a Decimal. Freshness is judged on `event_time`. The source hierarchy decides which price wins; a
source outside it is rejected (PSAS BI-05).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum


class Asset(StrEnum):
    BTC = "BTC"
    ETH = "ETH"
    SOL = "SOL"


class Source(StrEnum):
    DERIBIT = "deribit"
    OKX = "okx"
    COINBASE = "coinbase"
    YAHOO = "yahoo"


class Path(StrEnum):
    EVENT = "event"
    HISTORIC = "historic"


class SourceRejected(ValueError):
    """A price from a source outside the hierarchy for its asset and path (ACT-MDP-14)."""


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
    """Contract E1."""

    asset: Asset
    mid: Decimal
    bid: Decimal
    ask: Decimal
    source: Source
    event_time: datetime
    ingestion_time: datetime
    sequence: int
    stale: bool
    divergent: bool


_EVENT_ORDER = (Source.DERIBIT, Source.OKX, Source.COINBASE)
_HISTORIC_ORDER = (Source.COINBASE, Source.DERIBIT, Source.OKX)


@dataclass(frozen=True)
class SourceHierarchy:
    """Ordered sources per asset and path. Owned by Reference Data (OP-0704); MVP values until it exists."""

    event: dict[Asset, tuple[Source, ...]] = field(default_factory=lambda: dict.fromkeys(Asset, _EVENT_ORDER))
    historic: dict[Asset, tuple[Source, ...]] = field(default_factory=lambda: dict.fromkeys(Asset, _HISTORIC_ORDER))

    def order(self, asset: Asset, path: Path) -> tuple[Source, ...]:
        return (self.event if path is Path.EVENT else self.historic).get(asset, ())

    def check(self, asset: Asset, source: Source, path: Path) -> None:
        if source not in self.order(asset, path):
            raise SourceRejected(f"{source} is not a {path} source for {asset}")


@dataclass(frozen=True)
class PricePolicy:
    event_window: timedelta = timedelta(seconds=60)
    historic_grace: timedelta = timedelta(minutes=5)
    divergence_threshold: Decimal = Decimal("0.01")


@dataclass(frozen=True)
class Selection:
    quote: Quote
    stale: bool
    divergent: bool


def select_price(
    asset: Asset,
    latest: dict[Source, Quote],
    hierarchy: SourceHierarchy,
    policy: PricePolicy,
    now: datetime,
) -> Selection | None:
    """Pick the price for an asset (service spec §4).

    The highest-ranked fresh source wins. With no fresh source, the most recent known quote is served stale. When the
    top two fresh sources differ by more than the threshold, the winner is marked divergent.
    """
    order = hierarchy.order(asset, Path.EVENT)
    known = [latest[s] for s in order if s in latest]
    if not known:
        return None
    fresh = [q for q in known if now - q.event_time <= policy.event_window]
    if not fresh:
        return Selection(max(known, key=lambda q: q.event_time), stale=True, divergent=False)
    winner = fresh[0]
    divergent = False
    if len(fresh) > 1:
        divergent = abs(fresh[1].mid - winner.mid) / winner.mid > policy.divergence_threshold
    return Selection(winner, stale=False, divergent=divergent)
