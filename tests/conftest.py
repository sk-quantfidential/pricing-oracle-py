from __future__ import annotations

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.ports import FetchResult
from pricing_oracle.domain.candles import Candle, Interval, SeriesKey
from pricing_oracle.domain.catalogue import MarketConfig
from pricing_oracle.domain.prices import Asset, Quote, Source

T0 = datetime(2026, 12, 14, 9, 0, tzinfo=UTC)
HOUR = timedelta(hours=1)


START = T0 - 6 * HOUR


@pytest.fixture(autouse=True)
def _in_development(monkeypatch: pytest.MonkeyPatch) -> None:
    """The environment has no default (contract §5.1), so tests state it."""
    monkeypatch.setenv("PO_ENVIRONMENT", "DEVELOPMENT")


def market(
    *,
    live: dict[str, list[str]] | None = None,
    history: list[str] | None = None,
    start: datetime = START,
    extra_policies: tuple[dict[str, Any], ...] = (),
) -> MarketConfig:
    """BTC and ETH as collateral and XRP to watch, with hourly history from the day of `start`."""

    def asset(symbol: str, status: str, providers: list[str]) -> dict[str, Any]:
        return {
            "symbol": symbol,
            "name": symbol,
            "collateral_status": status,
            "price_decimals": 2,
            "default_watch": True,
            "active": True,
            "history_start_1h": start.date().isoformat(),
            "history_start_1d": start.date().isoformat(),
            "instruments": [
                {"provider": p, "instrument": f"{symbol}-{p}", "quote": "USD", "live": True, "history": True}
                for p in providers
            ],
        }

    order = ["deribit", "okx", "coinbase"]
    backfill = history or ["coinbase", "deribit", "okx"]
    house = {
        "policy_id": "house",
        "version": 1,
        "effective_from": "2020-01-01T00:00:00Z",
        "freshness_seconds": 60,
        "valuation_tolerance_seconds": 300,
        "divergence_pct": "1",
        "live_providers": {"BTC": order, "ETH": order, "XRP": ["coinbase"], **(live or {})},
        "history_providers": {"BTC": backfill, "ETH": backfill, "XRP": ["coinbase"]},
    }
    return MarketConfig.model_validate(
        {
            "config_version": "test",
            "assets": [
                asset("XRP", "MONITOR_ONLY", ["coinbase"]),
                asset("BTC", "ACCEPTED", order),
                asset("ETH", "ACCEPTED", order),
            ],
            "policies": [house, *({**house, **p} for p in extra_policies)],
        }
    )


class FakeClock:
    def __init__(self, now: datetime = T0) -> None:
        self.current = now

    def now(self) -> datetime:
        return self.current

    def advance(self, **kwargs: float) -> None:
        self.current += timedelta(**kwargs)


def quote(
    source: Source = Source.DERIBIT,
    mid: str = "95000",
    *,
    asset: Asset = "BTC",
    at: datetime = T0,
    seq: int = 1,
) -> Quote:
    price = Decimal(mid)
    return Quote(asset, source, price - 1, price + 1, at, at, seq)


def bar(start: datetime, source: Source = Source.COINBASE, close: str = "100", *, asset: Asset = "BTC") -> Candle:
    price = Decimal(close)
    return Candle(asset, Interval.HOUR, start, price, price, price, price, Decimal("1.5"), source)


@dataclass
class FakeCandleFeed:
    """Serves the bars it holds; reports closed hours it does not hold as missing."""

    source: Source
    bars: dict[datetime, Candle] = field(default_factory=dict)
    fail: bool = False
    calls: int = 0
    formed: int = 0
    first_asked: int = 0
    # While set, `forming` does not answer until the event is.
    hold_forming: asyncio.Event | None = None
    asked: list[tuple[datetime, datetime]] = field(default_factory=list)
    instruments: list[str] = field(default_factory=list)
    intervals: list[Interval] = field(default_factory=list)

    def reset(self) -> None:
        self.calls = self.first_asked = 0
        for kept in (self.asked, self.instruments, self.intervals):
            kept.clear()

    def hold(self, *starts: datetime, close: str = "100") -> None:
        for start in starts:
            self.bars[start] = bar(start, self.source, close)

    async def fetch(self, key: SeriesKey, start: datetime, end: datetime, now: datetime) -> FetchResult:
        interval = key.interval
        self.calls += 1
        self.asked.append((start, end))
        self.instruments.append(key.instrument)
        self.intervals.append(interval)
        if self.fail:
            raise ConnectionError("down")
        starts = [s for s in interval.starts(start, end) if s + interval.delta <= now]
        return FetchResult(
            candles=[replace(self.bars[s], asset=key.asset, interval=interval) for s in starts if s in self.bars],
            missing=[s for s in starts if s not in self.bars],
        )

    async def first_date(self, key: SeriesKey, now: datetime) -> datetime | None:
        self.first_asked += 1
        if self.fail:
            raise ConnectionError("down")
        return min((Interval.DAY.floor(s) for s in self.bars), default=None)

    async def forming(self, key: SeriesKey, now: datetime) -> Candle | None:
        self.formed += 1
        if self.hold_forming is not None:
            await self.hold_forming.wait()
        if self.fail:
            raise ConnectionError("down")
        return bar(key.interval.floor(now), self.source, "123", asset=key.asset)


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def store() -> Iterator[SqliteCandleStore]:
    s = SqliteCandleStore(":memory:")
    yield s
    s.close()
