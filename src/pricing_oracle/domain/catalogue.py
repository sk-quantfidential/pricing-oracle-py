"""Asset catalogue and price policies (TSE asset_catalogue_and_price_policies.md v0.1.0).

Both belong to Reference Data. Until that service exists they are one versioned configuration file, validated here as a
whole, so a bad file stops the service at start instead of mispricing one asset later.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import StrEnum
from itertools import pairwise

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from .candles import Interval
from .prices import Source

HOUSE = "house"
SYNTHETIC_HOUSE = "synthetic-house"


class _Frozen(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class CollateralStatus(StrEnum):
    ACCEPTED = "ACCEPTED"
    MONITOR_ONLY = "MONITOR_ONLY"


class Quoting(StrEnum):
    USD = "USD"
    USDT = "USDT"
    INDEX = "INDEX"


class ClosedPeriod(_Frozen):
    """When a provider's market did not trade. A bar it returns for this time is not a price."""

    start: AwareDatetime
    end: AwareDatetime

    @model_validator(mode="after")
    def _ordered(self) -> ClosedPeriod:
        if self.start >= self.end:
            raise ValueError("A closed period must start before it ends")
        return self


class ProviderInstrument(_Frozen):
    provider: Source
    instrument: str = Field(min_length=1)
    quote: Quoting
    live: bool
    history: bool
    closed: tuple[ClosedPeriod, ...] = ()

    def was_closed(self, moment: datetime) -> bool:
        return any(period.start <= moment < period.end for period in self.closed)


class CatalogueAsset(_Frozen):
    symbol: str = Field(pattern=r"^[A-Z0-9]{1,10}$")
    name: str = Field(min_length=1)
    collateral_status: CollateralStatus
    price_decimals: int = Field(ge=0, le=12)
    default_watch: bool
    active: bool
    history_start_1h: date
    history_start_1d: date
    instruments: tuple[ProviderInstrument, ...]

    def instrument(self, provider: Source) -> ProviderInstrument | None:
        return next((i for i in self.instruments if i.provider is provider), None)

    def history_start(self, interval: Interval) -> datetime:
        day = self.history_start_1h if interval is Interval.HOUR else self.history_start_1d
        return datetime.combine(day, time(), tzinfo=UTC)


class PricePolicy(_Frozen):
    policy_id: str = Field(pattern=r"^[a-z0-9][a-z0-9-]{0,39}$")
    version: int = Field(ge=1)
    effective_from: AwareDatetime
    freshness_seconds: int = Field(gt=0)
    freshness_seconds_by_asset: dict[str, int] = Field(default_factory=dict)
    valuation_tolerance_seconds: int = Field(gt=0)
    divergence_pct: Decimal = Field(gt=0)
    live_providers: dict[str, tuple[Source, ...]]
    history_providers: dict[str, tuple[Source, ...]]

    @property
    def window(self) -> timedelta:
        return timedelta(seconds=self.freshness_seconds)

    def display_window(self, symbol: str) -> timedelta:
        """How old a shown price may be before it is marked stale (PP-08). Not for loans or choosing a source."""
        return timedelta(seconds=self.freshness_seconds_by_asset.get(symbol, self.freshness_seconds))

    @property
    def divergence(self) -> Decimal:
        return self.divergence_pct / 100


class MarketConfig(_Frozen):
    config_version: str = Field(min_length=1)
    assets: tuple[CatalogueAsset, ...]
    policies: tuple[PricePolicy, ...]

    @model_validator(mode="after")
    def _consistent(self) -> MarketConfig:
        symbols = [a.symbol for a in self.assets]
        if len(set(symbols)) != len(symbols):
            raise ValueError("A symbol appears twice in the catalogue")
        claimed: set[tuple[Source, str]] = set()
        for asset in self.assets:
            providers = [i.provider for i in asset.instruments]
            if len(set(providers)) != len(providers):
                raise ValueError(f"{asset.symbol} has two instruments at one provider")
            for i in asset.instruments:
                if (i.provider, i.instrument) in claimed:
                    raise ValueError(f"{i.instrument} at {i.provider} prices two assets")
                claimed.add((i.provider, i.instrument))
        versions = [(p.policy_id, p.version) for p in self.policies]
        if len(set(versions)) != len(versions):
            raise ValueError("A policy version appears twice")
        for policy_id in {p.policy_id for p in self.policies}:
            history = self.policy_versions(policy_id)
            if any(b.effective_from <= a.effective_from for a, b in pairwise(history)):
                raise ValueError(f"{policy_id}: a later version must take effect later")
        for policy in self.policies:
            self._check_policy(policy)
        house = self.policy_versions(HOUSE)
        if not house:
            raise ValueError("The house policy is required")
        for asset in self.assets:
            if asset.active and not (
                house[-1].live_providers.get(asset.symbol) and house[-1].history_providers.get(asset.symbol)
            ):
                raise ValueError(f"The house policy does not price {asset.symbol}")
        return self

    def check_display_windows(self, now: datetime) -> None:
        """PP-09: from now on, no accepted collateral may have a longer window. Superseded versions are not checked."""
        accepted = {a.symbol for a in self.assets if a.collateral_status is CollateralStatus.ACCEPTED}
        for policy_id in self.policy_ids:
            current = self.policy_at(policy_id, now)
            for policy in self.policy_versions(policy_id):
                if policy is not current and policy.effective_from <= now:
                    continue
                if longer := sorted(accepted & policy.freshness_seconds_by_asset.keys()):
                    raise ValueError(
                        f"{policy_id} v{policy.version} gives accepted collateral a longer window: {longer}"
                    )

    def _check_policy(self, policy: PricePolicy) -> None:
        for symbol, seconds in policy.freshness_seconds_by_asset.items():
            if self.asset(symbol) is None:
                raise ValueError(f"{policy.policy_id} gives {symbol} a window, but it is not in the catalogue")
            if seconds <= policy.freshness_seconds:
                raise ValueError(f"{policy.policy_id}: the window for {symbol} must be longer than freshness_seconds")
        for kind, orders in (("live", policy.live_providers), ("history", policy.history_providers)):
            for symbol, order in orders.items():
                asset = self.asset(symbol)
                if asset is None:
                    raise ValueError(f"{policy.policy_id} prices {symbol}, which is not in the catalogue")
                if len(set(order)) != len(order):
                    raise ValueError(f"{policy.policy_id} names a {kind} provider twice for {symbol}")
                named = [asset.instrument(p) for p in order]
                if None in named:
                    raise ValueError(f"{policy.policy_id} names a provider with no {symbol} instrument")
                # A named provider may lack this path in the current build, but not all of them.
                if not any(i is not None and (i.live if kind == "live" else i.history) for i in named):
                    raise ValueError(f"{policy.policy_id} has no usable {kind} provider for {symbol}")

    def asset(self, symbol: str) -> CatalogueAsset | None:
        return next((a for a in self.assets if a.symbol == symbol), None)

    @property
    def active_assets(self) -> list[CatalogueAsset]:
        """Accepted collateral first: it is loaded and checked before assets that are only watched."""
        return sorted(
            (a for a in self.assets if a.active), key=lambda a: a.collateral_status is not CollateralStatus.ACCEPTED
        )

    @property
    def policy_ids(self) -> list[str]:
        return list(dict.fromkeys(p.policy_id for p in self.policies))

    def policy_versions(self, policy_id: str) -> list[PricePolicy]:
        return sorted((p for p in self.policies if p.policy_id == policy_id), key=lambda p: p.version)

    def policy_at(self, policy_id: str, moment: datetime) -> PricePolicy | None:
        """The version in force at `moment`; None before the policy existed."""
        in_force = [p for p in self.policy_versions(policy_id) if p.effective_from <= moment]
        return in_force[-1] if in_force else None
