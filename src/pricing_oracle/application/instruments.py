"""Which provider instruments can be used now (catalogue AC-05).

Each instrument is checked with its provider at start and then regularly. One that is unknown, delisted or not trading
is left out, so only its own asset loses that provider. A check that cannot be made changes nothing.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field

from ..domain.catalogue import CatalogueAsset, MarketConfig, ProviderInstrument
from ..domain.prices import Asset, Source
from .ports import InstrumentChecker

log = logging.getLogger(__name__)

CHECK_SECONDS = 5


@dataclass
class InstrumentRegistry:
    config: MarketConfig
    checkers: dict[Source, InstrumentChecker] = field(default_factory=dict)
    _unusable: dict[tuple[Source, Asset], str] = field(default_factory=dict)

    async def refresh(self) -> None:
        async with asyncio.TaskGroup() as group:
            for provider, checker in self.checkers.items():
                group.create_task(self._refresh_provider(provider, checker))

    async def _refresh_provider(self, provider: Source, checker: InstrumentChecker) -> None:
        unanswered = 0
        for asset, entry in self._at(provider):
            try:
                async with asyncio.timeout(CHECK_SECONDS):
                    problem = await checker.problem(entry.instrument)
            except Exception:
                log.warning("could not check %s at %s", entry.instrument, provider)
                unanswered += 1
                if unanswered == 2:
                    return  # The provider is not answering; do not hold up the others' prices by asking on.
                continue
            unanswered = 0
            key = (provider, asset.symbol)
            if problem is None:
                if self._unusable.pop(key, None):
                    log.info("%s at %s can be used again", entry.instrument, provider)
            elif self._unusable.get(key) != problem:
                self._unusable[key] = problem
                log.error("%s at %s cannot be used: %s", entry.instrument, provider, problem)

    def usable(self, provider: Source, asset: Asset) -> bool:
        return (provider, asset) not in self._unusable

    def problems(self) -> list[tuple[Source, Asset, str]]:
        return [(provider, asset, reason) for (provider, asset), reason in self._unusable.items()]

    def live(self, provider: Source) -> dict[Asset, str]:
        """Asset to instrument for the event path at one provider."""
        return {a.symbol: i.instrument for a, i in self._at(provider) if i.live and self.usable(provider, a.symbol)}

    def available(self, asset: CatalogueAsset) -> bool:
        """At least one live instrument can be used."""
        return asset.active and any(i.live and self.usable(i.provider, asset.symbol) for i in asset.instruments)

    def _at(self, provider: Source) -> list[tuple[CatalogueAsset, ProviderInstrument]]:
        return [(a, i) for a in self.config.active_assets if (i := a.instrument(provider)) is not None]
