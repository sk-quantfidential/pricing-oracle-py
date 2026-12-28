"""Catalogue and policy rules (TSE asset_catalogue_and_price_policies.md)."""

from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from pricing_oracle.adapters.market_config import load_market_config
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.domain.catalogue import CollateralStatus, MarketConfig
from pricing_oracle.domain.prices import Source

from ..conftest import market


class TestShippedFile:
    def test_launch_assets(self) -> None:
        config = load_market_config()
        accepted = [a.symbol for a in config.assets if a.collateral_status is CollateralStatus.ACCEPTED]
        assert accepted == ["BTC", "ETH", "SOL"]
        watched = {a.symbol for a in config.assets} - set(accepted)
        assert watched == {"XRP", "COMP", "ZEC", "TAO", "HYPE", "VVV", "STRK", "ADA"}

    def test_every_asset_is_priced_from_coinbase(self) -> None:
        config = load_market_config()
        for asset in config.assets:
            entry = asset.instrument(Source.COINBASE)
            assert entry is not None and entry.instrument == f"{asset.symbol}-USD"

    def test_act_acp_01_an_asset_is_added_by_configuration_alone(self, tmp_path: Path) -> None:
        data = load_market_config().model_dump(mode="json")
        new = {**next(a for a in data["assets"] if a["symbol"] == "XRP"), "symbol": "CBETH", "name": "cbETH"}
        new["instruments"] = [{**new["instruments"][0], "instrument": "CBETH-USD"}]
        data["assets"].append(new)
        data["policies"][0]["live_providers"]["CBETH"] = ["coinbase"]
        data["policies"][0]["history_providers"]["CBETH"] = ["coinbase"]
        path = tmp_path / "market.json"
        path.write_text(json.dumps(data))
        assert InstrumentRegistry(load_market_config(path)).live(Source.COINBASE)["CBETH"] == "CBETH-USD"


def _edit(change: Callable[[dict[str, Any]], None]) -> dict[str, Any]:
    data = market().model_dump(mode="json")
    change(data)
    return data


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda d: d["assets"].append(d["assets"][0]), "twice"),
        (lambda d: d["policies"].append(d["policies"][0]), "version appears twice"),
        (lambda d: d["policies"][0].update(policy_id="other"), "house policy is required"),
        (lambda d: d["policies"][0]["live_providers"].pop("XRP"), "does not price XRP"),
        (lambda d: d["policies"][0]["live_providers"].update(XRP=["okx"]), "no XRP instrument"),
        (lambda d: d["policies"][0]["live_providers"].update(DOGE=["okx"]), "not in the catalogue"),
        (lambda d: d["assets"][0]["instruments"][0].update(history=False), "no usable history provider for XRP"),
        (lambda d: d["policies"].append({**d["policies"][0], "version": 2}), "take effect later"),
        (lambda d: d["assets"][0].update(surprise=1), "Extra inputs"),
    ],
)
def test_a_bad_file_is_refused(change: Callable[[dict[str, Any]], None], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        MarketConfig.model_validate(_edit(change))


def test_policy_version_in_force() -> None:
    later = {"version": 2, "effective_from": "2026-06-01T00:00:00Z"}
    config = market(extra_policies=(later,))

    def version(moment: datetime) -> int | None:
        policy = config.policy_at("house", moment)
        return None if policy is None else policy.version

    assert version(datetime(2019, 1, 1, tzinfo=UTC)) is None
    assert version(datetime(2026, 5, 31, tzinfo=UTC)) == 1
    assert version(datetime(2026, 6, 1, tzinfo=UTC)) == 2


class Checker:
    def __init__(self, **problems: str) -> None:
        self.problems, self.down, self.calls = problems, False, 0

    async def problem(self, instrument: str) -> str | None:
        self.calls += 1
        if self.down:
            raise ConnectionError
        return self.problems.get(instrument.split("-")[0])


class TestInstruments:
    async def test_act_acp_02_a_delisted_market_loses_only_its_own_asset(self) -> None:
        checker = Checker(XRP="delisted")
        registry = InstrumentRegistry(market(), {Source.COINBASE: checker})
        await registry.refresh()
        assert set(registry.live(Source.COINBASE)) == {"BTC", "ETH"}
        assert [(a.symbol, registry.available(a)) for a in registry.config.active_assets] == [
            ("BTC", True),
            ("ETH", True),
            ("XRP", False),
        ]
        checker.problems = {}
        await registry.refresh()
        assert "XRP" in registry.live(Source.COINBASE)

    async def test_a_check_without_an_answer_changes_nothing(self) -> None:
        checker = Checker(XRP="delisted")
        registry = InstrumentRegistry(market(), {Source.COINBASE: checker})
        await registry.refresh()
        checker.down, checker.calls = True, 0
        await registry.refresh()
        assert set(registry.live(Source.COINBASE)) == {"BTC", "ETH"}
        assert checker.calls == 2
