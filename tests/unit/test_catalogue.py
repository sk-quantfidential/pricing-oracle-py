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

from ..conftest import T0, market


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

    def test_xrp_history_has_a_second_provider_but_its_live_price_does_not(self) -> None:
        config = load_market_config()
        okx = config.asset("XRP").instrument(Source.OKX)  # type: ignore[union-attr]
        assert okx is not None and (okx.instrument, okx.live, okx.history) == ("XRP-USDT", False, True)
        for policy in config.policy_versions("house"):
            assert policy.history_providers["XRP"] == (Source.COINBASE, Source.OKX)
            assert policy.live_providers["XRP"] == (Source.COINBASE,)

    def test_act_acp_01_an_asset_is_added_by_configuration_alone(self, tmp_path: Path) -> None:
        data = load_market_config().model_dump(mode="json")
        new = {**next(a for a in data["assets"] if a["symbol"] == "XRP"), "symbol": "CBETH", "name": "cbETH"}
        new["instruments"] = [{**new["instruments"][0], "instrument": "CBETH-USD"}]
        data["assets"].append(new)
        data["policies"][-1]["live_providers"]["CBETH"] = ["coinbase"]
        data["policies"][-1]["history_providers"]["CBETH"] = ["coinbase"]
        path = tmp_path / "market.json"
        path.write_text(json.dumps(data))
        assert InstrumentRegistry(load_market_config(path)).live(Source.COINBASE)["CBETH"] == "CBETH-USD"

    def test_act_acp_09_a_longer_window_for_accepted_collateral_is_refused_at_start(self, tmp_path: Path) -> None:
        data = load_market_config().model_dump(mode="json")
        data["policies"][-1]["freshness_seconds_by_asset"]["BTC"] = 300
        path = tmp_path / "market.json"
        path.write_text(json.dumps(data))
        with pytest.raises(ValueError, match="longer window"):
            load_market_config(path)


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


class TestDisplayWindows:
    def config(self, symbol: str, seconds: int = 300, effective_from: str = "2026-01-01T00:00:00Z") -> MarketConfig:
        second = {
            "version": 2,
            "effective_from": effective_from,
            "freshness_seconds_by_asset": {symbol: seconds},
        }
        return market(extra_policies=(second,))

    def test_a_window_must_be_longer_and_for_a_known_asset(self) -> None:
        with pytest.raises(ValueError, match="must be longer"):
            self.config("XRP", 60)
        with pytest.raises(ValueError, match="not in the catalogue"):
            self.config("DOGE")

    @pytest.mark.parametrize("effective_from", ["2026-01-01T00:00:00Z", "2027-01-01T00:00:00Z"])
    def test_act_acp_09_refused_for_collateral_now_or_later(self, effective_from: str) -> None:
        self.config("XRP", effective_from=effective_from).check_display_windows(T0)
        with pytest.raises(ValueError, match="accepted collateral"):
            self.config("BTC", effective_from=effective_from).check_display_windows(T0)

    def test_act_acp_09_a_superseded_version_is_not_checked(self) -> None:
        old = {"version": 2, "effective_from": "2026-01-01T00:00:00Z", "freshness_seconds_by_asset": {"BTC": 300}}
        new = {"version": 3, "effective_from": "2026-02-01T00:00:00Z"}
        market(extra_policies=(old, new)).check_display_windows(T0)

    def test_the_shipped_windows(self) -> None:
        [first, second] = load_market_config().policy_versions("house")
        assert first.freshness_seconds_by_asset == {}
        assert second.freshness_seconds_by_asset == {"COMP": 1800, "TAO": 300, "STRK": 300, "VVV": 300}
        assert (second.live_providers, second.history_providers) == (first.live_providers, first.history_providers)
