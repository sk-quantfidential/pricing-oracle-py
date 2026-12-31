"""Synthetic prices: consistent, labelled, and kept out of the house policy (service spec §5.1)."""

from __future__ import annotations

from datetime import timedelta

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.adapters.synthetic import SyntheticCandleFeed, SyntheticQuoteFeed, with_synthetic
from pricing_oracle.application.event_path import PricePublisher
from pricing_oracle.application.historic_path import HistoricService
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.config import Settings
from pricing_oracle.domain.candles import Interval, SeriesKey
from pricing_oracle.domain.prices import Source

from ..conftest import HOUR, T0, FakeClock, market

KEY = SeriesKey(Source.SYNTHETIC, "BTC", "SYNTHETIC-BTC", Interval.HOUR)


async def test_live_prices_and_bars_agree(clock: FakeClock) -> None:
    feed = SyntheticCandleFeed()
    first, second = (await feed.fetch(KEY, T0 - 2 * HOUR, T0, T0)).candles
    assert first.close == second.open
    price = await anext(aiter(SyntheticQuoteFeed(lambda: {"BTC": "SYNTHETIC-BTC"}, clock).quotes()))
    assert price.mid == second.close
    assert await feed.forming(KEY, T0) is None
    forming = await feed.forming(KEY, T0 + timedelta(minutes=5))
    assert forming is not None and forming.open == second.close
    # The same again after a restart.
    assert (await SyntheticCandleFeed().fetch(KEY, T0 - 2 * HOUR, T0, T0)).candles == [first, second]


async def test_only_the_synthetic_policy_uses_them(store: SqliteCandleStore, clock: FakeClock) -> None:
    config = with_synthetic(market())
    publisher = PricePublisher(config, clock)
    publisher.receive(await anext(aiter(SyntheticQuoteFeed(lambda: {"BTC": "SYNTHETIC-BTC"}, clock).quotes())))
    assert [(u.policy, u.source) for u in publisher.tick()] == [("synthetic-house", Source.SYNTHETIC)]
    feeds = {Source.SYNTHETIC: SyntheticCandleFeed()}
    history = HistoricService(config, InstrumentRegistry(config), feeds, store, clock)
    while not await history.advance(KEY):
        pass
    window = ("BTC", Interval.HOUR, T0 - 2 * HOUR, T0)
    assert len((await history.series(*window, policy="synthetic-house")).candles) == 2
    assert (await history.series(*window)).candles == []


def test_refused_outside_development(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings().enable_synthetic is False
    monkeypatch.setenv("PO_ENVIRONMENT", "STAGING")
    monkeypatch.setenv("PO_ENABLE_SYNTHETIC", "true")
    for name in ("TLS_CERT", "TLS_KEY", "CLIENT_CA"):
        monkeypatch.setenv(f"PO_{name}_PATH", "/run/x.pem")
    for name in ("COINBASE", "DERIBIT", "OKX", "YAHOO"):
        monkeypatch.setenv(f"PO_ENABLE_{name}", "false")
    with pytest.raises(ValueError, match="Synthetic prices are for DEVELOPMENT only"):
        Settings()
