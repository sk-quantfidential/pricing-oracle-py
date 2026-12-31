from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.config import Settings
from pricing_oracle.domain.calculated import SeriesRef
from pricing_oracle.domain.candles import Interval, SeriesKey
from pricing_oracle.domain.prices import Source
from pricing_oracle.domain.tradfi import TradFiCandle
from pricing_oracle.main import build

from ..conftest import T0
from ..conftest import bar as one_bar

PRICE = Decimal(50)

EXTERNAL = ("COINBASE", "DERIBIT", "OKX", "YAHOO")


@pytest.fixture(params=["STAGING", "PRODUCTION"])
def outside_development(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """A deployment that would start: mTLS set up, no external provider."""
    monkeypatch.setenv("PO_ENVIRONMENT", request.param)
    for name in ("TLS_CERT", "TLS_KEY", "CLIENT_CA"):
        monkeypatch.setenv(f"PO_{name}_PATH", "/run/x.pem")
    monkeypatch.setenv("PO_TRUST_DOMAIN", "staging.example")
    for name in EXTERNAL:
        monkeypatch.setenv(f"PO_ENABLE_{name}", "false")


@pytest.mark.usefixtures("outside_development")
def test_mtls_required_outside_development(monkeypatch: pytest.MonkeyPatch) -> None:
    assert Settings().client_ca_path == Path("/run/x.pem")
    monkeypatch.delenv("PO_CLIENT_CA_PATH")
    with pytest.raises(ValueError, match="mTLS"):
        Settings()


@pytest.mark.usefixtures("outside_development")
@pytest.mark.parametrize("provider", EXTERNAL)
def test_external_data_is_blocked_outside_development(monkeypatch: pytest.MonkeyPatch, provider: str) -> None:
    """ACT-MDP-44: one provider switched on, or merely left at its default, stops the start."""
    monkeypatch.setenv(f"PO_ENABLE_{provider}", "true")
    with pytest.raises(ValueError, match=f"blocked outside DEVELOPMENT; switch off PO_ENABLE_{provider}"):
        Settings()
    monkeypatch.delenv(f"PO_ENABLE_{provider}")
    with pytest.raises(ValueError, match=f"blocked outside DEVELOPMENT; switch off PO_ENABLE_{provider}"):
        Settings()


@pytest.mark.usefixtures("outside_development")
def test_the_block_is_reported_without_mtls_too(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PO_ENABLE_OKX", "true")
    for name in ("TLS_CERT", "TLS_KEY", "CLIENT_CA"):
        monkeypatch.delenv(f"PO_{name}_PATH")
    with pytest.raises(ValueError, match="switch off PO_ENABLE_OKX"):
        Settings()


@pytest.mark.usefixtures("outside_development")
@pytest.mark.parametrize("table", ["provider", "curated", "calculated", "tradfi"])
async def test_a_store_that_holds_prices_is_refused_outside_development(tmp_path: Path, table: str) -> None:
    """ACT-MDP-46: stored bars are served without a feed, so a store from DEVELOPMENT must not start."""
    path = tmp_path / "candles.sqlite3"
    store, bar = SqliteCandleStore(path), one_bar(T0)
    if table == "provider":
        await store.put_provider(SeriesKey(Source.COINBASE, "BTC", "BTC-USD", Interval.HOUR), [bar], T0)
    elif table == "curated":
        await store.put_curated("house", [bar], T0)
    elif table == "calculated":
        await store.put_calculated(
            SeriesRef("house", "BTC", Interval.HOUR), [replace(bar, source=None, calculation="test", based_on=T0)], T0
        )
    else:
        await store.put_tradfi(TradFiCandle("IBIT", T0.date(), PRICE, PRICE, PRICE, PRICE, None, Source.YAHOO))
    assert store.holds_prices()
    store.close()
    with pytest.raises(ValueError, match="must start empty"):
        build(Settings(candle_db_path=path))


@pytest.mark.usefixtures("outside_development")
def test_nothing_external_is_wired_outside_development(tmp_path: Path) -> None:
    container = build(Settings(candle_db_path=tmp_path / "candles.sqlite3"))
    assert (container.quote_feeds, container.historic.feeds, container.registry.checkers) == ([], {}, {})
    assert container.tradfi is None


def test_every_provider_switch_is_covered_by_the_block() -> None:
    """A new provider must join the block, or this fails."""
    switches = {name for name in Settings.model_fields if name.startswith("enable_")}
    assert switches == {f"enable_{name.lower()}" for name in EXTERNAL} | {"enable_synthetic"}


def test_the_environment_must_be_stated(monkeypatch: pytest.MonkeyPatch) -> None:
    """ACT-MDP-45: a missing setting cannot pass for DEVELOPMENT."""
    monkeypatch.delenv("PO_ENVIRONMENT")
    with pytest.raises(ValueError, match="environment"):
        Settings()


def test_development_defaults_to_localhost() -> None:
    assert Settings().host == "127.0.0.1"


def test_refresh_must_divide_the_hour() -> None:
    assert Settings(refresh_minutes=15).refresh_minutes == 15
    with pytest.raises(ValueError, match="divide 60"):
        Settings(refresh_minutes=25)


@pytest.mark.usefixtures("outside_development")
def test_only_the_reviewed_asset_file_is_used_outside_development(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PO_MARKET_DATA_CONFIG_PATH", "/tmp/other.json")
    with pytest.raises(ValueError, match="shipped with the service"):
        Settings()
