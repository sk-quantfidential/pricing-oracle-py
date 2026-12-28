"""H2 GetTradFiSeries over HTTP (contract v0.2.1): decimal strings, gaps, error body."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime

import pytest
from fastapi.testclient import TestClient

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.event_path import PricePublisher
from pricing_oracle.application.historic_path import HistoricService
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.application.tradfi_path import TradFiService
from pricing_oracle.presentation.app import Container, create_app

from ..conftest import FakeClock, market
from ..unit.test_tradfi import AFTER_CLOSE, MON, THU, WED, FakeYahoo


@pytest.fixture
def container(store: SqliteCandleStore) -> Container:
    clock = FakeClock(AFTER_CLOSE)
    yahoo = FakeYahoo()
    yahoo.hold(MON, WED, THU, close="6001.25")
    config = market()
    registry = InstrumentRegistry(config)
    return Container(
        config=config,
        registry=registry,
        clock=clock,
        publisher=PricePublisher(config, clock),
        historic=HistoricService(config, registry, {}, store, clock),
        tradfi=TradFiService(yahoo, store, clock, {"^GSPC": "USD"}, history_start=MON),
        run_background=False,
    )


@pytest.fixture
def client(container: Container) -> Iterator[TestClient]:
    with TestClient(create_app(container)) as c:
        yield c


async def test_series_with_a_gap_as_decimal_strings(container: Container, client: TestClient) -> None:
    assert container.tradfi is not None
    await container.tradfi.ingest("^GSPC")
    response = client.get(
        "/v1/tradfi-series", params={"instrument": "^GSPC", "interval": "1d", "from": "2026-12-14T00:00:00Z"}
    )
    assert response.status_code == 200
    body = response.json()
    assert (body["instrument"], body["interval"], body["currency"], body["source"]) == ("^GSPC", "1d", "USD", "yahoo")
    assert [c["period_start"] for c in body["candles"]] == [
        "2026-12-14T00:00:00Z",
        "2026-12-15T00:00:00Z",
        "2026-12-16T00:00:00Z",
        "2026-12-17T00:00:00Z",
    ]
    assert body["candles"][0]["close"] == "6001.25" and body["candles"][0]["source"] == "yahoo"
    assert body["candles"][1]["is_gap"] is True and body["candles"][1]["gap_reason"] == "no_source"
    assert body["stale"] is False
    assert body["latest_event_time"] == datetime(2026, 12, 17, 21, 0, tzinfo=UTC).isoformat().replace("+00:00", "Z")


def test_bad_requests_use_the_common_error_body(client: TestClient) -> None:
    response = client.get("/v1/tradfi-series", params={"instrument": "AAPL", "interval": "1d", "from": "2026-12-14Z"})
    assert response.status_code == 400
    body = response.json()
    assert body["error"] == "INVALID_REQUEST" and body["psas_op"] == "OP-0104"
    assert [v["field"] for v in body["field_violations"]] == ["from"]
    response = client.get(
        "/v1/tradfi-series", params={"instrument": "^GSPC", "interval": "1h", "from": "2026-12-14T00:00:00Z"}
    )
    assert [v["field"] for v in response.json()["field_violations"]] == ["interval"]
    response = client.get(
        "/v1/tradfi-series", params={"instrument": "AAPL", "interval": "1d", "from": "2026-12-14T00:00:00Z"}
    )
    assert response.status_code == 400 and response.json()["field_violations"][0]["field"] == "instrument"
