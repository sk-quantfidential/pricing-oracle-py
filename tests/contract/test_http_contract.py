"""H1 over HTTP and E1 as server-sent events (contract v0.2.0), plus the error body."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.event_path import PricePublisher
from pricing_oracle.application.historic_path import HistoricService
from pricing_oracle.domain.prices import PricePolicy, Source, SourceHierarchy
from pricing_oracle.presentation.app import Container, create_app

from ..conftest import HOUR, T0, FakeCandleFeed, FakeClock, quote

START = T0 - 4 * HOUR


@pytest.fixture
def parts(clock: FakeClock, store: SqliteCandleStore) -> tuple[Container, FakeCandleFeed, FakeCandleFeed]:
    coinbase, deribit = FakeCandleFeed(Source.COINBASE), FakeCandleFeed(Source.DERIBIT)
    coinbase.hold(START, START + HOUR, START + 3 * HOUR)
    deribit.hold(START + 2 * HOUR, close="101.5")
    hierarchy = SourceHierarchy()
    container = Container(
        publisher=PricePublisher(hierarchy, PricePolicy(), clock),
        historic=HistoricService({f.source: f for f in (coinbase, deribit)}, store, hierarchy, clock),
        run_background=False,
    )
    return container, coinbase, deribit


@pytest.fixture
def client(parts: tuple[Container, FakeCandleFeed, FakeCandleFeed]) -> Iterator[TestClient]:
    with TestClient(create_app(parts[0])) as c:
        yield c


class TestPriceSeries:
    async def test_series_with_backfill_as_decimal_strings(
        self, parts: tuple[Container, FakeCandleFeed, FakeCandleFeed], client: TestClient
    ) -> None:
        container = parts[0]
        await container.historic.ingest(*_btc_hour(), START, T0)
        response = client.get(
            "/v1/price-series", params={"asset": "BTC", "interval": "1h", "from": "2026-12-14T05:00:00Z"}
        )
        assert response.status_code == 200
        body = response.json()
        assert body["asset"] == "BTC" and body["interval"] == "1h" and body["stale"] is False
        assert body["latest_event_time"] == "2026-12-14T08:00:00Z"
        assert [c["period_start"] for c in body["candles"]] == [
            "2026-12-14T05:00:00Z",
            "2026-12-14T06:00:00Z",
            "2026-12-14T07:00:00Z",
            "2026-12-14T08:00:00Z",
        ]
        backfill = body["candles"][2]
        assert backfill == {
            "period_start": "2026-12-14T07:00:00Z",
            "open": "101.5",
            "high": "101.5",
            "low": "101.5",
            "close": "101.5",
            "volume": "1.5",
            "source": "deribit",
            "backfilled": True,
            "is_gap": False,
            "gap_reason": None,
        }
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["x-correlation-id"]

    def test_bad_requests_name_their_fields(self, client: TestClient) -> None:
        response = client.get("/v1/price-series", params={"asset": "DOGE", "interval": "5m", "user": "x"})
        assert response.status_code == 400
        body = response.json()
        assert body["error"] == "INVALID_REQUEST" and body["psas_op"] == "OP-0104" and not body["retryable"]
        assert {v["field"] for v in body["field_violations"]} == {"asset", "interval", "from", "user"}
        assert body["correlation_id"] == response.headers["x-correlation-id"]

    def test_too_many_candles(self, client: TestClient) -> None:
        response = client.get(
            "/v1/price-series", params={"asset": "BTC", "interval": "1h", "from": "2026-01-01T00:00:00Z"}
        )
        assert response.status_code == 400
        assert response.json()["field_violations"][0]["field"] == "to"

    def test_unknown_path_is_not_found(self, client: TestClient) -> None:
        body = client.get("/v1/orders").json()
        assert body["error"] == "NOT_FOUND"

    def test_ready_only_with_a_fresh_price(
        self, parts: tuple[Container, FakeCandleFeed, FakeCandleFeed], client: TestClient
    ) -> None:
        assert client.get("/ready").status_code == 503
        parts[0].publisher.receive(quote())
        parts[0].publisher.tick()
        assert client.get("/ready").status_code == 200


def _btc_hour() -> tuple[Any, Any]:
    from pricing_oracle.domain.candles import Interval
    from pricing_oracle.domain.prices import Asset

    return Asset.BTC, Interval.HOUR


async def test_price_updates_stream(parts: tuple[Container, FakeCandleFeed, FakeCandleFeed]) -> None:
    container = parts[0]
    app = create_app(container)
    container.publisher.receive(quote(Source.DERIBIT, "95000", seq=1))
    container.publisher.receive(quote(Source.OKX, "97000", seq=1))
    container.publisher.tick()
    inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    inbox.put_nowait({"type": "http.request", "body": b"", "more_body": False})
    events: list[dict[str, Any]] = []
    status: list[int] = []

    async def receive() -> dict[str, Any]:
        return await inbox.get()

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.start":
            status.append(message["status"])
        elif message.get("body"):
            for frame in message["body"].decode().strip().split("\n\n"):
                lines = dict(line.split(": ", 1) for line in frame.splitlines())
                assert lines["event"] == "price"
                events.append(json.loads(lines["data"]))
            if len(events) == 1:
                container.publisher.receive(quote(Source.DERIBIT, "95100", seq=2))
                container.publisher.tick()
            if len(events) >= 2:
                inbox.put_nowait({"type": "http.disconnect"})

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": "GET",
        "scheme": "https",
        "path": "/v1/price-updates",
        "raw_path": b"/v1/price-updates",
        "query_string": b"",
        "root_path": "",
        "headers": [(b"host", b"oracle")],
        "client": ("127.0.0.1", 1),
        "server": ("oracle", 443),
    }
    await asyncio.wait_for(app(scope, receive, send), 3)
    assert status == [200]
    assert events[0] == {
        "asset": "BTC",
        "mid": "95000",
        "bid": "94999",
        "ask": "95001",
        "source": "deribit",
        "event_time": "2026-12-14T09:00:00Z",
        "ingestion_time": "2026-12-14T09:00:00Z",
        "sequence": 1,
        "stale": False,
        "divergent": True,
    }
    assert (events[1]["mid"], events[1]["sequence"]) == ("95100", 2)
    assert container.publisher.subscriber_count == 0
