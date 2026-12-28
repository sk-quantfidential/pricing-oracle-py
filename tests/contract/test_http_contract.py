"""H1 over HTTP and E1 as server-sent events (contract v0.3.0), C1 and C2, plus the error body."""

from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import AsyncIterator, Iterator
from typing import Any

import pytest
from fastapi.testclient import TestClient

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.event_path import PricePublisher
from pricing_oracle.application.historic_path import HistoricService
from pricing_oracle.application.instruments import InstrumentRegistry
from pricing_oracle.domain.candles import BarChanged, ChangeReason, Interval, SeriesKey
from pricing_oracle.domain.catalogue import MarketConfig
from pricing_oracle.domain.prices import Quote, Source
from pricing_oracle.presentation.app import Container, _run_background, create_app

from ..conftest import HOUR, T0, FakeCandleFeed, FakeClock, market, quote

START = T0 - 4 * HOUR


@pytest.fixture
def parts(clock: FakeClock, store: SqliteCandleStore) -> tuple[Container, FakeCandleFeed, FakeCandleFeed]:
    coinbase, deribit = FakeCandleFeed(Source.COINBASE), FakeCandleFeed(Source.DERIBIT)
    coinbase.hold(START, START + HOUR, START + 3 * HOUR)
    deribit.hold(START + 2 * HOUR, close="101.5")
    config = market(start=START)
    registry = InstrumentRegistry(config)
    container = Container(
        config=config,
        registry=registry,
        clock=clock,
        publisher=PricePublisher(config, clock, stream_id="stream-1"),
        historic=HistoricService(config, registry, {f.source: f for f in (coinbase, deribit)}, store, clock),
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
        await _load(container)
        response = client.get(
            "/v1/price-series", params={"asset": "BTC", "interval": "1h", "from": "2026-12-14T05:00:00Z"}
        )
        assert response.status_code == 200
        body = response.json()
        assert body["asset"] == "BTC" and body["interval"] == "1h" and body["stale"] is False
        assert body["latest_event_time"] == "2026-12-14T09:00:00Z"
        assert (body["policy"], body["policy_versions"], body["provider"]) == ("house", [1], None)
        assert body["history_status"] == "READY"
        assert [c["period_start"] for c in body["candles"]] == [
            "2026-12-14T05:00:00Z",
            "2026-12-14T06:00:00Z",
            "2026-12-14T07:00:00Z",
            "2026-12-14T08:00:00Z",
        ]
        backfill = body["candles"][2]
        assert backfill == {
            "period_start": "2026-12-14T07:00:00Z",
            "period_end": "2026-12-14T08:00:00Z",
            "open": "101.5",
            "high": "101.5",
            "low": "101.5",
            "close": "101.5",
            "volume": "1.5",
            "source": "deribit",
            "version": 1,
            "recorded_at": "2026-12-14T09:00:00Z",
            "is_closed": True,
            "backfilled": True,
            "corrected": False,
            "calculated": False,
            "calculation": None,
            "incomplete": False,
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

    @pytest.mark.parametrize(
        ("params", "field"),
        [
            ({"policy": "none"}, "policy"),
            ({"policy": "house", "provider": "coinbase"}, "provider"),
            ({"provider": "kraken"}, "provider"),
            ({"known_at": "2026-12-14T05:00:00"}, "known_at"),
            ({"include_forming": "yes"}, "include_forming"),
            ({"include_calculated": "1"}, "include_calculated"),
            ({"interval": "4h"}, "interval"),
            ({"from": "0001-01-01T00:00:00+14:00"}, "from"),
            ({"to": "9999-12-31T23:59:59-14:00"}, "to"),
            ({"known_at": "0001-01-01T00:00:00+14:00"}, "known_at"),
        ],
    )
    def test_each_parameter_is_checked(self, client: TestClient, params: dict[str, str], field: str) -> None:
        base = {"asset": "BTC", "interval": "1h", "from": "2026-12-14T05:00:00Z"}
        response = client.get("/v1/price-series", params={**base, **params})
        assert response.status_code == 400
        assert [v["field"] for v in response.json()["field_violations"]] == [field]

    async def test_one_provider_as_received(
        self, parts: tuple[Container, FakeCandleFeed, FakeCandleFeed], client: TestClient
    ) -> None:
        await _load(parts[0])
        base = {"asset": "BTC", "interval": "1h", "from": "2026-12-14T05:00:00Z"}
        body = client.get("/v1/price-series", params={**base, "provider": "coinbase"}).json()
        assert (body["policy"], body["policy_versions"], body["provider"]) == (None, [], "coinbase")
        assert [c["is_gap"] for c in body["candles"]] == [False, False, True, False]
        params = {**base, "provider": "coinbase", "include_calculated": "true"}
        body = client.get("/v1/price-series", params=params).json()
        filled, before = body["candles"][2], body["candles"][1]
        assert (filled["calculated"], filled["calculation"]) == (True, "flat-last-close-v1")
        assert (filled["close"], filled["volume"], filled["source"]) == (before["close"], "0", None)
        assert body["first_available"] is not None and not any(c["is_gap"] for c in body["candles"])
        response = client.get("/v1/price-series", params={**base, "provider": "okx"})
        assert (response.status_code, response.json()["error"]) == (422, "SERIES_NOT_OFFERED")

    async def test_act_mdp_24_the_bar_in_progress_is_marked_open(
        self, parts: tuple[Container, FakeCandleFeed, FakeCandleFeed], client: TestClient, clock: FakeClock
    ) -> None:
        await _load(parts[0])
        clock.advance(minutes=1)
        params = {"asset": "BTC", "interval": "1h", "from": "2026-12-14T05:00:00Z", "include_forming": "true"}
        body = client.get("/v1/price-series", params=params).json()
        assert [c["is_closed"] for c in body["candles"]] == [True] * 4 + [False]
        last = body["candles"][-1]
        assert (last["period_start"], last["close"], last["version"], last["recorded_at"]) == (
            "2026-12-14T09:00:00Z",
            "123",
            0,
            None,
        )
        assert body["latest_event_time"] == "2026-12-14T09:00:00Z"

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


async def _load(container: Container) -> None:
    for provider in (Source.COINBASE, Source.DERIBIT):
        while not await container.historic.advance(SeriesKey(provider, "BTC", f"BTC-{provider}", Interval.HOUR)):
            pass


async def test_price_updates_stream(parts: tuple[Container, FakeCandleFeed, FakeCandleFeed]) -> None:
    container = parts[0]
    app = create_app(container)
    container.publisher.receive(quote(Source.DERIBIT, "95000", seq=1))
    container.publisher.receive(quote(Source.OKX, "97000", seq=1))
    container.publisher.tick()
    container.publisher.keep_alive_seconds = 0.05  # the client leaves once it has seen one
    inbox: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    inbox.put_nowait({"type": "http.request", "body": b"", "more_body": False})
    events: list[tuple[str, dict[str, Any]]] = []
    status: list[int] = []

    async def receive() -> dict[str, Any]:
        return await inbox.get()

    async def send(message: dict[str, Any]) -> None:
        if message["type"] == "http.response.start":
            status.append(message["status"])
        elif message.get("body"):
            if message["body"] == b": keep-alive\n\n":
                inbox.put_nowait({"type": "http.disconnect"})
                return
            for frame in message["body"].decode().strip().split("\n\n"):
                lines = dict(line.split(": ", 1) for line in frame.splitlines())
                events.append((lines["event"], json.loads(lines["data"])))
            if len(events) == 2:
                container.publisher.receive(quote(Source.DERIBIT, "95100", seq=2))
                container.publisher.tick()
                container.publisher.bar_changed(
                    BarChanged("BTC", "house", Interval.HOUR, T0 - HOUR, 1, T0, ChangeReason.CLOSED)
                )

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
    assert [name for name, _ in events] == ["config", "price", "bar", "price"]
    assert events[0][1] == {"config_version": "test"}
    assert events[2][1] == {
        "asset": "BTC",
        "policy": "house",
        "interval": "1h",
        "period_start": "2026-12-14T08:00:00Z",
        "version": 1,
        "period_end": "2026-12-14T09:00:00Z",
        "reason": "CLOSED",
    }
    assert events[1][1] == {
        "asset": "BTC",
        "policy": "house",
        "policy_version": 1,
        "stream_id": "stream-1",
        "mid": "95000",
        "bid": "94999",
        "ask": "95001",
        "source": "deribit",
        "event_time": "2026-12-14T09:00:00Z",
        "ingestion_time": "2026-12-14T09:00:00Z",
        "sequence": 1,
        "stale": False,
        "divergent": True,
        "last_trade_price": None,
        "last_trade_time": None,
    }
    assert (events[3][1]["mid"], events[3][1]["sequence"]) == ("95100", 2)
    assert container.publisher.subscriber_count == 0


class TestConfiguration:
    async def test_catalogue_says_which_assets_can_be_priced(
        self, parts: tuple[Container, FakeCandleFeed, FakeCandleFeed], client: TestClient
    ) -> None:
        class Checker:
            async def problem(self, instrument: str) -> str | None:
                return "delisted" if instrument.startswith("XRP") else None

        parts[0].registry.checkers[Source.COINBASE] = Checker()
        await parts[0].registry.refresh()
        body = client.get("/v1/asset-catalogue").json()
        assert body["config_version"] == "test"
        assert {a["symbol"]: a["available"] for a in body["assets"]} == {"BTC": True, "ETH": True, "XRP": False}
        assert client.get("/health").json() == {
            "status": "ok",
            "restarted_jobs": [],
            "unusable_instruments": [{"provider": "coinbase", "asset": "XRP", "reason": "delisted"}],
            "empty_histories": [],
        }

    def test_policies(self, client: TestClient) -> None:
        [house] = client.get("/v1/price-policies").json()["policies"]
        assert (house["policy_id"], house["version"], house["divergence_pct"]) == ("house", 1, "1")
        assert house["live_providers"]["XRP"] == ["coinbase"]


class TestBackground:
    async def test_a_failure_is_reported_and_does_not_stop_the_rest(
        self, parts: tuple[Container, FakeCandleFeed, FakeCandleFeed], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        container = parts[0]
        container.supervisor.restart_seconds = 0.01
        keys = container.historic.keys
        restarted = asyncio.Event()

        def fails_once(provider: Source) -> list[SeriesKey]:
            if not container.supervisor.failures:
                raise sqlite3.OperationalError("disk I/O error")
            restarted.set()
            return keys(provider)

        class Market:
            source = Source.DERIBIT

            async def quotes(self) -> AsyncIterator[Quote]:
                yield quote()
                await asyncio.Event().wait()

        monkeypatch.setattr(container.historic, "keys", fails_once)
        container.quote_feeds = [Market()]
        updates = container.publisher.subscribe()
        task = asyncio.create_task(_run_background(container))
        try:
            async with asyncio.timeout(5):
                await restarted.wait()
                assert (await anext(updates)).asset == "BTC"
        finally:
            task.cancel()
        with TestClient(create_app(container)) as client:
            health = client.get("/health").json()
        assert (health["status"], health["restarted_jobs"]) == ("degraded", ["history"])

    async def test_ready_only_while_a_collateral_price_is_fresh(
        self, parts: tuple[Container, FakeCandleFeed, FakeCandleFeed], client: TestClient, clock: FakeClock
    ) -> None:
        container = parts[0]
        container.publisher.receive(quote(Source.COINBASE, asset="XRP"))
        container.publisher.tick()
        assert client.get("/ready").status_code == 503
        container.publisher.receive(quote())
        container.publisher.tick()
        assert client.get("/ready").status_code == 200
        clock.advance(minutes=2)
        assert client.get("/ready").status_code == 503


async def test_act_acp_01_a_catalogue_asset_is_priced_and_has_history(
    store: SqliteCandleStore, clock: FakeClock
) -> None:
    """Configuration alone adds an asset: no code names it."""
    data = market(start=START).model_dump(mode="json")
    xrp = next(a for a in data["assets"] if a["symbol"] == "XRP")
    data["assets"].append(
        {**xrp, "symbol": "NEW", "name": "New", "instruments": [{**xrp["instruments"][0], "instrument": "NEW-USD"}]}
    )
    for kind in ("live_providers", "history_providers"):
        data["policies"][0][kind]["NEW"] = ["coinbase"]
    config = MarketConfig.model_validate(data)
    feed = FakeCandleFeed(Source.COINBASE)
    feed.hold(*(START + i * HOUR for i in range(4)))
    registry = InstrumentRegistry(config)
    historic = HistoricService(config, registry, {Source.COINBASE: feed}, store, clock)
    publisher = PricePublisher(config, clock)
    publisher.receive(quote(Source.COINBASE, asset="NEW"))
    publisher.tick()
    while not await historic.advance(SeriesKey(Source.COINBASE, "NEW", "NEW-USD", Interval.HOUR)):
        pass
    container = Container(
        config=config, registry=registry, clock=clock, publisher=publisher, historic=historic, run_background=False
    )
    with TestClient(create_app(container)) as client:
        params = {"asset": "NEW", "interval": "1h", "from": "2026-12-14T05:00:00Z"}
        assert len(client.get("/v1/price-series", params=params).json()["candles"]) == 4
        catalogue = {a["symbol"]: a["available"] for a in client.get("/v1/asset-catalogue").json()["assets"]}
    assert catalogue["NEW"] is True
    assert [u.asset for u in publisher.latest()] == ["NEW"]
