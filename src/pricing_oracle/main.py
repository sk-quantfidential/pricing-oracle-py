"""Run the oracle. Outside DEVELOPMENT it serves only over mTLS (caller certificates required)."""

from __future__ import annotations

import ssl

import uvicorn

from .adapters.clock import SystemClock
from .adapters.coinbase import CoinbaseCandleFeed, CoinbaseQuoteFeed
from .adapters.sqlite_store import SqliteCandleStore
from .application.event_path import PricePublisher
from .application.historic_path import HistoricService
from .application.ports import CandleFeed, QuoteFeed
from .config import Settings
from .domain.prices import PricePolicy, Source, SourceHierarchy
from .presentation.app import Container, create_app


def main() -> None:
    settings = Settings()
    clock, hierarchy, policy = SystemClock(), SourceHierarchy(), PricePolicy()
    candle_feeds: dict[Source, CandleFeed] = {}
    quote_feeds: list[QuoteFeed] = []
    if settings.enable_coinbase:
        candle_feeds[Source.COINBASE] = CoinbaseCandleFeed()
        quote_feeds.append(CoinbaseQuoteFeed())
    container = Container(
        publisher=PricePublisher(hierarchy, policy, clock),
        historic=HistoricService(candle_feeds, SqliteCandleStore(settings.candle_db_path), hierarchy, clock, policy),
        quote_feeds=quote_feeds,
        ingest_interval_seconds=settings.ingest_interval_seconds,
    )
    app = create_app(container)

    tls: dict[str, object] = {}
    if settings.tls_cert_path and settings.tls_key_path and settings.client_ca_path:
        tls = {
            "ssl_certfile": str(settings.tls_cert_path),
            "ssl_keyfile": str(settings.tls_key_path),
            "ssl_ca_certs": str(settings.client_ca_path),
            "ssl_cert_reqs": ssl.CERT_REQUIRED,
        }
    uvicorn.run(app, host=settings.host, port=settings.port, **tls)  # type: ignore[arg-type]


if __name__ == "__main__":
    main()
