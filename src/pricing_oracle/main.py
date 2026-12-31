"""Run the oracle. Outside DEVELOPMENT it serves only over mTLS (caller certificates required)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from functools import partial
from typing import cast

import uvicorn
from deribit_client_gw.adapters.websocket.exchange import DeribitWsClient
from deribit_client_gw.presentation.market_data_service import DeribitMarketDataService
from okx_client_gw.adapters.http.okx_http_client import OkxHttpClient
from okx_client_gw.adapters.websocket.okx_ws_client import OkxWsClient
from okx_client_gw.application.services.instrument_service import InstrumentService as OkxInstrumentService
from okx_client_gw.application.services.market_service import MarketDataService as OkxMarketDataService
from okx_client_gw.application.services.streaming_service import StreamingService as OkxStreamingService
from okx_client_gw.domain.enums import Bar, InstType
from okx_client_gw.ports.http_client import OkxHttpClientProtocol

from .adapters.clock import SystemClock
from .adapters.coinbase import CoinbaseCandleFeed, CoinbaseQuoteFeed
from .adapters.deribit import DeribitIndexChecker, DeribitIndexQuoteFeed
from .adapters.market_config import load_market_config
from .adapters.okx import OkxCandleFeed, OkxInstrumentChecker, OkxQuoteFeed
from .adapters.sqlite_store import SqliteCandleStore
from .adapters.synthetic import SyntheticCandleFeed, SyntheticQuoteFeed, with_synthetic
from .adapters.yahoo import YahooTradFiFeed
from .application.event_path import PricePublisher
from .application.historic_path import HistoricService
from .application.instruments import InstrumentRegistry
from .application.ports import CandleFeed, QuoteFeed
from .application.tradfi_path import TradFiService
from .config import Environment, Settings
from .domain.prices import Source
from .presentation.app import Container, create_app
from .presentation.callers import mtls_options


@asynccontextmanager
async def _deribit() -> AsyncIterator[DeribitMarketDataService]:
    client = DeribitWsClient()
    async with client:
        yield DeribitMarketDataService(api_dispatcher=client)


@asynccontextmanager
async def _okx_candles() -> AsyncIterator[OkxMarketDataService]:
    client = OkxHttpClient()
    async with client:
        # OkxHttpClient inherits request/get from client-gw-core with **kwargs signatures, which mypy will not
        # match to the gateway's own OkxHttpClientProtocol. The calls MarketDataService makes are supported.
        yield OkxMarketDataService(cast("OkxHttpClientProtocol", client))


@asynccontextmanager
async def _okx_instruments() -> AsyncIterator[OkxInstrumentService]:
    async with OkxHttpClient() as client:
        yield OkxInstrumentService(cast("OkxHttpClientProtocol", client))


@asynccontextmanager
async def _okx_tickers() -> AsyncIterator[OkxStreamingService]:
    client = OkxWsClient()
    async with client:
        yield OkxStreamingService(client)


def build(settings: Settings) -> Container:
    """Wire the service from its settings. Nothing is connected until it runs."""
    clock, config = SystemClock(), load_market_config(settings.market_data_config_path)
    if settings.enable_synthetic:
        config = with_synthetic(config)
    registry = InstrumentRegistry(config)
    candle_feeds: dict[Source, CandleFeed] = {}
    quote_feeds: list[QuoteFeed] = []
    if settings.enable_coinbase:
        coinbase = CoinbaseCandleFeed()
        candle_feeds[Source.COINBASE] = coinbase
        registry.checkers[Source.COINBASE] = coinbase
        quote_feeds.append(CoinbaseQuoteFeed(partial(registry.live, Source.COINBASE)))
    if settings.enable_deribit:
        registry.checkers[Source.DERIBIT] = DeribitIndexChecker(_deribit)
        # Event path only: the index has no candle history of its own (Deribit candles deferred).
        quote_feeds.append(DeribitIndexQuoteFeed(_deribit, partial(registry.live, Source.DERIBIT)))
    if settings.enable_okx:
        registry.checkers[Source.OKX] = OkxInstrumentChecker(_okx_instruments, InstType.SPOT)
        candle_feeds[Source.OKX] = OkxCandleFeed(_okx_candles, bar_type=Bar)
        quote_feeds.append(OkxQuoteFeed(_okx_tickers, partial(registry.live, Source.OKX)))
    if settings.enable_synthetic:
        candle_feeds[Source.SYNTHETIC] = SyntheticCandleFeed()
        quote_feeds.append(SyntheticQuoteFeed(partial(registry.live, Source.SYNTHETIC), clock))
    store = SqliteCandleStore(settings.candle_db_path)
    if settings.environment is not Environment.DEVELOPMENT and store.holds_prices():
        store.close()
        # Stored bars are served with every provider switched off, so a DEVELOPMENT store would get round the block.
        raise ValueError("The candle store already holds prices: outside DEVELOPMENT it must start empty (XD-04)")
    tradfi = (
        TradFiService(YahooTradFiFeed(), store, clock, settings.tradfi_instruments) if settings.enable_yahoo else None
    )
    publisher = PricePublisher(config, clock)
    return Container(
        config=config,
        registry=registry,
        publisher=publisher,
        historic=HistoricService(config, registry, candle_feeds, store, clock, on_change=publisher.bar_changed),
        clock=clock,
        tradfi=tradfi,
        quote_feeds=quote_feeds,
        refresh_every=timedelta(minutes=settings.refresh_minutes),
    )


def main() -> None:
    settings = Settings()  # type: ignore[call-arg]  # read from PO_*; a missing environment is refused here
    app = create_app(build(settings))

    tls: dict[str, object] = {}
    if settings.tls_cert_path and settings.tls_key_path and settings.client_ca_path:
        assert settings.trust_domain  # Settings refuse a client CA without one
        tls = mtls_options(
            settings.tls_cert_path, settings.tls_key_path, settings.client_ca_path, settings.trust_domain
        )
    uvicorn.run(app, host=settings.host, port=settings.port, **tls)  # type: ignore[arg-type]


if __name__ == "__main__":
    main()
