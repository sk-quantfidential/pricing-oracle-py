# pricing-oracle-py

The Pricing Oracle: the one place prices enter the crypto credit system. It reads public market data through the venue
market-data gateways, selects a price per asset by the source hierarchy, flags stale and divergent prices, keeps an
append-only candle history with missing-bar repair, and serves both delivery paths.

Spec: TSE `specs/services/crypto-credit/pricing_oracle_service_spec.md` v0.1.0 and
`specs/contracts/market-data/market_data_delivery_paths.md` v0.2.0 (acceptance tests ACT-MDP-09, 13 to 18).

## Interfaces

| Method and path | Contract | PSAS op |
|-----------------|----------|---------|
| `GET /v1/price-series?asset=&interval=&from=&to=` | H1 GetPriceSeries | OP-0104 |
| `GET /v1/price-updates` (server-sent events, `price`) | E1 PriceUpdated | OP-0103 |
| `GET /health`, `GET /ready` | Liveness; ready once an asset has a fresh price | — |

Errors are `common.v1.ErrorResponse` bodies. Outside DEVELOPMENT the service listens only over mTLS and refuses
callers without a certificate from the configured CA.

## Sources in this version

- Coinbase: candles (historic primary) and ticker (event, third) through coinbase-client-gw.
- Deribit: index price (event primary), polled once a second through deribit-client-gw. Deribit candles are deferred.
- OKX: confirmed USDT spot candles (historic, third; daily bars use `1Dutc`) and tickers (event, second) through
  okx-client-gw. USDT is read as USD.
- Yahoo: daily trad-fi bars (H2, `GET /v1/tradfi-series`) through yfinance-client-gw, for the allowlist in
  `PO_TRADFI_INSTRUMENTS` (JSON symbol to currency). Missing NYSE sessions are gaps. Not a licensed feed:
  demonstration use only.

Gateways are pinned to commits; the Yahoo pin moves to `main` once yfinance-client-gw-py PR #1 merges.

## Configuration

`PO_ENVIRONMENT`, `PO_HOST`, `PO_PORT`, `PO_CANDLE_DB_PATH`, `PO_TLS_CERT_PATH`, `PO_TLS_KEY_PATH`,
`PO_CLIENT_CA_PATH`, `PO_ENABLE_COINBASE`, `PO_ENABLE_DERIBIT`, `PO_ENABLE_OKX`, `PO_ENABLE_YAHOO`,
`PO_TRADFI_INSTRUMENTS`, `PO_INGEST_INTERVAL_SECONDS`. No API keys: market data is public.

## Development

```bash
uv sync
uv run ruff check src tests && uv run ruff format --check src tests && uv run mypy && uv run pytest -q
uv run python -m pricing_oracle.main
```
