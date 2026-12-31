# pricing-oracle-py

The Pricing Oracle: the one place prices enter the crypto credit system. It reads public market data through the venue
market-data gateways, selects a price per asset by the source hierarchy, flags stale and divergent prices, keeps an
append-only candle history with missing-bar repair, and serves both delivery paths.

Spec: TSE `specs/services/crypto-credit/pricing_oracle_service_spec.md` v0.5.0 and
`specs/contracts/market-data/market_data_delivery_paths.md` v0.7.0, and
`specs/contracts/market-data/asset_catalogue_and_price_policies.md` v0.2.0.

## Interfaces

| Method and path | Contract | PSAS op |
|-----------------|----------|---------|
| `GET /v1/price-series?asset=&interval=&from=&to=&policy=&provider=&known_at=&include_forming=&include_calculated=` | H1 GetPriceSeries | OP-0104 |
| `GET /v1/price-updates` (server-sent events `config`, `price`, `bar`) | E1 PriceUpdated, E4 BarChanged | OP-0103 |
| `GET /v1/asset-catalogue` | C1 | — |
| `GET /v1/price-policies` | C2 | — |
| `GET /health` | Liveness; `degraded` after a background job restarted, or when an offered history is empty | — |
| `GET /ready` | Ready while an asset accepted as collateral has a fresh price | — |

Errors are `common.v1.ErrorResponse` bodies. Outside DEVELOPMENT the service listens only over mTLS and refuses
callers without a certificate from the configured CA. A caller must also be on the PSAS §7 list of service
callers: its certificate names it in one URI, `spiffe://<PO_TRUST_DOMAIN>/<workload id>`. Allowed: `crypto-credit-bff` and `margin-monitor`.
Any other connection is closed before a request is read, health checks included. A refused certificate from our CA is
logged; one from another CA, or none, fails in the TLS handshake and is not. The list is in `presentation/callers.py`;
no setting widens it.

Renewed certificate, key and CA files are used from the next connection on, with no restart (PSAS §7 *Workload certificate
renewal*, `workload_tls.py`). Files that cannot be used are logged as a warning, and the last good ones stay in use.

A caller whose certificate has expired is refused, even when it resumes a session, and its open connections are closed.

Not built yet: 4h and 1w bars, history import and correction, the metrics of service spec §7, and the version fields on
H2 candles.

## Assets and price policies

`src/pricing_oracle/market_data.json` holds the asset catalogue and the price policies. Adding an asset or a policy
version is a reviewed change to that file; `PO_MARKET_DATA_CONFIG_PATH` points at another one, in DEVELOPMENT
only. The service refuses to start on a file that breaks a rule. Instruments are checked with their provider at start
and at each refresh, and an unusable one takes only its own asset out.

## History

Every provider's bars are kept as received (`provider_bars`). Each policy's curated series is built from them
(`curated_bars`). Both are append-only and versioned, so `known_at` answers what was known at a moment. First loads run
in the background, collateral first. Refreshes run 30 seconds after each `PO_REFRESH_MINUTES` boundary. A provider that
is switched off keeps its stored bars and its rank.

A provider is asked only for history that is not stored, and never for anything before its first date, which is found once
(`first_dates`). A query for older history answers at once with `history_status: LOADING` while the missing part is read.

Where no provider has a bar, a calculated candle fills the hole at once (`calculated_candle_data`): flat at the last close,
zero volume. A query gets these only with `include_calculated=true`, marked `calculated`. Otherwise it gets a gap. To change
the calculation, edit `domain/calculated.py` and rename `ALGORITHM`: stored candles are then calculated again.

## Synthetic prices

`PO_ENABLE_SYNTHETIC=true` adds invented live prices and bars for every asset, under their own policy
`synthetic-house`, for work without a network. The `house` policy never uses them. The service refuses to start with
them outside DEVELOPMENT.

## Sources in this version

- Coinbase: candles (historic primary) and ticker (event, third) through coinbase-client-gw.
- Deribit: index price (event primary), polled once a second through deribit-client-gw. Deribit candles are deferred.
- OKX: confirmed USDT spot candles (historic, third; daily bars use `1Dutc`) and tickers (event, second) through
  okx-client-gw. USDT is read as USD.
- Yahoo: daily trad-fi bars (H2, `GET /v1/tradfi-series`) through yfinance-client-gw, for the allowlist in
  `PO_TRADFI_INSTRUMENTS` (JSON symbol to currency). Missing NYSE sessions are gaps. Not a licensed feed:
  demonstration use only.

Gateways are pinned to commits.

**External data is blocked outside DEVELOPMENT** (contract §5.1). The service refuses to start in STAGING or PRODUCTION while
any of the four sources above is switched on, or its candle store already holds prices. No setting lifts this: provider licences must be recorded and enforced first.

## Configuration

`PO_ENVIRONMENT` (required: `DEVELOPMENT`, `STAGING` or `PRODUCTION`), `PO_HOST`, `PO_PORT`, `PO_CANDLE_DB_PATH`, `PO_TLS_CERT_PATH`, `PO_TLS_KEY_PATH`,
`PO_CLIENT_CA_PATH`, `PO_ENABLE_COINBASE`, `PO_ENABLE_DERIBIT`, `PO_ENABLE_OKX`, `PO_ENABLE_YAHOO`, `PO_ENABLE_SYNTHETIC`,
`PO_TRADFI_INSTRUMENTS`, `PO_REFRESH_MINUTES`, `PO_MARKET_DATA_CONFIG_PATH`, `PO_TRUST_DOMAIN`. No API keys: market data is public.

## Development

```bash
uv sync
uv run ruff check src tests && uv run ruff format --check src tests && uv run mypy && uv run pytest -q
PO_ENVIRONMENT=DEVELOPMENT uv run python -m pricing_oracle.main
```
