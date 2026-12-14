# feature.epic-CCR-0023.pricing-oracle

## Summary

First version of the Pricing Oracle, the one place market prices enter the crypto credit system. It implements
TSE `specs/services/crypto-credit/pricing_oracle_service_spec.md` v0.1.0 and the delivery paths contract
`specs/contracts/market-data/market_data_delivery_paths.md` v0.2.0 (TSE PR #10).

- Event path (E1): `GET /v1/price-updates` (SSE). Source order Deribit index, then OKX, then Coinbase; 60 s
  freshness; divergence above 1% flagged.
- Historic path (H1): `GET /v1/price-series`. Source order Coinbase, then Deribit, then OKX. Append-only SQLite
  candle store with versions; a missing primary bar is retried for 7 days, then backfilled from the next source
  (`backfilled`, `gap_reason`); a late primary bar supersedes a backfill as a new version.
- Sources: Coinbase (candles, ticker), Deribit (index, polled), OKX (confirmed candles, tickers).
- mTLS required outside DEVELOPMENT; `PO_*` settings; no secrets (market data is public).

## Depends on

- coinbase-client-gw-py main (PR #3 merged), deribit-py-ws-gw PR #3 (Decimal prices), okx-client-gw-py PR #6 (UTC times).
  The Deribit and OKX pins move to `main` after those merge.
- Actions secrets `CLIENT_GW_CORE_READ_TOKEN` (read client-gw-core-py) and `GATEWAYS_READ_TOKEN` (read coinbase-client-gw-py and deribit-py-ws-gw). OKX is public.

## Testing

`uv run ruff check src tests && uv run ruff format --check src tests && uv run mypy && uv run pytest -q`:
42 tests pass. Unit tests use fake feeds and gateway services; contract tests drive the HTTP app. No live venue
run here (the build sandbox cannot reach the venues).

## Known limitations

- Deribit historic candles deferred (index has no candle history of its own).
- Deribit SOL index name (`sol_usd`) to be confirmed against the live venue; the mapping is configurable.
- Yahoo (H2 trad-fi) comes in yahoo-client-gw-py.
