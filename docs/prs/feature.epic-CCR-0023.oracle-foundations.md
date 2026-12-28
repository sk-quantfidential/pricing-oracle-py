# feature.epic-CCR-0023.oracle-foundations

## Summary

Build step 1 of real market data: the Pricing Oracle can price any catalogued asset, keeps every provider's history, and
answers by price policy. Implements TSE market data delivery paths v0.3.0, asset catalogue and price policies v0.1.0 and
Pricing Oracle service spec v0.2.0, as far as listed here.

- **Assets and policies are configuration** (`market_data.json`): BTC, ETH and SOL as collateral; XRP, COMP, ZEC, TAO,
  HYPE, VVV, STRK and ADA to watch. New: `GET /v1/asset-catalogue`, `GET /v1/price-policies`.
- **Every provider's bars are kept**, and each policy's curated series is built from them. Both are append-only and
  versioned. `GET /v1/price-series` takes `policy`, `provider` and `known_at`.
- **Refresh follows the clock**: 30 seconds after each boundary, asking each minute for up to 5 minutes for a late bar.
  First loads run in the background and pick up where they stopped after a restart.
- **Two defects fixed**: an hourly series was marked stale for most of every hour, because its age ran from the start of
  the bar; and after a restart, consumers dropped live prices because `sequence` began again. Events now carry
  `stream_id`.
- **One bad market no longer stops the others**: Coinbase refuses a whole subscription if one product is unknown, so
  each is checked first. `/health` lists the ones that cannot be used.

Not in this PR: the bar in progress, 4h and 1w bars, bar-change events, the synthetic provider, import and correction.

## Testing

Ruff, mypy strict and pytest pass. The service was also started where every venue is blocked: it kept running, served
the catalogue and reported history as `LOADING`.

Run against live Coinbase on 2026-12-28, with the other venues switched off:

- All 11 instruments are usable, and each sent live prices during an 80 second stream.
- BTC, ETH and SOL had all daily (from 2020) and hourly (from 2023) history within about a minute. The watch assets
  followed over the next two minutes. The database was about 100 MB with STRK's hourly bars still loading.
- After a restart, history was served at once and loading carried on from where it had stopped.
- Hours with no trade are kept as gaps. BTC has 10 since 2023.

Not tested live: Deribit and OKX, and the refresh at the top of the hour (covered by tests with a fake clock).

Known limit: Coinbase sends a price only when a trade happens, so COMP turns stale after a quiet minute. It is a watch
asset, so no loan is affected. Freshness is set per policy today; a per-asset window needs a spec change.

## Risk / rollback

- **Merge crypto-credit-api-py's `fix.epic-CCR-0023.oracle-v0-3-feed` first.** The current BFF fails on a price for an
  asset it does not know, which would end its live feed.
- `PO_INGEST_INTERVAL_SECONDS` is replaced by `PO_REFRESH_MINUTES`.
- History is reloaded into new tables. The old `candles` table is left in place and no longer read, so a rollback finds
  it as it was.
- Pinned to the commit of coinbase-client-gw-py PR 4.
