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
  each is checked first, with Coinbase, OKX and Deribit. `/health` lists the ones that cannot be used.
- **A fault in one part no longer stops the others**: live prices, history and trad-fi run apart and restart after a
  failure, which `/health` shows. `/ready` needs a fresh price for a collateral asset, judged when asked.
- **Queries, refreshes and corrections can overlap**: a bar is stored only if it follows the version it was chosen
  against, so a correction is never overwritten and the same bar is never stored twice.

Not in this PR: the bar in progress, 4h and 1w bars, bar-change and `config` events, the synthetic provider, import and
correction, the service's metrics, and the version fields on daily trad-fi bars.

## Testing

Ruff, mypy strict and pytest pass. The service was also started where every venue is blocked: it kept running, served
the catalogue and reported history as `LOADING`.

Run against live Coinbase and OKX on 2026-12-28:

- All 11 instruments are usable, and each sent live prices during an 80 second stream.
- BTC, ETH and SOL had all daily (from 2020) and hourly (from 2023) Coinbase history within about a minute, and the
  watch assets over the next minutes. OKX loads the same history more slowly, for backfill.
- After a restart, history was served at once and loading carried on from where it had stopped.
- Hours with no trade are kept as gaps. BTC has 10 on Coinbase since 2023.

Not tested live: Deribit, and OKX's live price stream. The development sandbox cannot reach either. After deployment,
check that `/health` lists no Deribit instrument as unusable and that an OKX price arrives.

Known limits:

- Coinbase sends a price only when a trade happens, so COMP turns stale after a quiet minute. It is a watch asset, so no
  loan is affected. The specs PR on freshness windows addresses it.
- XRP has 904 missing daily bars, from 2021 to 2023, when Coinbase did not list it. Coinbase is its only provider.

## Risk / rollback

- **Merge crypto-credit-api-py's `fix.epic-CCR-0023.oracle-v0-3-feed` first.** The current BFF fails on a price for an
  asset it does not know, which would end its live feed.
- `PO_INGEST_INTERVAL_SECONDS` is replaced by `PO_REFRESH_MINUTES`.
- History is reloaded into new tables. The old `candles` table is left in place and no longer read, so a rollback finds
  it as it was.
- Merge coinbase-client-gw-py PR 4 and okx-client-gw-py PR 7 first: this is pinned to their commits. Before OKX PR 7,
  OKX answered history requests with no bars.
