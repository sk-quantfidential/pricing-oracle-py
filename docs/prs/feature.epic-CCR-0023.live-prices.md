# feature.epic-CCR-0023.live-prices: what the asset list and chart need to stay live

**Epic:** CCR-0023, real market data, build step 2 (Pricing Oracle).
**Specs:** TSE `market_data_delivery_paths.md` v0.4.1, `asset_catalogue_and_price_policies.md` v0.2.0,
`pricing_oracle_service_spec.md` v0.3.1.

## Summary

- `/v1/price-updates` starts with a `config` event, then sends `price` and the new `bar` events (E4): a bar closed, was
  repaired, or a first load finished.
- `include_forming=true` on `/v1/price-series` adds the bar in progress. It is never stored, and a slow provider holds the
  answer up for a second at most.
- The stream sends a keep-alive every 15 quiet seconds, and ends for a subscriber too slow to receive a bar change.
- `house` v2 gives four thinly traded, monitor-only assets a longer display window (COMP 30 minutes; TAO, STRK and VVV 5
  minutes). It never affects a loan, nor which provider is used. The service refuses to start if an accepted asset has
  one (PP-09).
- `PO_ENABLE_SYNTHETIC` (DEVELOPMENT only) adds invented prices under their own policy, `synthetic-house`, for work without
  a network. `house` never uses them.

## Testing

Ruff, mypy strict and pytest pass. Bars in progress and bar events were checked live against Coinbase and OKX.

## Risk / rollback

`house` v2 takes effect on 2026-12-29. Merging specs PR 29 confirms its windows. New event names are ignored by the
current BFF. Revert to roll back.
