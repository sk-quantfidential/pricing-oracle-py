# feature.epic-CCR-0023.xrp-second-history: real XRP prices for 2021 to 2023, from OKX

**Epic:** CCR-0023, real market data (Pricing Oracle).
**Specs:** TSE `asset_catalogue_and_price_policies.md` v0.2.2 §2.1.

## Summary

- Coinbase has no XRP bars from 2021-01-20 to 2023-07-12 (904 days). OKX has every one, daily, and every hour of 2023.
- Coinbase does return two hourly bars inside that gap (2023-07-01 and 2023-07-10, 00:00) that are 50% to 60% above the
  market. An instrument can now have `closed` periods: bars from them are stored as received but never enter a policy's
  series. XRP-USD is marked closed for the gap.
- OKX XRP-USDT becomes XRP's second **history** source. The live XRP price still comes from Coinbase only. If Coinbase
  stops sending bars, XRP's history, including the bar in progress, continues from OKX, as for BTC.
- **For Kingo to decide:** the gap lies in the period of `house` version 1, so versions 1 and 2 are edited. PP-06 says a version
  is never edited. The exception is proposed because nothing is deployed and no loan is secured on XRP (monitor only).

OKX quotes in USDT, treated as USD (spec §2.1). Where both have a daily close they differ by 0.04% (median) and at most 0.5%
since July 2023; before the gap by 0.10% and at most 2.7%.

## Testing

Ruff, mypy strict and pytest pass. Run live on a store that already held the calculated candles.
A separate review found the two false bars; both are now left out.

## Risk / rollback

XRP hours missing at Coinbase are now also filled from OKX, marked `backfilled`. A revert stops new OKX bars, but those already
in the curated series stay, because it is append-only. In Development, delete the store to go back fully.
