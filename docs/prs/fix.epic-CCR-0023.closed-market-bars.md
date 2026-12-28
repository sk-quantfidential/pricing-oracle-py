# fix.epic-CCR-0023.closed-market-bars: two false XRP prices no longer reach the house history

**Epic:** CCR-0023, real market data (Pricing Oracle).
**Specs:** TSE `asset_catalogue_and_price_policies.md` v0.2.2 (AC-06, ACT-ACP-11).

## Summary

- Coinbase did not trade XRP from 2021-01-20 to 2023-07-12, but returns two hourly bars from that time (2023-07-01 and
  2023-07-10, 00:00 UTC) that are 50% to 60% above the market.
- An instrument can now have `closed` periods. Bars from them are stored as received but never enter a policy's series. A
  calculated candle stands there once hourly history from before the gap is stored; until then, XRP's hourly history begins on
  2023-07-13. XRP-USD is marked closed for the gap.
- Using OKX's real XRP prices for the gap was prepared here and taken out: Kingo decided on 2026-12-28 that the calculated
  candles are fine for now.

## Testing

Ruff, mypy strict and pytest pass. A separate review found the two false bars and cleared the fix.

## Risk / rollback

A store that already curated a false bar keeps it, because no other provider has one to replace it with. Delete a
Development store to be clean. Revert to roll back.
