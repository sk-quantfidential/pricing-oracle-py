# feature.epic-CCR-0023.missing-history: ask only for missing history, and leave no holes in it

**Epic:** CCR-0023, real market data (Pricing Oracle).
**Specs:** TSE `market_data_delivery_paths.md` v0.5.0 (§3.4, §3.5), `pricing_oracle_service_spec.md` v0.4.0.

## Summary

- A query for history older than what is stored answers at once and starts a background read of the missing part only.
  The stored range stays one unbroken block, so the same range is never read twice.
- Each provider's first date is found once and stored. Nothing before it is requested, and `first_available` tells the
  caller where the series begins. First loads no longer walk through years before a listing.
- Bars still missing after 7 days are asked for again every 30 days; after a failure, only those that failed, an hour later.
- A period no provider has gets a calculated candle at once, in its own table `calculated_candle_data`, with its algorithm and
  the bar it came from. A real bar takes its place when one arrives. Queries get calculated candles only with
  `include_calculated=true`; without it they see a gap, as before.
- A late bar is now taken from the next provider after 5 minutes instead of waiting for a query or 7 days,
  also when the first provider is down.

## Testing

Ruff, mypy strict and pytest pass. A separate review found twelve faults in two rounds (outages, two providers, a store from before);
all are fixed, each with a test, except load speed, which was measured. Run live against Coinbase and OKX: a repeated query makes no request, and the 904 days XRP
was not traded on Coinbase (2021 to 2023) are filled and marked.

## Risk / rollback

The store gains three tables and no column; a store from before is kept and not loaded again.
Revert to roll back: the old version ignores the new tables.
