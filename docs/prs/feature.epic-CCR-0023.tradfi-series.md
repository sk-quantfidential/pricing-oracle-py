# feature.epic-CCR-0023.tradfi-series

## Summary

Serves H2 `GetTradFiSeries` from TSE delivery paths contract v0.2.1 and oracle spec v0.1.1 (TSE PR #11):
`GET /v1/tradfi-series?instrument=&interval=1d&from=&to=`, daily Yahoo bars through yfinance-client-gw.

- Allowlist and currency per instrument from `PO_TRADFI_INSTRUMENTS` (Reference Data stand-in); default IBIT, ETHA,
  ^GSPC, ^VIX, DX-Y.NYB, ^IRX in USD.
- NYSE calendar from its holiday rules (Good Friday, observed Saturday and Sunday holidays, Juneteenth from 2022).
  Weekends and holidays are not returned; a closed session with no bar is a gap (`no_source`). The session in
  progress is never stored.
- Trad-fi candles go in the same append-only SQLite store (new table with the same no-update, no-delete triggers),
  keyed by instrument and session; a corrected bar is a new version. Ingest runs with the hourly job and re-reads the
  last 7 days so a late fill is picked up.
- Stale once the first session after the latest candle closed more than a day ago.
- `1h` refused for now (deferred in the contract).

## Depends on

- yfinance-client-gw-py PR #1, pinned by commit; move to `main` after merge.
- Actions secret `GATEWAYS_READ_TOKEN` must also read yfinance-client-gw-py.

## Testing

`uv run ruff check src tests && uv run ruff format --check src tests && uv run mypy && uv run pytest -q`: 56 pass
(14 new: calendar, service, store, adapter, HTTP contract). No live Yahoo run (the sandbox cannot reach Yahoo).

## Known limitations

- Yahoo is not a licensed feed; terms allow personal use only (contract §5).
- One-off NYSE closures are not in the holiday rules and show as gaps.
