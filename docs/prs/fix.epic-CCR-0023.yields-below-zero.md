# fix.epic-CCR-0023.yields-below-zero: load the Treasury yield series

**Epic:** CCR-0023, end-to-end check of Development. Spec: `market_data_delivery_paths.md` v0.7.1, contract H2 (merge that
first), then yfinance-client-gw-py PR 3.

## Summary

- `^IRX` never loaded, because nine sessions in March 2020 had yields of zero or less. It is now marked as a yield and
  kept as Yahoo reports it.
- A price of zero or less is still refused for every other instrument.
- Uses the gateway commit from yfinance-client-gw-py PR 3. That move also brings in the gateway's Python 3.14 change.

## Testing

- New test: a yield series with zero and negative values is stored and read back; a zero price is refused.
- In the Development stack with real Yahoo data, all six series load: 1,758 `^IRX` sessions from 2 January 2020 to 30 December
  2026, the lowest value -0.235.

## Review

Reviewed by a separate agent, with nothing that must be fixed. Its points are optional.
The set of yields is fixed in code, so another yield added in the settings needs a code change as well.

## Risk / rollback

No stored data changes. Revert to roll back; yields already stored below zero would then fail to read, so delete
the Development price volume as well.
