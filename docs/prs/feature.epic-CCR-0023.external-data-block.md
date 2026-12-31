# feature.epic-CCR-0023.external-data-block: no external data outside Development until licences are enforced

**Epic:** CCR-0023, real market data (Pricing Oracle).
**Specs:** TSE `market_data_delivery_paths.md` v0.7.0 §5.1 (XD-01 to XD-05, ACT-MDP-44 to 46), in
[TSE PR 44](https://github.com/sk-quantfidential/trading-system-ecosystem-specs/pull/44). Merge that first.

## Summary

- Kingo decided on 2026-12-30 that production must not read external data until provider licences are recorded and access is
  matched to them. Until now nothing stopped it.
- In STAGING and PRODUCTION the service refuses to start while Coinbase, Deribit, OKX or Yahoo is switched on. All four are on by
  default, so each must be switched off by name. No setting lifts the block.
- It also refuses to start on a candle store that already holds prices. Stored bars are served even with every source off, so a
  store copied from Development would otherwise get round the block.
- `PO_ENVIRONMENT` has no default any more. It used to default to DEVELOPMENT, so a deployment that forgot it would have
  passed the block and served without mTLS.

## Effect on what runs today

None in Development: `crypto-credit-dev-env` already sets `PO_ENVIRONMENT: DEVELOPMENT`. Starting the service by hand now needs
the variable. A STAGING or PRODUCTION instance can start, but has no prices and never becomes ready.

## Testing

Ruff, mypy strict and pytest pass. A separate review found the copied-store gap and a refusal that did not name the provider without mTLS. Both are
fixed and tested; the fixes were not reviewed again.

## Risk / rollback

Revert to roll back.
