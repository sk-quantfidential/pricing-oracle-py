# pricing-oracle-py — Claude instructions

Pricing Oracle service. Python 3.14.11+, uv, FastAPI, ruff, mypy strict, pytest. Repo epic
code: PRO. Programme work uses the plan's epic (for example `epic-CCR-0023`).

## Rules

- Reads venues only through their market-data gateways (ADR 0005); holds no venue credentials.
- Prices and sizes are `Decimal`, parsed from JSON text; never float.
- Market bars are never interpolated. Calculated candles are kept apart (`calculated_candle_data`), marked, and given only
  to callers that ask. Candles are append-only; a change is a new version. Outside DEVELOPMENT serve only over mTLS.
- Specs live in trading-system-ecosystem-specs; change the spec first, then the code.

## Checks

```bash
uv run ruff check src tests && uv run ruff format --check src tests && uv run mypy && uv run pytest -q
```

## Git

- Branch `<type>.epic-<CODE>-<NNNN>.<milestone>`; PR doc at `docs/prs/<branch>.md`; squash merge to `main`.
- Commits: `<type>(epic-<CODE>-<NNNN>): why, not what`.
