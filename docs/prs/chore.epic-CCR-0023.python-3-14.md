# chore.epic-CCR-0023.python-3-14

**Epic:** CCR-0023. Pushed as `claude/project-thread-n3t774`.

## Summary

Nothing in the project needs Python 3.13. The minimum is 3.14.11 because earlier 3.14 releases can report one TLS
connection's error on another. A check that provokes the fault hit 60 of 60 healthy connections on 3.14.6 and 0 of
60 on 3.14.11.

- `pyproject.toml` requires Python 3.14.11, and ruff targets 3.14.
- The image's build stage moves to `python:3.14` and its runtime stage to `python:3.14-slim`. Both stop with an
  error on a Python older than 3.14.11.
- `.python-version` holds CI and local runs to 3.14, from 3.14.11 up, and CI moves from uv 0.11 to 0.13. Without the
  pin CI would use 3.15, and uv 0.11 does not know 3.14.11.
- `uv.lock` only drops files for older Pythons, and moves to a newer lock format revision. No library version
  changes.
- One `except` line loses its brackets, which is ruff's 3.14 style. It means the same.
- The pins to the gateway repos stay on their current commits, which work on 3.14.11.
- The caller tests still work around the TLS fault. Only the comment changes, to say which releases have it.

## Testing

On 3.14.11: lint, format, mypy strict and 249 tests pass. The image's install steps were run outside Docker with the
uv version the Dockerfile uses: they work on 3.14.11 and are refused on 3.14.6. The image itself was not built.

## Risk / rollback

Revert to roll back.
