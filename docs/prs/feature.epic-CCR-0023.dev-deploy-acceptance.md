# feature.epic-CCR-0023.dev-deploy-acceptance

## Summary

Adds a container image so the Pricing Oracle can run in the Dev stack (crypto-credit-dev-env, `live-prices` profile).

## What changes

- `Dockerfile`: build stage on `python:3.13` (it has git, which uv needs for the gateway git sources), runtime on
  `python:3.13-slim` as an unprivileged user (uid 10001), candle store under `/var/lib/app/data`, port 8100.
- The private gateway repos are read with a GitHub token from the BuildKit secret `github_token`. The git config
  holding it is removed in the same layer, so the token is in no layer and not in the image.
- `.dockerignore` keeps tests, caches, local databases and `.env` files out of the build context.

## Security

- No secret in the image. Settings stay `PO_*`; mTLS is still required outside DEVELOPMENT.

## Testing

Built in a sandbox and started in the stack next to the BFF: the service starts and answers on port 8100. The
sandbox cannot reach the exchanges, so live data was not seen there.
