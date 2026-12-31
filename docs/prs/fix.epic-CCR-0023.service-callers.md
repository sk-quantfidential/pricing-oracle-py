# fix.epic-CCR-0023.service-callers

**Epic:** CCR-0023. Pushed as `claude/project-thread-mej3a0`.

## Summary

- Over mTLS the Pricing Oracle accepted any certificate from the internal CA. It now accepts only the callers PSAS-TRAD-001 §7
  *Service callers* lists for it: the BFF and the Margin Monitor.
- The caller is read from the certificate's one URI name, `spiffe://<trust domain>/<workload id>`. No such name, more than
  one, an unlisted one or one from another deployment is refused: the connection is closed before a request is read, and
  the refusal is logged. This covers every route, health checks included.
- `PO_TRUST_DOMAIN` is new and required wherever a client CA is set, so always outside DEVELOPMENT. The caller list is in
  code, not a setting.
- Half an mTLS setup is refused in DEVELOPMENT too. Before, the service quietly started on plain HTTP.
- DEVELOPMENT without TLS is unchanged.

## Spec

PSAS-TRAD-001 §7 (AR-01, *Service callers*) and the §13 test *Unlisted service caller*, both proposed in
[TSE PR 46](https://github.com/sk-quantfidential/trading-system-ecosystem-specs/pull/46). Merge that first. The format of
the name is proposed there too.

## Testing

240 tests pass; ruff and mypy clean. The new tests run a real TLS server with certificates from a throwaway CA. With the check
switched off, nine of them fail.

## Notes

- The same module is in pricing-oracle-py, portfolio-manager-py and margin-monitor-py, with its own caller list in each.
  They share no library, and margin-monitor-py is kept free of private dependencies.
- It extends uvicorn's `H11Protocol`, because uvicorn does not pass the client certificate to the app. `uv.lock` pins the
  version, and the TLS tests fail if an upgrade breaks it.
- The tests make throwaway certificates, so `cryptography` joins the development dependencies. It is not in the image.
- Merged with PR 8 (external data block): its settings tests now also set `PO_TRUST_DOMAIN`.
- Not changed here: a listed caller can resume a TLS session for up to 2 hours after its certificate expires. It needs that
  caller's own session secret.
- Separately reviewed: nothing blocking. Its findings are fixed or listed here; the fixes were not reviewed again.

## Risk / rollback

No environment uses mTLS yet. Whoever issues the certificates must put the URI name in them. Revert to roll back.
