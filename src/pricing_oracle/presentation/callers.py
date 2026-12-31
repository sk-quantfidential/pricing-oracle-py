"""Which service is calling, read from its certificate (PSAS §7 *Service callers*, P5, P9).

A certificate from the internal CA proves only that the caller is one of our services. This decides whether it is one
that may call this service. It is decided when the connection opens, so no route can be reached around it, and ends
when the certificate expires."""

from __future__ import annotations

import asyncio
import logging
import ssl
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from uvicorn.protocols.http.h11_impl import H11Protocol

from ..workload_tls import ReloadingContext

_log = logging.getLogger(__name__)

# How often an open connection's certificate is checked for expiry, at least. Timers do not follow a changed clock.
RECHECK_S = 60.0

# Workload ids from the PSAS list. Not a setting: adding a caller is a reviewed change to the PSAS, then to this line.
ALLOWED_CALLERS = ("crypto-credit-bff", "margin-monitor")


def certificate_names(certificate: Mapping[str, Any] | None) -> list[str]:
    """The URI names in a verified certificate. The common name and DNS names do not identify a workload."""
    return [value for kind, value in (certificate or {}).get("subjectAltName", ()) if kind == "URI"]


def caller_checked_protocol(trust_domain: str) -> type[H11Protocol]:
    """uvicorn's HTTP protocol, closed to any connection whose certificate does not name an allowed caller, or has
    expired. TLS checks the expiry only in a full handshake: resumed sessions and open connections outlive it."""
    allowed = {f"spiffe://{trust_domain}/{workload}" for workload in ALLOWED_CALLERS}

    class CallerCheckedProtocol(H11Protocol):
        caller_allowed = False
        expires_at = 0.0
        recheck: asyncio.TimerHandle | None = None

        def connection_made(self, transport: asyncio.Transport) -> None:  # type: ignore[override]
            super().connection_made(transport)
            certificate = transport.get_extra_info("peercert")
            names = certificate_names(certificate)
            self.caller_allowed = len(names) == 1 and names[0] in allowed
            if not self.caller_allowed:
                _log.warning("Refused a caller at %s: its certificate names %r", self.client, names)
                transport.abort()
                return
            self.expires_at = ssl.cert_time_to_seconds(certificate["notAfter"])
            self._watch_expiry()

        def _watch_expiry(self) -> None:
            if not self._cut_if_expired():
                wait = min(self.expires_at - time.time(), RECHECK_S)
                self.recheck = self.loop.call_later(wait, self._watch_expiry)

        def _cut_if_expired(self) -> bool:
            if time.time() < self.expires_at:
                return False
            if self.caller_allowed:
                self.caller_allowed = False
                _log.warning("Closed the connection from %s: its certificate has expired", self.client)
                self.transport.abort()
            return True

        def connection_lost(self, exc: Exception | None) -> None:
            if self.recheck is not None:
                self.recheck.cancel()
            super().connection_lost(exc)

        def data_received(self, data: bytes) -> None:
            # A request can arrive together with the certificate, before the abort takes effect, or just after expiry,
            # before the timer runs.
            if self.caller_allowed and not self._cut_if_expired():
                super().data_received(data)

    return CallerCheckedProtocol


def mtls_options(cert: Path, key: Path, client_ca: Path, trust_domain: str) -> dict[str, Any]:
    """uvicorn options for serving over mTLS to the allowed callers only."""
    return {
        "ssl_certfile": str(cert),
        "ssl_keyfile": str(key),
        "ssl_ca_certs": str(client_ca),
        "ssl_cert_reqs": ssl.CERT_REQUIRED,
        # uvicorn would read the files once. This builds the same context again when they are renewed.
        "ssl_context_factory": lambda _config, build: ReloadingContext(build, (cert, key, client_ca)),
        "http": caller_checked_protocol(trust_domain),
        # A WebSocket upgrade would hand the connection to another protocol. This service has none.
        "ws": "none",
    }
