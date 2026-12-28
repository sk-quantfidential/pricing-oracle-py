from __future__ import annotations

from pathlib import Path

import pytest

from pricing_oracle.config import Settings


def test_mtls_required_outside_development(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PO_ENVIRONMENT", "STAGING")
    with pytest.raises(ValueError, match="mTLS"):
        Settings()
    monkeypatch.setenv("PO_TLS_CERT_PATH", "/run/cert.pem")
    monkeypatch.setenv("PO_TLS_KEY_PATH", "/run/key.pem")
    monkeypatch.setenv("PO_CLIENT_CA_PATH", "/run/ca.pem")
    assert Settings().client_ca_path == Path("/run/ca.pem")


def test_development_defaults_to_localhost() -> None:
    assert Settings().host == "127.0.0.1"


def test_refresh_must_divide_the_hour() -> None:
    assert Settings(refresh_minutes=15).refresh_minutes == 15
    with pytest.raises(ValueError, match="divide 60"):
        Settings(refresh_minutes=25)
