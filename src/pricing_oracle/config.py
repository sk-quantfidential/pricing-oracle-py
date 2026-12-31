"""Settings from PO_* environment variables. No secrets: market data is public."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from .domain.tradfi import DEFAULT_INSTRUMENTS


class Environment(StrEnum):
    DEVELOPMENT = "DEVELOPMENT"
    STAGING = "STAGING"
    PRODUCTION = "PRODUCTION"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PO_", extra="forbid")

    # No default: a service that is not told where it runs must not pass for DEVELOPMENT (contract §5.1, XD-02).
    environment: Environment
    host: str = "127.0.0.1"
    port: int = 8100
    candle_db_path: Path = Path("candles.sqlite3")
    # Workload certificate, key and the CA that issues caller certificates (mTLS, P5/P9).
    tls_cert_path: Path | None = None
    tls_key_path: Path | None = None
    client_ca_path: Path | None = None
    # The SPIFFE trust domain of this deployment's workload certificates. Each deployment has its own, so a certificate
    # from another one is refused. Who may call is fixed in presentation/callers.py.
    trust_domain: str | None = Field(default=None, pattern=r"^[a-z0-9][a-z0-9._-]*$")
    enable_coinbase: bool = True
    enable_deribit: bool = True
    enable_okx: bool = True
    # Invented prices under the `synthetic-house` policy, for work without a network. DEVELOPMENT only.
    enable_synthetic: bool = False
    # Yahoo trad-fi series (H2). Not a licensed feed: demonstration use only (contract §5).
    enable_yahoo: bool = True
    # Allowlist of Yahoo symbols and their currency, a Reference Data stand-in. JSON, e.g. {"IBIT": "USD"}.
    tradfi_instruments: dict[str, str] = Field(default_factory=lambda: dict(DEFAULT_INSTRUMENTS))
    # Asset catalogue and price policies; unset = the reviewed file shipped with the service. DEVELOPMENT only.
    market_data_config_path: Path | None = None
    # How often history is refreshed, just after a UTC boundary. A divisor of 60, so every hourly close is met.
    refresh_minutes: int = Field(default=60, ge=1, le=60)

    @field_validator("refresh_minutes")
    @classmethod
    def _divides_the_hour(cls, value: int) -> int:
        if 60 % value:
            raise ValueError("PO_REFRESH_MINUTES must divide 60")
        return value

    @model_validator(mode="after")
    def _safe_outside_development(self) -> Settings:
        external = {
            "PO_ENABLE_COINBASE": self.enable_coinbase,
            "PO_ENABLE_DERIBIT": self.enable_deribit,
            "PO_ENABLE_OKX": self.enable_okx,
            "PO_ENABLE_YAHOO": self.enable_yahoo,
        }
        switched_on = ", ".join(name for name, enabled in external.items() if enabled)
        if self.environment is not Environment.DEVELOPMENT and switched_on:
            # No setting lifts this: provider licences come first (contract §5.1, XD-01, XD-03).
            raise ValueError(f"External market data is blocked outside DEVELOPMENT; switch off {switched_on}")
        if self.environment is not Environment.DEVELOPMENT and not (
            self.tls_cert_path and self.tls_key_path and self.client_ca_path
        ):
            raise ValueError("Outside DEVELOPMENT the oracle serves only over mTLS: set the cert, key and client CA")
        if self.environment is not Environment.DEVELOPMENT and self.enable_synthetic:
            raise ValueError("Synthetic prices are for DEVELOPMENT only")
        if self.environment is not Environment.DEVELOPMENT and self.market_data_config_path is not None:
            # Changing a price policy takes two people; until Reference Data exists that is the reviewed file (§3).
            raise ValueError("Outside DEVELOPMENT only the asset and policy file shipped with the service is used")
        return self

    @model_validator(mode="after")
    def _callers_are_known(self) -> Settings:
        if self.client_ca_path and self.trust_domain is None:
            raise ValueError("mTLS needs PO_TRUST_DOMAIN: a certificate from the CA does not say who may call")
        if (self.client_ca_path or self.trust_domain) and not (
            self.client_ca_path and self.tls_cert_path and self.tls_key_path
        ):
            # Otherwise the service would start on plain HTTP, with no caller check, for someone who asked for one.
            raise ValueError("mTLS needs all of the certificate, the key and the client CA")
        return self
