"""Settings from PO_* environment variables. No secrets: market data is public."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path

from pydantic import model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Environment(StrEnum):
    DEVELOPMENT = "DEVELOPMENT"
    STAGING = "STAGING"
    PRODUCTION = "PRODUCTION"


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PO_", extra="forbid")

    environment: Environment = Environment.DEVELOPMENT
    host: str = "127.0.0.1"
    port: int = 8100
    candle_db_path: Path = Path("candles.sqlite3")
    # Workload certificate, key and the CA that issues caller certificates (mTLS, P5/P9).
    tls_cert_path: Path | None = None
    tls_key_path: Path | None = None
    client_ca_path: Path | None = None
    enable_coinbase: bool = True
    enable_deribit: bool = True
    enable_okx: bool = True
    ingest_interval_seconds: int = 3600

    @model_validator(mode="after")
    def _mtls_outside_development(self) -> Settings:
        if self.environment is not Environment.DEVELOPMENT and not (
            self.tls_cert_path and self.tls_key_path and self.client_ca_path
        ):
            raise ValueError("Outside DEVELOPMENT the oracle serves only over mTLS: set the cert, key and client CA")
        return self
