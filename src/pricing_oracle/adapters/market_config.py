"""Reads the asset catalogue and price policies from their JSON file (Reference Data stand-in)."""

from __future__ import annotations

from importlib.resources import files
from pathlib import Path

from ..domain.catalogue import MarketConfig


def load_market_config(path: Path | None = None) -> MarketConfig:
    """The file at `path`, or the reviewed one shipped with the service."""
    text = (
        path.read_text(encoding="utf-8")
        if path is not None
        else files("pricing_oracle").joinpath("market_data.json").read_text(encoding="utf-8")
    )
    return MarketConfig.model_validate_json(text)
