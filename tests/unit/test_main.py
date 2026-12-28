"""The wiring that no other test goes through."""

from __future__ import annotations

import asyncio
from pathlib import Path

from fastapi.testclient import TestClient

from pricing_oracle.config import Settings
from pricing_oracle.domain.candles import BarChanged, ChangeReason, Interval
from pricing_oracle.domain.prices import Source
from pricing_oracle.main import build
from pricing_oracle.presentation.app import create_app

from ..conftest import HOUR, T0, quote


async def test_a_change_of_bars_reaches_the_subscribers(tmp_path: Path) -> None:
    container = build(Settings(candle_db_path=tmp_path / "candles.sqlite3"))
    feed = container.publisher.subscribe()
    waiting = asyncio.ensure_future(anext(feed))
    await asyncio.sleep(0)
    change = BarChanged("BTC", "house", Interval.HOUR, T0, 1, T0 + HOUR, ChangeReason.CLOSED)
    assert container.historic.on_change is not None
    container.historic.on_change(change)
    assert await asyncio.wait_for(waiting, 1) == change
    await feed.aclose()


def test_synthetic_prices_are_off_unless_asked_for(tmp_path: Path) -> None:
    quiet = build(Settings(candle_db_path=tmp_path / "a.sqlite3"))
    assert Source.SYNTHETIC not in quiet.historic.feeds and quiet.config.policy_ids == ["house"]
    asked = build(Settings(candle_db_path=tmp_path / "b.sqlite3", enable_synthetic=True))
    assert Source.SYNTHETIC in asked.historic.feeds and "synthetic-house" in asked.config.policy_ids


def test_ready_does_not_count_invented_prices(tmp_path: Path) -> None:
    container = build(Settings(candle_db_path=tmp_path / "candles.sqlite3", enable_synthetic=True))
    container.publisher.receive(quote(Source.SYNTHETIC, at=container.clock.now()))
    [invented] = container.publisher.tick()
    assert (invented.policy, invented.stale) == ("synthetic-house", False)
    # Not entered as a context manager, so no feed starts.
    assert TestClient(create_app(container)).get("/ready").status_code == 503
