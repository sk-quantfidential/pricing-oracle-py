"""Historic path: ingest, missing-bar repair, backfill, supersede, gaps, store immutability (contract §3.1)."""

from __future__ import annotations

import sqlite3

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.historic_path import HistoricService, RangeTooLong, SourceUnavailable
from pricing_oracle.domain.candles import Candle, GapReason, Interval
from pricing_oracle.domain.prices import Asset, Source, SourceHierarchy

from ..conftest import HOUR, T0, FakeCandleFeed, FakeClock, bar


def service(store: SqliteCandleStore, clock: FakeClock, *feeds: FakeCandleFeed) -> HistoricService:
    return HistoricService({f.source: f for f in feeds}, store, SourceHierarchy(), clock)


START = T0 - 6 * HOUR


class TestIngest:
    async def test_stores_primary_bars_and_records_missing(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase = FakeCandleFeed(Source.COINBASE)
        coinbase.hold(START, START + HOUR, START + 3 * HOUR)
        svc = service(store, clock, coinbase)
        assert await svc.ingest(Asset.BTC, Interval.HOUR, START, START + 4 * HOUR) == 3
        assert [m.period_start for m in await store.missing(Asset.BTC, Interval.HOUR)] == [START + 2 * HOUR]

    async def test_primary_failure_is_source_unavailable(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, FakeCandleFeed(Source.COINBASE, fail=True))
        with pytest.raises(SourceUnavailable):
            await svc.ingest(Asset.BTC, Interval.HOUR, START, T0)

    async def test_catch_up_starts_after_the_last_bar(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase = FakeCandleFeed(Source.COINBASE)
        coinbase.hold(*(START + i * HOUR for i in range(6)))
        svc = service(store, clock, coinbase)
        assert await svc.catch_up(Asset.BTC, Interval.HOUR, START) == 6
        clock.advance(hours=1)
        coinbase.hold(T0)
        assert await svc.catch_up(Asset.BTC, Interval.HOUR, START) == 1


class TestRepair:
    async def test_retries_primary_within_the_window(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase, deribit = FakeCandleFeed(Source.COINBASE), FakeCandleFeed(Source.DERIBIT)
        deribit.hold(START)
        svc = service(store, clock, coinbase, deribit)
        await svc.ingest(Asset.BTC, Interval.HOUR, START, START + HOUR)
        report = await svc.repair(Asset.BTC, Interval.HOUR)
        assert (report.from_primary, report.backfilled, report.gaps) == (0, 0, 0)
        coinbase.hold(START)
        assert (await svc.repair(Asset.BTC, Interval.HOUR)).from_primary == 1
        assert await store.missing(Asset.BTC, Interval.HOUR) == []
        [stored] = await store.latest(Asset.BTC, Interval.HOUR, START, T0)
        assert stored.source is Source.COINBASE and not stored.backfilled

    async def test_act_mdp_15_backfills_from_next_source_after_the_window(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase, deribit = FakeCandleFeed(Source.COINBASE), FakeCandleFeed(Source.DERIBIT)
        deribit.hold(START, close="101")
        svc = service(store, clock, coinbase, deribit)
        await svc.ingest(Asset.BTC, Interval.HOUR, START, START + HOUR)
        clock.advance(days=7)
        report = await svc.repair(Asset.BTC, Interval.HOUR)
        assert report.backfilled == 1
        [stored] = await store.latest(Asset.BTC, Interval.HOUR, START, START + HOUR)
        assert (stored.source, stored.backfilled, stored.is_gap) == (Source.DERIBIT, True, False)
        assert await store.missing(Asset.BTC, Interval.HOUR) == []

    async def test_act_mdp_15_no_source_gives_a_gap(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, FakeCandleFeed(Source.COINBASE), FakeCandleFeed(Source.DERIBIT))
        await svc.ingest(Asset.BTC, Interval.HOUR, START, START + HOUR)
        clock.advance(days=8)
        assert (await svc.repair(Asset.BTC, Interval.HOUR)).gaps == 1
        [stored] = await store.latest(Asset.BTC, Interval.HOUR, START, START + HOUR)
        assert stored.is_gap and stored.gap_reason is GapReason.NO_SOURCE and stored.close is None

    async def test_act_mdp_16_late_primary_supersedes_a_backfill(
        self, store: SqliteCandleStore, clock: FakeClock
    ) -> None:
        coinbase, deribit = FakeCandleFeed(Source.COINBASE), FakeCandleFeed(Source.DERIBIT)
        deribit.hold(START, close="101")
        svc = service(store, clock, coinbase, deribit)
        await svc.ingest(Asset.BTC, Interval.HOUR, START, START + HOUR)
        await svc.repair(Asset.BTC, Interval.HOUR, urgent_range=(START, T0))
        coinbase.hold(START, close="100")
        await svc.repair(Asset.BTC, Interval.HOUR)
        versions = await store.versions(Asset.BTC, Interval.HOUR, START)
        assert [(v.version, v.source, v.backfilled) for v in versions] == [
            (1, Source.DERIBIT, True),
            (2, Source.COINBASE, False),
        ]

    async def test_a_query_repairs_its_range_at_once(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase, okx = FakeCandleFeed(Source.COINBASE), FakeCandleFeed(Source.OKX)
        coinbase.hold(*(START + i * HOUR for i in range(6) if i != 2))
        okx.hold(START + 2 * HOUR)
        svc = service(store, clock, coinbase, okx)
        await svc.ingest(Asset.BTC, Interval.HOUR, START, T0)
        series = await svc.series(Asset.BTC, Interval.HOUR, START, T0)
        assert [(c.source, c.backfilled) for c in series.candles][2] == (Source.OKX, True)
        assert len(series.candles) == 6 and not series.stale
        # Still recorded: the primary may yet deliver within the window.
        assert len(await store.missing(Asset.BTC, Interval.HOUR)) == 1


class TestSeries:
    async def test_stale_when_the_last_bar_is_old(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        coinbase = FakeCandleFeed(Source.COINBASE)
        coinbase.hold(START)
        svc = service(store, clock, coinbase)
        await svc.ingest(Asset.BTC, Interval.HOUR, START, START + HOUR)
        assert (await svc.series(Asset.BTC, Interval.HOUR, START)).stale

    async def test_range_limits(self, store: SqliteCandleStore, clock: FakeClock) -> None:
        svc = service(store, clock, FakeCandleFeed(Source.COINBASE))
        with pytest.raises(RangeTooLong):
            await svc.series(Asset.BTC, Interval.HOUR, T0 - 2001 * HOUR, T0)
        with pytest.raises(ValueError):
            await svc.series(Asset.BTC, Interval.HOUR, T0, T0 - HOUR)


class TestStore:
    async def test_identical_bar_is_not_a_new_version(self, store: SqliteCandleStore) -> None:
        assert await store.put(bar(START))
        assert await store.put(bar(START)) is None

    async def test_gap_and_backfill_never_replace_a_primary_bar(self, store: SqliteCandleStore) -> None:
        await store.put(bar(START))
        assert await store.put(Candle.gap(Asset.BTC, Interval.HOUR, START, GapReason.NO_SOURCE)) is None
        assert await store.put(Candle(**{**bar(START, Source.OKX, "99").__dict__, "backfilled": True})) is None

    async def test_rows_cannot_be_updated_or_deleted(self, store: SqliteCandleStore) -> None:
        await store.put(bar(START))
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            store._conn.execute("UPDATE candles SET close='1'")
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            store._conn.execute("DELETE FROM candles")

    def test_candle_guards(self) -> None:
        with pytest.raises(ValueError):
            Candle(
                Asset.BTC,
                Interval.HOUR,
                START,
                None,
                None,
                None,
                None,
                None,
                None,
                backfilled=True,
                gap_reason=GapReason.NO_SOURCE,
            )
        with pytest.raises(ValueError):
            Candle(Asset.BTC, Interval.HOUR, START, *(None,) * 4, None, Source.COINBASE)
