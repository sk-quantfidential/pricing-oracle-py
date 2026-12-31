"""H2 trad-fi series: NYSE calendar, closed sessions only, gaps for missing sessions, staleness (contract v0.2.1)."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest

from pricing_oracle.adapters.sqlite_store import SqliteCandleStore
from pricing_oracle.application.tradfi_path import TradFiService, UnknownInstrument
from pricing_oracle.domain.candles import GapReason
from pricing_oracle.domain.prices import Source
from pricing_oracle.domain.tradfi import NyseCalendar, TradFiCandle, nyse_holidays

from ..conftest import FakeClock

CAL = NyseCalendar()
# Thursday 17 December 2026, 17:00 New York: that day's session has closed.
AFTER_CLOSE = datetime(2026, 12, 17, 22, 0, tzinfo=UTC)
MON, TUE, WED, THU, FRI = (date(2026, 12, 14) + timedelta(days=i) for i in range(5))


def bar(day: date, close: str = "52.37", instrument: str = "IBIT") -> TradFiCandle:
    p = Decimal(close)
    return TradFiCandle(instrument, day, p, p, p, p, Decimal(1000), Source.YAHOO)


@dataclass
class FakeYahoo:
    bars: dict[date, TradFiCandle] = field(default_factory=dict)
    calls: list[tuple[str, date, date]] = field(default_factory=list)

    def hold(self, *days: date, close: str = "52.37", instrument: str = "IBIT") -> None:
        for d in days:
            self.bars[d] = bar(d, close, instrument)

    async def fetch(self, instrument: str, first: date, last: date) -> list[TradFiCandle]:
        self.calls.append((instrument, first, last))
        return [
            bar(d, str(b.close), instrument)
            for d, b in sorted(self.bars.items())
            if first <= d <= last + timedelta(days=1)
        ]


class TestNyseCalendar:
    def test_2026_holidays(self) -> None:
        assert nyse_holidays(2026) == {
            date(2026, 1, 1),
            date(2026, 1, 19),
            date(2026, 2, 16),
            date(2026, 4, 3),  # Good Friday (Easter is 5 April)
            date(2026, 5, 25),
            date(2026, 6, 19),
            date(2026, 7, 3),  # 4 July is a Saturday
            date(2026, 9, 7),
            date(2026, 11, 26),
            date(2026, 12, 25),
        }

    def test_saturday_new_year_is_not_moved_to_friday(self) -> None:
        assert date(2021, 12, 31) not in nyse_holidays(2021)
        assert CAL.is_session(date(2021, 12, 31))

    def test_sunday_holiday_moves_to_monday_and_juneteenth_starts_2022(self) -> None:
        assert date(2022, 6, 20) in nyse_holidays(2022)  # 19 June 2022 was a Sunday
        assert not any(d.month == 6 for d in nyse_holidays(2021))

    def test_last_closed_session(self) -> None:
        assert CAL.last_closed_session(AFTER_CLOSE) == THU
        assert CAL.last_closed_session(datetime(2026, 12, 17, 15, 0, tzinfo=UTC)) == WED  # 10:00 New York
        assert CAL.last_closed_session(datetime(2026, 12, 20, 12, 0, tzinfo=UTC)) == FRI  # Sunday


@pytest.fixture
def yahoo() -> FakeYahoo:
    return FakeYahoo()


@pytest.fixture
def service(yahoo: FakeYahoo, store: SqliteCandleStore) -> tuple[TradFiService, FakeClock]:
    clock = FakeClock(AFTER_CLOSE)
    return TradFiService(yahoo, store, clock, {"IBIT": "USD"}, history_start=MON), clock


class TestTradFiService:
    async def test_ingest_keeps_closed_sessions_only(
        self, service: tuple[TradFiService, FakeClock], yahoo: FakeYahoo, store: SqliteCandleStore
    ) -> None:
        svc, _ = service
        yahoo.hold(MON, TUE, WED, THU, FRI)  # Friday's bar is a session in progress (and in the future here)
        assert await svc.ingest("IBIT") == 4
        assert yahoo.calls == [("IBIT", MON, THU)]
        assert await store.last_tradfi_session("IBIT") == THU

    async def test_a_yield_can_be_zero_or_negative_but_a_price_cannot(
        self, yahoo: FakeYahoo, store: SqliteCandleStore
    ) -> None:
        svc = TradFiService(yahoo, store, FakeClock(AFTER_CLOSE), {"IBIT": "USD", "^IRX": "USD"}, history_start=MON)
        yahoo.hold(MON, close="0.003", instrument="^IRX")
        yahoo.hold(TUE, close="0", instrument="^IRX")
        yahoo.hold(WED, THU, close="-0.028", instrument="^IRX")
        assert await svc.ingest("^IRX") == 4
        series = await svc.series("^IRX", datetime(2026, 12, 14, tzinfo=UTC), None)
        assert [c.close for c in series.candles] == [Decimal(x) for x in ("0.003", "0", "-0.028", "-0.028")]
        with pytest.raises(ValueError):
            bar(TUE, "0")

    async def test_missing_session_is_a_gap_and_weekends_are_not_returned(
        self, service: tuple[TradFiService, FakeClock], yahoo: FakeYahoo
    ) -> None:
        svc, clock = service
        yahoo.hold(MON, WED, THU)
        await svc.ingest("IBIT")
        clock.current = datetime(2026, 12, 21, 12, 0, tzinfo=UTC)  # Monday morning: Friday is the last close
        yahoo.hold(FRI)
        await svc.ingest("IBIT")
        series = await svc.series("IBIT", datetime(2026, 12, 12, tzinfo=UTC), None)
        assert [c.session for c in series.candles] == [MON, TUE, WED, THU, FRI]  # no Saturday or Sunday
        gap = series.candles[1]
        assert gap.is_gap and gap.gap_reason is GapReason.NO_SOURCE and gap.close is None
        assert series.currency == "USD" and not series.stale
        assert series.latest_event_time == CAL.close(FRI)

    async def test_late_fill_is_a_new_version_on_refetch(
        self, service: tuple[TradFiService, FakeClock], yahoo: FakeYahoo, store: SqliteCandleStore
    ) -> None:
        svc, _ = service
        yahoo.hold(MON, TUE, WED, THU)
        await svc.ingest("IBIT")
        yahoo.hold(TUE, close="52.50")  # Yahoo corrected a bar
        assert await svc.ingest("IBIT") == 1
        [latest] = await store.latest_tradfi("IBIT", TUE, TUE)
        assert latest.close == Decimal("52.50") and latest.version == 2

    async def test_stale_once_the_next_session_closed_a_day_ago(
        self, service: tuple[TradFiService, FakeClock], yahoo: FakeYahoo
    ) -> None:
        svc, clock = service
        yahoo.hold(MON, TUE, WED)
        await svc.ingest("IBIT")
        assert not (await svc.series("IBIT", datetime(2026, 12, 14, tzinfo=UTC), None)).stale
        clock.current = CAL.close(THU) + timedelta(days=1)
        assert (await svc.series("IBIT", datetime(2026, 12, 14, tzinfo=UTC), None)).stale

    async def test_no_candles_at_all_is_stale(self, service: tuple[TradFiService, FakeClock]) -> None:
        svc, _ = service
        series = await svc.series("IBIT", datetime(2026, 12, 14, tzinfo=UTC), None)
        assert series.stale and all(c.is_gap for c in series.candles) and series.latest_event_time is None

    async def test_unknown_instrument_is_refused(self, service: tuple[TradFiService, FakeClock]) -> None:
        svc, _ = service
        with pytest.raises(UnknownInstrument):
            await svc.series("AAPL", datetime(2026, 12, 14, tzinfo=UTC), None)
        with pytest.raises(UnknownInstrument):
            await svc.ingest("AAPL")


async def test_tradfi_store_is_append_only(store: SqliteCandleStore) -> None:
    import sqlite3

    await store.put_tradfi(bar(MON))
    assert await store.put_tradfi(bar(MON)) is None  # same bar, no new version
    with pytest.raises(sqlite3.DatabaseError, match="append-only"):
        store._conn.execute("UPDATE tradfi_candles SET close='1'")
    with pytest.raises(sqlite3.DatabaseError, match="append-only"):
        store._conn.execute("DELETE FROM tradfi_candles")
