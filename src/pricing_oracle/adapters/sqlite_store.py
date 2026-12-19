"""Append-only SQLite candle store (Dev). Triggers refuse UPDATE and DELETE on candles."""

from __future__ import annotations

import asyncio
import sqlite3
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path as FsPath

from ..domain.candles import Candle, GapReason, Interval, MissingBar
from ..domain.prices import Asset, Source
from ..domain.tradfi import TradFiCandle

_SCHEMA = """
CREATE TABLE IF NOT EXISTS candles (
    asset TEXT NOT NULL, interval TEXT NOT NULL, period_start TEXT NOT NULL, version INTEGER NOT NULL,
    open TEXT, high TEXT, low TEXT, close TEXT, volume TEXT, source TEXT,
    backfilled INTEGER NOT NULL, gap_reason TEXT, stored_at TEXT NOT NULL,
    PRIMARY KEY (asset, interval, period_start, version)
);
CREATE TRIGGER IF NOT EXISTS candles_no_update BEFORE UPDATE ON candles
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TRIGGER IF NOT EXISTS candles_no_delete BEFORE DELETE ON candles
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TABLE IF NOT EXISTS tradfi_candles (
    instrument TEXT NOT NULL, session TEXT NOT NULL, version INTEGER NOT NULL,
    open TEXT, high TEXT, low TEXT, close TEXT, volume TEXT, source TEXT, gap_reason TEXT, stored_at TEXT NOT NULL,
    PRIMARY KEY (instrument, session, version)
);
CREATE TRIGGER IF NOT EXISTS tradfi_no_update BEFORE UPDATE ON tradfi_candles
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TRIGGER IF NOT EXISTS tradfi_no_delete BEFORE DELETE ON tradfi_candles
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TABLE IF NOT EXISTS missing_bars (
    asset TEXT NOT NULL, interval TEXT NOT NULL, period_start TEXT NOT NULL, first_seen TEXT NOT NULL,
    PRIMARY KEY (asset, interval, period_start)
);
"""


def _dec(value: str | None) -> Decimal | None:
    return None if value is None else Decimal(value)


def _txt(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def _row_to_candle(row: tuple[object, ...]) -> Candle:
    asset, interval, period_start, version, o, h, low, c, v, source, backfilled, gap_reason = row
    return Candle(
        asset=Asset(str(asset)),
        interval=Interval(str(interval)),
        period_start=datetime.fromisoformat(str(period_start)),
        open=_dec(o if o is None else str(o)),
        high=_dec(h if h is None else str(h)),
        low=_dec(low if low is None else str(low)),
        close=_dec(c if c is None else str(c)),
        volume=_dec(v if v is None else str(v)),
        source=None if source is None else Source(str(source)),
        backfilled=bool(backfilled),
        gap_reason=None if gap_reason is None else GapReason(str(gap_reason)),
        version=int(str(version)),
    )


_COLUMNS = "asset, interval, period_start, version, open, high, low, close, volume, source, backfilled, gap_reason"


class SqliteCandleStore:
    def __init__(self, path: FsPath | str) -> None:
        self._conn = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._conn.executescript(_SCHEMA)
        self._lock = asyncio.Lock()

    def close(self) -> None:
        self._conn.close()

    async def put(self, candle: Candle) -> Candle | None:
        async with self._lock:
            return await asyncio.to_thread(self._put, candle)

    def _put(self, candle: Candle) -> Candle | None:
        key = (candle.asset.value, candle.interval.value, candle.period_start.isoformat())
        row = self._conn.execute(
            f"SELECT {_COLUMNS} FROM candles WHERE asset=? AND interval=? AND period_start=? "  # noqa: S608
            "ORDER BY version DESC LIMIT 1",
            key,
        ).fetchone()
        current = _row_to_candle(row) if row else None
        if current is not None:
            if current.same_bar(candle):
                return None
            # A gap never replaces a priced bar; a backfill never replaces the primary's bar.
            if candle.is_gap and not current.is_gap:
                return None
            if candle.backfilled and not current.backfilled and not current.is_gap:
                return None
        version = 1 if current is None else current.version + 1
        self._conn.execute(
            "INSERT INTO candles VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                *key,
                version,
                _txt(candle.open),
                _txt(candle.high),
                _txt(candle.low),
                _txt(candle.close),
                _txt(candle.volume),
                None if candle.source is None else candle.source.value,
                int(candle.backfilled),
                None if candle.gap_reason is None else candle.gap_reason.value,
                datetime.now(UTC).isoformat(),
            ),
        )
        return Candle(**{**candle.__dict__, "version": version})

    async def latest(self, asset: Asset, interval: Interval, start: datetime, end: datetime) -> list[Candle]:
        def query() -> list[Candle]:
            rows = self._conn.execute(
                f"SELECT {_COLUMNS} FROM candles c WHERE asset=? AND interval=? AND period_start>=? "  # noqa: S608
                "AND period_start<? AND version=(SELECT MAX(version) FROM candles d WHERE d.asset=c.asset "
                "AND d.interval=c.interval AND d.period_start=c.period_start) ORDER BY period_start",
                (asset.value, interval.value, start.isoformat(), end.isoformat()),
            ).fetchall()
            return [_row_to_candle(r) for r in rows]

        async with self._lock:
            return await asyncio.to_thread(query)

    async def last_period_start(self, asset: Asset, interval: Interval) -> datetime | None:
        async with self._lock:
            row = self._conn.execute(
                "SELECT MAX(period_start) FROM candles WHERE asset=? AND interval=? AND gap_reason IS NULL",
                (asset.value, interval.value),
            ).fetchone()
        return None if row is None or row[0] is None else datetime.fromisoformat(row[0])

    async def versions(self, asset: Asset, interval: Interval, period_start: datetime) -> list[Candle]:
        async with self._lock:
            rows = self._conn.execute(
                f"SELECT {_COLUMNS} FROM candles WHERE asset=? AND interval=? AND period_start=? "  # noqa: S608
                "ORDER BY version",
                (asset.value, interval.value, period_start.isoformat()),
            ).fetchall()
        return [_row_to_candle(r) for r in rows]

    async def add_missing(self, bar: MissingBar) -> None:
        async with self._lock:
            self._conn.execute(
                "INSERT OR IGNORE INTO missing_bars VALUES (?, ?, ?, ?)",
                (bar.asset.value, bar.interval.value, bar.period_start.isoformat(), bar.first_seen.isoformat()),
            )

    async def missing(self, asset: Asset, interval: Interval) -> list[MissingBar]:
        async with self._lock:
            rows = self._conn.execute(
                "SELECT period_start, first_seen FROM missing_bars WHERE asset=? AND interval=? ORDER BY period_start",
                (asset.value, interval.value),
            ).fetchall()
        return [MissingBar(asset, interval, datetime.fromisoformat(p), datetime.fromisoformat(f)) for p, f in rows]

    async def resolve_missing(self, bar: MissingBar) -> None:
        async with self._lock:
            self._conn.execute(
                "DELETE FROM missing_bars WHERE asset=? AND interval=? AND period_start=?",
                (bar.asset.value, bar.interval.value, bar.period_start.isoformat()),
            )

    # Trad-fi daily candles (H2), keyed by instrument and session date.

    async def put_tradfi(self, candle: TradFiCandle) -> TradFiCandle | None:
        async with self._lock:
            return await asyncio.to_thread(self._put_tradfi, candle)

    def _put_tradfi(self, candle: TradFiCandle) -> TradFiCandle | None:
        key = (candle.instrument, candle.session.isoformat())
        row = self._conn.execute(
            f"SELECT {_TRADFI_COLUMNS} FROM tradfi_candles WHERE instrument=? AND session=? "  # noqa: S608
            "ORDER BY version DESC LIMIT 1",
            key,
        ).fetchone()
        current = None if row is None else _row_to_tradfi(row)
        if current is not None and current.same_bar(candle):
            return None
        stored = TradFiCandle(
            candle.instrument,
            candle.session,
            candle.open,
            candle.high,
            candle.low,
            candle.close,
            candle.volume,
            candle.source,
            candle.gap_reason,
            version=1 if current is None else current.version + 1,
        )
        self._conn.execute(
            "INSERT INTO tradfi_candles VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (
                *key,
                stored.version,
                _txt(stored.open),
                _txt(stored.high),
                _txt(stored.low),
                _txt(stored.close),
                _txt(stored.volume),
                None if stored.source is None else stored.source.value,
                None if stored.gap_reason is None else stored.gap_reason.value,
                datetime.now(UTC).isoformat(),
            ),
        )
        return stored

    async def latest_tradfi(self, instrument: str, first: date, last: date) -> list[TradFiCandle]:
        async with self._lock:
            return await asyncio.to_thread(self._latest_tradfi, instrument, first, last)

    def _latest_tradfi(self, instrument: str, first: date, last: date) -> list[TradFiCandle]:
        rows = self._conn.execute(
            f"SELECT {_TRADFI_COLUMNS} FROM tradfi_candles t WHERE instrument=? AND session BETWEEN ? AND ? "  # noqa: S608
            "AND version = (SELECT MAX(version) FROM tradfi_candles u "
            "WHERE u.instrument = t.instrument AND u.session = t.session) ORDER BY session",
            (instrument, first.isoformat(), last.isoformat()),
        ).fetchall()
        return [_row_to_tradfi(r) for r in rows]

    async def last_tradfi_session(self, instrument: str) -> date | None:
        async with self._lock:
            return await asyncio.to_thread(self._last_tradfi_session, instrument)

    def _last_tradfi_session(self, instrument: str) -> date | None:
        row = self._conn.execute(
            "SELECT MAX(session) FROM tradfi_candles WHERE instrument=? AND gap_reason IS NULL", (instrument,)
        ).fetchone()
        return None if row is None or row[0] is None else date.fromisoformat(str(row[0]))


_TRADFI_COLUMNS = "instrument, session, version, open, high, low, close, volume, source, gap_reason"


def _row_to_tradfi(row: tuple[object, ...]) -> TradFiCandle:
    instrument, session, version, o, h, low, c, v, source, gap_reason = row
    return TradFiCandle(
        instrument=str(instrument),
        session=date.fromisoformat(str(session)),
        open=_dec(o if o is None else str(o)),
        high=_dec(h if h is None else str(h)),
        low=_dec(low if low is None else str(low)),
        close=_dec(c if c is None else str(c)),
        volume=_dec(v if v is None else str(v)),
        source=None if source is None else Source(str(source)),
        gap_reason=None if gap_reason is None else GapReason(str(gap_reason)),
        version=int(str(version)),
    )
