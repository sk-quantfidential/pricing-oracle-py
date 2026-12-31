"""Append-only SQLite candle store (Dev). Triggers refuse UPDATE and DELETE on candles.

The `candles` table of v0.1 is no longer read: it did not keep each provider's own bars. History is loaded again.
"""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path as FsPath
from typing import Any

from ..application.ports import Around, FirstDate, LoadState
from ..domain.calculated import SeriesRef
from ..domain.candles import Candle, GapReason, Interval, MissingBar, SeriesKey
from ..domain.prices import Asset, Source
from ..domain.tradfi import TradFiCandle

_SCHEMA = """
CREATE TABLE IF NOT EXISTS provider_bars (
    provider TEXT NOT NULL, asset TEXT NOT NULL, instrument TEXT NOT NULL, interval TEXT NOT NULL,
    period_start TEXT NOT NULL, version INTEGER NOT NULL,
    open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL, volume TEXT,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (provider, instrument, interval, period_start, version)
);
CREATE TRIGGER IF NOT EXISTS provider_bars_no_update BEFORE UPDATE ON provider_bars
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TRIGGER IF NOT EXISTS provider_bars_no_delete BEFORE DELETE ON provider_bars
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TABLE IF NOT EXISTS curated_bars (
    policy TEXT NOT NULL, asset TEXT NOT NULL, interval TEXT NOT NULL, period_start TEXT NOT NULL,
    version INTEGER NOT NULL, open TEXT, high TEXT, low TEXT, close TEXT, volume TEXT, source TEXT,
    backfilled INTEGER NOT NULL, corrected INTEGER NOT NULL, gap_reason TEXT, recorded_at TEXT NOT NULL,
    PRIMARY KEY (policy, asset, interval, period_start, version)
);
CREATE TRIGGER IF NOT EXISTS curated_bars_no_update BEFORE UPDATE ON curated_bars
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TRIGGER IF NOT EXISTS curated_bars_no_delete BEFORE DELETE ON curated_bars
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TABLE IF NOT EXISTS calculated_candle_data (
    series TEXT NOT NULL, asset TEXT NOT NULL, interval TEXT NOT NULL, period_start TEXT NOT NULL,
    version INTEGER NOT NULL, algorithm TEXT NOT NULL, based_on TEXT NOT NULL,
    open TEXT NOT NULL, high TEXT NOT NULL, low TEXT NOT NULL, close TEXT NOT NULL, volume TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (series, asset, interval, period_start, version)
);
CREATE TRIGGER IF NOT EXISTS calculated_no_update BEFORE UPDATE ON calculated_candle_data
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TRIGGER IF NOT EXISTS calculated_no_delete BEFORE DELETE ON calculated_candle_data
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TABLE IF NOT EXISTS load_state (
    provider TEXT NOT NULL, instrument TEXT NOT NULL, interval TEXT NOT NULL,
    loaded_to TEXT NOT NULL, complete INTEGER NOT NULL,
    PRIMARY KEY (provider, instrument, interval)
);
CREATE TABLE IF NOT EXISTS load_extent (
    provider TEXT NOT NULL, instrument TEXT NOT NULL, interval TEXT NOT NULL,
    loaded_from TEXT NOT NULL, gaps_checked TEXT,
    PRIMARY KEY (provider, instrument, interval)
);
CREATE TABLE IF NOT EXISTS first_dates (
    provider TEXT NOT NULL, instrument TEXT NOT NULL, day TEXT NOT NULL, found_at TEXT NOT NULL,
    PRIMARY KEY (provider, instrument)
);
CREATE TABLE IF NOT EXISTS missing_provider_bars (
    provider TEXT NOT NULL, instrument TEXT NOT NULL, interval TEXT NOT NULL, period_start TEXT NOT NULL,
    first_seen TEXT NOT NULL,
    PRIMARY KEY (provider, instrument, interval, period_start)
);
CREATE TABLE IF NOT EXISTS tradfi_candles (
    instrument TEXT NOT NULL, session TEXT NOT NULL, version INTEGER NOT NULL,
    open TEXT, high TEXT, low TEXT, close TEXT, volume TEXT, source TEXT, gap_reason TEXT, stored_at TEXT NOT NULL,
    PRIMARY KEY (instrument, session, version)
);
CREATE TRIGGER IF NOT EXISTS tradfi_no_update BEFORE UPDATE ON tradfi_candles
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
CREATE TRIGGER IF NOT EXISTS tradfi_no_delete BEFORE DELETE ON tradfi_candles
BEGIN SELECT RAISE(ABORT, 'candles are append-only'); END;
"""


def _dec(value: str | None) -> Decimal | None:
    return None if value is None else Decimal(value)


def _txt(value: Decimal | None) -> str | None:
    return None if value is None else str(value)


def _stamp(moment: datetime) -> str:
    """Fixed width, so recorded times compare as text."""
    return moment.astimezone(UTC).isoformat(timespec="microseconds")


def _period(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat()


type _Row = tuple[Any, ...]

_LATEST_PROVIDER = """
SELECT period_start, version, open, high, low, close, volume, recorded_at FROM provider_bars b
WHERE provider=:provider AND instrument=:instrument AND interval=:interval
AND period_start>=:start AND period_start<:end
AND version=(SELECT MAX(version) FROM provider_bars v WHERE v.provider=b.provider AND v.instrument=b.instrument
AND v.interval=b.interval AND v.period_start=b.period_start AND v.recorded_at<=:known_at)
ORDER BY period_start
"""
_LATEST_CURATED = """
SELECT period_start, version, open, high, low, close, volume, source, backfilled, corrected, gap_reason, recorded_at
FROM curated_bars b WHERE policy=:policy AND asset=:asset AND interval=:interval
AND period_start>=:start AND period_start<:end
AND version=(SELECT MAX(version) FROM curated_bars v WHERE v.policy=b.policy AND v.asset=b.asset
AND v.interval=b.interval AND v.period_start=b.period_start AND v.recorded_at<=:known_at)
ORDER BY period_start
"""
_LATEST_CALCULATED = """
SELECT period_start, version, open, high, low, close, volume, algorithm, based_on, recorded_at
FROM calculated_candle_data b WHERE series=:series AND asset=:asset AND interval=:interval
AND period_start>=:start AND period_start<:end
AND version=(SELECT MAX(version) FROM calculated_candle_data v WHERE v.series=b.series AND v.asset=b.asset
AND v.interval=b.interval AND v.period_start=b.period_start AND v.recorded_at<=:known_at)
ORDER BY period_start
"""
_EVER = "9999"


def _ids(key: SeriesKey) -> tuple[str, str, str]:
    return key.provider.value, key.instrument, key.interval.value


def _after(candles: Sequence[Candle]) -> datetime:
    return max(c.period_end for c in candles)


class SqliteCandleStore:
    def __init__(self, path: FsPath | str) -> None:
        self._conn = sqlite3.connect(str(path), check_same_thread=False, isolation_level=None)
        self._conn.executescript(_SCHEMA)
        self._lock = asyncio.Lock()

    def holds_prices(self) -> bool:
        """Whether any candle was ever stored, from any source."""
        tables = ("provider_bars", "curated_bars", "calculated_candle_data", "tradfi_candles")
        return any(self._conn.execute(f"SELECT 1 FROM {t} LIMIT 1").fetchone() for t in tables)  # noqa: S608

    def close(self) -> None:
        self._conn.close()

    async def _run[T](self, work: Callable[[], T]) -> T:
        async with self._lock:
            return await asyncio.to_thread(work)

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._conn.execute("ROLLBACK")
            raise
        self._conn.execute("COMMIT")

    # Provider bars, as received.

    async def put_provider(self, key: SeriesKey, candles: Sequence[Candle], recorded_at: datetime) -> int:
        def work() -> int:
            if not candles:
                return 0
            current = self._provider(key, min(c.period_start for c in candles), _after(candles), None)
            by_start = {c.period_start: c for c in current}
            stored = 0
            with self._transaction():
                for c in candles:
                    old = by_start.get(c.period_start)
                    if old is not None and old.same_bar(c):
                        continue
                    self._conn.execute(
                        "INSERT INTO provider_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            key.provider.value,
                            key.asset,
                            key.instrument,
                            key.interval.value,
                            _period(c.period_start),
                            1 if old is None else old.version + 1,
                            _txt(c.open),
                            _txt(c.high),
                            _txt(c.low),
                            _txt(c.close),
                            _txt(c.volume),
                            _stamp(recorded_at),
                        ),
                    )
                    stored += 1
            return stored

        return await self._run(work)

    async def provider_bars(
        self, key: SeriesKey, start: datetime, end: datetime, known_at: datetime | None = None
    ) -> list[Candle]:
        return await self._run(lambda: self._provider(key, start, end, known_at))

    def _provider(self, key: SeriesKey, start: datetime, end: datetime, known_at: datetime | None) -> list[Candle]:
        rows = self._conn.execute(
            _LATEST_PROVIDER,
            {
                "provider": key.provider.value,
                "instrument": key.instrument,
                "interval": key.interval.value,
                "start": _period(start),
                "end": _period(end),
                "known_at": _EVER if known_at is None else _stamp(known_at),
            },
        ).fetchall()
        return [
            Candle(
                asset=key.asset,
                interval=key.interval,
                period_start=datetime.fromisoformat(start_),
                open=_dec(o),
                high=_dec(h),
                low=_dec(low),
                close=_dec(c),
                volume=_dec(v),
                source=key.provider,
                version=version,
                recorded_at=datetime.fromisoformat(recorded),
            )
            for start_, version, o, h, low, c, v, recorded in rows
        ]

    async def first_provider_bar(self, key: SeriesKey) -> datetime | None:
        def work() -> datetime | None:
            row: _Row = self._conn.execute(
                "SELECT MIN(period_start) FROM provider_bars WHERE provider=? AND instrument=? AND interval=?",
                _ids(key),
            ).fetchone()
            return None if row[0] is None else datetime.fromisoformat(row[0])

        return await self._run(work)

    async def provider_around(self, key: SeriesKey, start: datetime, end: datetime) -> Around:
        return await self._around(
            "provider_bars WHERE provider=? AND instrument=? AND interval=?", _ids(key), start, end
        )

    async def curated_around(
        self, policy: str, asset: Asset, interval: Interval, start: datetime, end: datetime
    ) -> Around:
        return await self._around(
            "curated_bars WHERE policy=? AND asset=? AND interval=? AND gap_reason IS NULL",
            (policy, asset, interval.value),
            start,
            end,
        )

    async def _around(self, rows: str, ids: tuple[str, str, str], start: datetime, end: datetime) -> Around:
        def one(pick: str, side: str, moment: datetime) -> datetime | None:
            row: _Row = self._conn.execute(
                f"SELECT {pick}(period_start) FROM {rows} AND period_start{side}?",  # noqa: S608
                (*ids, _period(moment)),
            ).fetchone()
            return None if row[0] is None else datetime.fromisoformat(row[0])

        return await self._run(lambda: Around(one("MAX", "<", start), one("MIN", ">=", end)))

    # Calculated candles, for policies' and providers' series alike.

    async def put_calculated(self, ref: SeriesRef, candles: Sequence[Candle], recorded_at: datetime) -> list[Candle]:
        def work() -> list[Candle]:
            if not candles:
                return []
            current = {
                c.period_start: c
                for c in self._calculated(ref, min(c.period_start for c in candles), _after(candles), None)
            }
            stored: list[Candle] = []
            with self._transaction():
                for c in candles:
                    old = current.get(c.period_start)
                    if old is not None and old.same_bar(c):
                        continue
                    new = replace(c, version=1 if old is None else old.version + 1)
                    self._conn.execute(
                        "INSERT INTO calculated_candle_data VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            ref.name,
                            ref.asset,
                            ref.interval.value,
                            _period(new.period_start),
                            new.version,
                            new.calculation,
                            None if new.based_on is None else _period(new.based_on),
                            _txt(new.open),
                            _txt(new.high),
                            _txt(new.low),
                            _txt(new.close),
                            _txt(new.volume),
                            _stamp(recorded_at),
                        ),
                    )
                    stored.append(new)
            return stored

        return await self._run(work)

    async def calculated_bars(
        self, ref: SeriesRef, start: datetime, end: datetime, known_at: datetime | None = None
    ) -> list[Candle]:
        return await self._run(lambda: self._calculated(ref, start, end, known_at))

    def _calculated(self, ref: SeriesRef, start: datetime, end: datetime, known_at: datetime | None) -> list[Candle]:
        rows = self._conn.execute(
            _LATEST_CALCULATED,
            {
                "series": ref.name,
                "asset": ref.asset,
                "interval": ref.interval.value,
                "start": _period(start),
                "end": _period(end),
                "known_at": _EVER if known_at is None else _stamp(known_at),
            },
        ).fetchall()
        return [
            Candle(
                asset=ref.asset,
                interval=ref.interval,
                period_start=datetime.fromisoformat(start_),
                open=_dec(o),
                high=_dec(h),
                low=_dec(low),
                close=_dec(c),
                volume=_dec(v),
                source=None,
                version=version,
                recorded_at=datetime.fromisoformat(recorded),
                calculation=algorithm,
                based_on=datetime.fromisoformat(based_on),
            )
            for start_, version, o, h, low, c, v, algorithm, based_on, recorded in rows
        ]

    async def outdated_calculations(self, ref: SeriesRef, algorithm: str) -> tuple[datetime, datetime] | None:
        def work() -> tuple[datetime, datetime] | None:
            row: _Row = self._conn.execute(
                "SELECT MIN(period_start), MAX(period_start) FROM calculated_candle_data b "
                "WHERE series=? AND asset=? AND interval=? AND algorithm<>? AND version=(SELECT MAX(version) "
                "FROM calculated_candle_data v WHERE v.series=b.series AND v.asset=b.asset "
                "AND v.interval=b.interval AND v.period_start=b.period_start)",
                (ref.name, ref.asset, ref.interval.value, algorithm),
            ).fetchone()
            return None if row[0] is None else (datetime.fromisoformat(row[0]), datetime.fromisoformat(row[1]))

        return await self._run(work)

    # Curated bars, one series per policy.

    async def put_curated(self, policy: str, candles: Sequence[Candle], recorded_at: datetime) -> int:
        """Store each candle as its `version`. One whose bar has changed since it was read is left out."""

        def work() -> int:
            stored = 0
            with self._transaction():
                for c in candles:
                    key = (policy, c.asset, c.interval.value, _period(c.period_start))
                    row: _Row = self._conn.execute(
                        "SELECT MAX(version) FROM curated_bars "
                        "WHERE policy=? AND asset=? AND interval=? AND period_start=?",
                        key,
                    ).fetchone()
                    if c.version != (row[0] or 0) + 1:
                        continue
                    self._conn.execute(
                        "INSERT INTO curated_bars VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            *key,
                            c.version,
                            _txt(c.open),
                            _txt(c.high),
                            _txt(c.low),
                            _txt(c.close),
                            _txt(c.volume),
                            None if c.source is None else c.source.value,
                            int(c.backfilled),
                            int(c.corrected),
                            None if c.gap_reason is None else c.gap_reason.value,
                            _stamp(recorded_at),
                        ),
                    )
                    stored += 1
            return stored

        return await self._run(work)

    async def curated_bars(
        self,
        policy: str,
        asset: Asset,
        interval: Interval,
        start: datetime,
        end: datetime,
        known_at: datetime | None = None,
    ) -> list[Candle]:
        def work() -> list[Candle]:
            rows = self._conn.execute(
                _LATEST_CURATED,
                {
                    "policy": policy,
                    "asset": asset,
                    "interval": interval.value,
                    "start": _period(start),
                    "end": _period(end),
                    "known_at": _EVER if known_at is None else _stamp(known_at),
                },
            ).fetchall()
            return [
                Candle(
                    asset=asset,
                    interval=interval,
                    period_start=datetime.fromisoformat(start_),
                    open=_dec(o),
                    high=_dec(h),
                    low=_dec(low),
                    close=_dec(c),
                    volume=_dec(v),
                    source=None if source is None else Source(source),
                    backfilled=bool(backfilled),
                    corrected=bool(corrected),
                    gap_reason=None if gap is None else GapReason(gap),
                    version=version,
                    recorded_at=datetime.fromisoformat(recorded),
                )
                for start_, version, o, h, low, c, v, source, backfilled, corrected, gap, recorded in rows
            ]

        return await self._run(work)

    # Progress and missing bars: working state, not history.

    async def first_date(self, key: SeriesKey) -> FirstDate | None:
        def work() -> FirstDate | None:
            row: _Row | None = self._conn.execute(
                "SELECT day, found_at FROM first_dates WHERE provider=? AND instrument=?",
                (key.provider.value, key.instrument),
            ).fetchone()
            return None if row is None else FirstDate(*(datetime.fromisoformat(v) for v in row))

        return await self._run(work)

    async def set_first_date(self, key: SeriesKey, first: FirstDate) -> None:
        def work() -> None:
            self._conn.execute(
                "INSERT OR REPLACE INTO first_dates VALUES (?,?,?,?)",
                (key.provider.value, key.instrument, _period(first.day), _stamp(first.found_at)),
            )

        await self._run(work)

    async def load_state(self, key: SeriesKey, default_from: datetime) -> LoadState | None:
        def work() -> LoadState | None:
            row: _Row | None = self._conn.execute(
                "SELECT loaded_from, loaded_to, complete, gaps_checked "
                "FROM load_state LEFT JOIN load_extent USING (provider, instrument, interval) "
                "WHERE provider=? AND instrument=? AND interval=?",
                _ids(key),
            ).fetchone()
            if row is None:
                return None
            start = default_from if row[0] is None else datetime.fromisoformat(row[0])
            checked = None if row[3] is None else datetime.fromisoformat(row[3])
            return LoadState(start, datetime.fromisoformat(row[1]), bool(row[2]), checked)

        return await self._run(work)

    async def set_load_state(self, key: SeriesKey, state: LoadState) -> None:
        def work() -> None:
            checked = None if state.gaps_checked is None else _stamp(state.gaps_checked)
            with self._transaction():
                self._conn.execute(
                    "INSERT OR REPLACE INTO load_state VALUES (?,?,?,?,?)",
                    (*_ids(key), _period(state.loaded_to), int(state.complete)),
                )
                self._conn.execute(
                    "INSERT OR REPLACE INTO load_extent VALUES (?,?,?,?,?)",
                    (*_ids(key), _period(state.loaded_from), checked),
                )

        await self._run(work)

    async def add_missing(self, key: SeriesKey, bars: Sequence[MissingBar]) -> None:
        def work() -> None:
            self._conn.executemany(
                "INSERT OR IGNORE INTO missing_provider_bars VALUES (?,?,?,?,?)",
                [(*_ids(key), _period(b.period_start), _stamp(b.first_seen)) for b in bars],
            )

        await self._run(work)

    async def missing(self, key: SeriesKey) -> list[MissingBar]:
        def work() -> list[MissingBar]:
            rows = self._conn.execute(
                "SELECT period_start, first_seen FROM missing_provider_bars "
                "WHERE provider=? AND instrument=? AND interval=? ORDER BY period_start",
                _ids(key),
            ).fetchall()
            return [MissingBar(datetime.fromisoformat(p), datetime.fromisoformat(f)) for p, f in rows]

        return await self._run(work)

    async def resolve_missing(self, key: SeriesKey, period_starts: Sequence[datetime]) -> None:
        def work() -> None:
            self._conn.executemany(
                "DELETE FROM missing_provider_bars WHERE provider=? AND instrument=? AND interval=? AND period_start=?",
                [(*_ids(key), _period(p)) for p in period_starts],
            )

        await self._run(work)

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
