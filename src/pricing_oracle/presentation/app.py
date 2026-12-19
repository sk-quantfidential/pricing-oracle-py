"""HTTP interface: H1 price series, H2 trad-fi series, E1 price updates as server-sent events, health."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from ..application.event_path import PricePublisher
from ..application.historic_path import HistoricService, RangeTooLong, Series, SourceUnavailable
from ..application.ports import QuoteFeed
from ..application.tradfi_path import TradFiSeries, TradFiService, UnknownInstrument
from ..domain.candles import Candle, Interval
from ..domain.prices import Asset, PriceUpdated
from ..domain.tradfi import TradFiCandle

log = logging.getLogger(__name__)

CORRELATION_HEADER = "X-Correlation-ID"
PSAS_SERIES = "OP-0104"
PSAS_EVENTS = "OP-0103"


@dataclass
class Container:
    publisher: PricePublisher
    historic: HistoricService
    quote_feeds: list[QuoteFeed] = field(default_factory=list)
    history_start: dict[Interval, datetime] = field(
        default_factory=lambda: {
            Interval.HOUR: datetime(2023, 1, 1, tzinfo=UTC),
            Interval.DAY: datetime(2020, 1, 1, tzinfo=UTC),
        }
    )
    ingest_interval_seconds: float = 3600.0
    run_background: bool = True
    tradfi: TradFiService | None = None


def _ts(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat().replace("+00:00", "Z")


def _dec(value: object) -> str | None:
    return None if value is None else str(value)


def candle_json(candle: Candle) -> dict[str, Any]:
    return {
        "period_start": _ts(candle.period_start),
        "open": _dec(candle.open),
        "high": _dec(candle.high),
        "low": _dec(candle.low),
        "close": _dec(candle.close),
        "volume": _dec(candle.volume),
        "source": None if candle.source is None else candle.source.value,
        "backfilled": candle.backfilled,
        "is_gap": candle.is_gap,
        "gap_reason": None if candle.gap_reason is None else candle.gap_reason.value,
    }


def series_json(series: Series) -> dict[str, Any]:
    return {
        "asset": series.asset.value,
        "interval": series.interval.value,
        "candles": [candle_json(c) for c in series.candles],
        "latest_event_time": _ts(series.latest_event_time),
        "stale": series.stale,
    }


def tradfi_candle_json(candle: TradFiCandle) -> dict[str, Any]:
    return {
        "period_start": _ts(candle.period_start),
        "open": _dec(candle.open),
        "high": _dec(candle.high),
        "low": _dec(candle.low),
        "close": _dec(candle.close),
        "volume": _dec(candle.volume),
        "source": None if candle.source is None else candle.source.value,
        "backfilled": False,
        "is_gap": candle.is_gap,
        "gap_reason": None if candle.gap_reason is None else candle.gap_reason.value,
    }


def tradfi_series_json(series: TradFiSeries) -> dict[str, Any]:
    return {
        "instrument": series.instrument,
        "interval": "1d",
        "currency": series.currency,
        "source": "yahoo",
        "candles": [tradfi_candle_json(c) for c in series.candles],
        "latest_event_time": _ts(series.latest_event_time),
        "stale": series.stale,
    }


def update_json(update: PriceUpdated) -> dict[str, Any]:
    return {
        "asset": update.asset.value,
        "mid": str(update.mid),
        "bid": str(update.bid),
        "ask": str(update.ask),
        "source": update.source.value,
        "event_time": _ts(update.event_time),
        "ingestion_time": _ts(update.ingestion_time),
        "sequence": update.sequence,
        "stale": update.stale,
        "divergent": update.divergent,
    }


class OracleError(Exception):
    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        *,
        psas_op: str | None = None,
        retryable: bool = False,
        violations: list[tuple[str, str]] | None = None,
    ) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message
        self.psas_op, self.retryable, self.violations = psas_op, retryable, violations or []


def _error_body(request: Request, error: OracleError) -> JSONResponse:
    return JSONResponse(
        status_code=error.status,
        content={
            "error": error.code,
            "message": error.message,
            "psas_op": error.psas_op,
            "correlation_id": getattr(request.state, "correlation_id", None),
            "retryable": error.retryable,
            "field_violations": [{"field": f, "reason": r} for f, r in error.violations],
        },
    )


async def _ingest_forever(container: Container) -> None:
    while True:
        for asset in Asset:
            for interval in Interval:
                try:
                    await container.historic.catch_up(asset, interval, container.history_start[interval])
                except Exception:
                    log.exception("ingest failed for %s %s", asset, interval)
        if container.tradfi is not None:
            for instrument in container.tradfi.instruments:
                try:
                    await container.tradfi.ingest(instrument)
                except Exception:
                    log.exception("trad-fi ingest failed for %s", instrument)
        await asyncio.sleep(container.ingest_interval_seconds)


def create_app(container: Container) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        tasks: list[asyncio.Task[None]] = []
        if container.run_background:
            tasks.append(asyncio.create_task(container.publisher.run(container.quote_feeds), name="event-path"))
            tasks.append(asyncio.create_task(_ingest_forever(container), name="historic-ingest"))
        try:
            yield
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    app = FastAPI(title="pricing-oracle", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    @app.middleware("http")
    async def _correlation(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        request.state.correlation_id = str(uuid.uuid4())
        response = await call_next(request)
        response.headers[CORRELATION_HEADER] = request.state.correlation_id
        response.headers.setdefault("Cache-Control", "no-store")
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        return response

    @app.exception_handler(OracleError)
    async def _oracle_error(request: Request, exc: OracleError) -> JSONResponse:
        return _error_body(request, exc)

    @app.exception_handler(StarletteHTTPException)
    async def _http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return _error_body(request, OracleError(404, "NOT_FOUND", "Not found"))

    @app.exception_handler(RequestValidationError)
    async def _validation_error(request: Request, exc: RequestValidationError) -> JSONResponse:
        return _error_body(request, OracleError(400, "INVALID_REQUEST", "Invalid request"))

    @app.exception_handler(Exception)
    async def _internal(request: Request, exc: Exception) -> JSONResponse:
        log.exception("unhandled error")
        return _error_body(request, OracleError(500, "INTERNAL", "Internal error"))

    @app.get("/v1/price-series")
    async def price_series(request: Request) -> JSONResponse:
        params = request.query_params
        violations: list[tuple[str, str]] = [
            (n, "Not accepted by this contract")
            for n in params
            if n not in {"asset", "interval", "from", "to", "source"}
        ]
        if "source" in params:
            violations.append(("source", "A single-source series is not offered in v0.1; the hierarchy applies"))
        asset = interval = start = end = None
        try:
            asset = Asset(params.get("asset", ""))
        except ValueError:
            violations.append(("asset", "One of BTC, ETH, SOL"))
        try:
            interval = Interval(params.get("interval", ""))
        except ValueError:
            violations.append(("interval", "One of 1h, 1d"))
        for name in ("from", "to"):
            raw = params.get(name)
            if raw is None:
                if name == "from":
                    violations.append(("from", "Required"))
                continue
            try:
                moment = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                if moment.tzinfo is None:
                    raise ValueError
            except ValueError:
                violations.append((name, "An ISO 8601 time with a UTC offset"))
                continue
            if name == "from":
                start = moment
            else:
                end = moment
        if violations or asset is None or interval is None or start is None:
            raise OracleError(
                400, "INVALID_REQUEST", "Invalid price series request", psas_op=PSAS_SERIES, violations=violations
            )
        try:
            series = await container.historic.series(asset, interval, start, end)
        except RangeTooLong as exc:
            raise OracleError(
                400, "INVALID_REQUEST", str(exc), psas_op=PSAS_SERIES, violations=[("to", str(exc))]
            ) from exc
        except ValueError as exc:
            raise OracleError(
                400, "INVALID_REQUEST", str(exc), psas_op=PSAS_SERIES, violations=[("from", str(exc))]
            ) from exc
        except SourceUnavailable as exc:
            raise OracleError(503, "DEPENDENCY_UNAVAILABLE", str(exc), psas_op=PSAS_SERIES, retryable=True) from exc
        return JSONResponse(series_json(series))

    @app.get("/v1/tradfi-series")
    async def tradfi_series(request: Request) -> JSONResponse:
        if container.tradfi is None:
            raise OracleError(503, "DEPENDENCY_UNAVAILABLE", "Trad-fi series are not enabled", psas_op=PSAS_SERIES)
        params = request.query_params
        violations: list[tuple[str, str]] = [
            (n, "Not accepted by this contract") for n in params if n not in {"instrument", "interval", "from", "to"}
        ]
        instrument = params.get("instrument", "")
        if not instrument:
            violations.append(("instrument", "Required"))
        if params.get("interval", "") != "1d":
            violations.append(("interval", "Only 1d in this version"))
        moments: dict[str, datetime] = {}
        for name in ("from", "to"):
            raw = params.get(name)
            if raw is None:
                if name == "from":
                    violations.append(("from", "Required"))
                continue
            try:
                moment = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                if moment.tzinfo is None:
                    raise ValueError
            except ValueError:
                violations.append((name, "An ISO 8601 time with a UTC offset"))
                continue
            moments[name] = moment
        if violations or "from" not in moments:
            raise OracleError(
                400, "INVALID_REQUEST", "Invalid trad-fi series request", psas_op=PSAS_SERIES, violations=violations
            )
        try:
            series = await container.tradfi.series(instrument, moments["from"], moments.get("to"))
        except UnknownInstrument as exc:
            raise OracleError(
                400, "INVALID_REQUEST", str(exc), psas_op=PSAS_SERIES, violations=[("instrument", str(exc))]
            ) from exc
        except RangeTooLong as exc:
            raise OracleError(
                400, "INVALID_REQUEST", str(exc), psas_op=PSAS_SERIES, violations=[("to", str(exc))]
            ) from exc
        except ValueError as exc:
            raise OracleError(
                400, "INVALID_REQUEST", str(exc), psas_op=PSAS_SERIES, violations=[("from", str(exc))]
            ) from exc
        except SourceUnavailable as exc:
            raise OracleError(503, "DEPENDENCY_UNAVAILABLE", str(exc), psas_op=PSAS_SERIES, retryable=True) from exc
        return JSONResponse(tradfi_series_json(series))

    @app.get("/v1/price-updates")
    async def price_updates() -> StreamingResponse:
        async def frames() -> AsyncIterator[bytes]:
            async for update in container.publisher.subscribe():
                data = json.dumps(update_json(update), separators=(",", ":"))
                yield f"event: price\ndata: {data}\n\n".encode()

        return StreamingResponse(frames(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})

    @app.get("/health")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ready")
    async def ready() -> JSONResponse:
        fresh = [u for u in container.publisher.latest() if not u.stale]
        body = {"status": "ready" if fresh else "starting", "assets_with_fresh_price": len(fresh)}
        return JSONResponse(body, status_code=200 if fresh else 503)

    return app
