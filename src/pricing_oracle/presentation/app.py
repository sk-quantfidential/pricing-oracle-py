"""HTTP interface: H1 price series, H2 trad-fi series, C1 catalogue, C2 price policies, E1 price updates as server-sent
events, health."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from fastapi import FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.datastructures import QueryParams
from starlette.exceptions import HTTPException as StarletteHTTPException

from ..application.event_path import KeepAlive, PricePublisher
from ..application.historic_path import HistoricService, RangeTooLong, Series, SeriesNotOffered, SourceUnavailable
from ..application.instruments import InstrumentRegistry
from ..application.ports import Clock, QuoteFeed
from ..application.schedule import HistorySchedule
from ..application.tradfi_path import TradFiSeries, TradFiService, UnknownInstrument
from ..domain.candles import BarChanged, Candle, Interval
from ..domain.catalogue import HOUSE, CollateralStatus, MarketConfig
from ..domain.prices import PriceUpdated, Source
from ..domain.tradfi import TradFiCandle

log = logging.getLogger(__name__)

FAILURE_SHOWN_FOR = timedelta(minutes=15)

CORRELATION_HEADER = "X-Correlation-ID"
PSAS_SERIES = "OP-0104"
# H1 parameters that are true or false.
FLAGS = ("include_forming", "include_calculated")
PSAS_EVENTS = "OP-0103"


@dataclass
class Container:
    config: MarketConfig
    registry: InstrumentRegistry
    publisher: PricePublisher
    historic: HistoricService
    clock: Clock
    quote_feeds: list[QuoteFeed] = field(default_factory=list)
    refresh_every: timedelta = timedelta(hours=1)
    run_background: bool = True
    tradfi: TradFiService | None = None
    supervisor: Supervisor = field(init=False)

    def __post_init__(self) -> None:
        self.supervisor = Supervisor(self.clock)


def _ts(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat().replace("+00:00", "Z")


def _dec(value: object) -> str | None:
    return None if value is None else str(value)


def candle_json(candle: Candle) -> dict[str, Any]:
    return {
        "period_start": _ts(candle.period_start),
        "period_end": _ts(candle.period_end),
        "open": _dec(candle.open),
        "high": _dec(candle.high),
        "low": _dec(candle.low),
        "close": _dec(candle.close),
        "volume": _dec(candle.volume),
        "source": None if candle.source is None else candle.source.value,
        "version": candle.version,
        "recorded_at": _ts(candle.recorded_at),
        "is_closed": True,
        "backfilled": candle.backfilled,
        "corrected": candle.corrected,
        "calculated": candle.calculated,
        "calculation": candle.calculation,
        "incomplete": False,
        "is_gap": candle.is_gap,
        "gap_reason": None if candle.gap_reason is None else candle.gap_reason.value,
    }


def series_json(series: Series) -> dict[str, Any]:
    return {
        "asset": series.asset,
        "interval": series.interval.value,
        "policy": series.policy,
        "policy_versions": series.policy_versions,
        "provider": None if series.provider is None else series.provider.value,
        "candles": [
            *(candle_json(c) for c in series.candles),
            *([] if series.forming is None else [{**candle_json(series.forming), "version": 0, "is_closed": False}]),
        ],
        "latest_event_time": _ts(series.latest_event_time),
        "stale": series.stale,
        "history_status": series.history_status.value,
        "first_available": _ts(series.first_available),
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
        "asset": update.asset,
        "policy": update.policy,
        "policy_version": update.policy_version,
        "stream_id": update.stream_id,
        "mid": str(update.mid),
        "bid": str(update.bid),
        "ask": str(update.ask),
        "source": update.source.value,
        "event_time": _ts(update.event_time),
        "ingestion_time": _ts(update.ingestion_time),
        "sequence": update.sequence,
        "stale": update.stale,
        "divergent": update.divergent,
        "last_trade_price": _dec(update.last_trade_price),
        "last_trade_time": _ts(update.last_trade_time),
    }


def bar_changed_json(change: BarChanged) -> dict[str, Any]:
    return {
        "asset": change.asset,
        "policy": change.policy,
        "interval": change.interval.value,
        "period_start": _ts(change.period_start),
        "version": change.version,
        "period_end": _ts(change.period_end),
        "reason": change.reason.value,
    }


def _frame(event: str, data: dict[str, Any]) -> bytes:
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n".encode()


def catalogue_json(config: MarketConfig, registry: InstrumentRegistry) -> dict[str, Any]:
    """Contract C1. `available` is false when no live instrument of the asset can be used (AC-05)."""
    return {
        "config_version": config.config_version,
        "assets": [
            {**asset.model_dump(mode="json"), "available": registry.available(asset)} for asset in config.assets
        ],
    }


def policies_json(config: MarketConfig) -> dict[str, Any]:
    """Contract C2, every version."""
    return {
        "config_version": config.config_version,
        "policies": [policy.model_dump(mode="json") for policy in config.policies],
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


@dataclass
class Supervisor:
    """Runs a background job for good: a failure is logged, reported in health, and followed by a restart."""

    clock: Clock
    restart_seconds: float = 5.0
    failures: dict[str, datetime] = field(default_factory=dict)

    async def keep(self, name: str, job: Callable[[], Awaitable[None]]) -> None:
        while True:
            try:
                await job()
            except Exception:
                log.exception("%s stopped; restarting", name)
            self.failures[name] = self.clock.now()
            await asyncio.sleep(self.restart_seconds)

    def recent(self) -> list[str]:
        now = self.clock.now()
        return sorted(name for name, at in self.failures.items() if now - at < FAILURE_SHOWN_FOR)


async def _ingest_tradfi(container: Container) -> None:
    while container.tradfi is not None:
        for instrument in container.tradfi.instruments:
            try:
                await container.tradfi.ingest(instrument)
            except Exception:
                log.exception("trad-fi ingest failed for %s", instrument)
        await asyncio.sleep(3600)


async def _run_background(container: Container) -> None:
    """Prices, history and trad-fi run apart, so a fault in one cannot stop the others."""
    # Checked first, so one bad market cannot stop a venue's whole subscription (AC-05).
    await container.registry.refresh()
    schedule = HistorySchedule(container.historic, container.registry, container.clock, container.refresh_every)
    supervisor = container.supervisor
    async with asyncio.TaskGroup() as group:
        group.create_task(supervisor.keep("live prices", lambda: container.publisher.run(container.quote_feeds)))
        group.create_task(supervisor.keep("history", schedule.run))
        if container.tradfi is not None:
            group.create_task(supervisor.keep("trad-fi", lambda: _ingest_tradfi(container)))


def _moments(params: QueryParams, names: tuple[str, ...], violations: list[tuple[str, str]]) -> dict[str, datetime]:
    """The time parameters, in UTC. `from` is required."""
    moments = {}
    for name in names:
        raw = params.get(name)
        if raw is None:
            if name == "from":
                violations.append(("from", "Required"))
            continue
        try:
            moment = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            violations.append((name, "An ISO 8601 time with a UTC offset"))
            continue
        if moment.tzinfo is None:
            violations.append((name, "An ISO 8601 time with a UTC offset"))
        elif not 1970 < moment.year < 2200:
            violations.append((name, "Between 1971 and 2199"))
        else:
            moments[name] = moment.astimezone(UTC)
    return moments


def create_app(container: Container) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        tasks: list[asyncio.Task[None]] = []
        if container.run_background:
            tasks.append(asyncio.create_task(_run_background(container), name="background"))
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
            if n not in {"asset", "interval", "from", "to", "policy", "provider", "known_at", *FLAGS}
        ]
        asset = params.get("asset", "")
        if container.config.asset(asset) is None:
            violations.append(("asset", "Not in the asset catalogue"))
        interval = provider = None
        try:
            interval = Interval(params.get("interval", ""))
        except ValueError:
            violations.append(("interval", "One of 1h, 1d; 4h and 1w are not built yet"))
        policy = params.get("policy", HOUSE)
        if policy not in container.config.policy_ids:
            violations.append(("policy", "Not a price policy"))
        if "provider" in params:
            if "policy" in params:
                violations.append(("provider", "Not together with policy"))
            try:
                provider = Source(params["provider"])
            except ValueError:
                violations.append(("provider", "Not a provider"))
        violations += [(flag, "true or false") for flag in FLAGS if params.get(flag, "false") not in {"true", "false"}]
        moments = _moments(params, ("from", "to", "known_at"), violations)
        if violations or interval is None:
            raise OracleError(
                400, "INVALID_REQUEST", "Invalid price series request", psas_op=PSAS_SERIES, violations=violations
            )
        try:
            series = await container.historic.series(
                asset,
                interval,
                moments["from"],
                moments.get("to"),
                policy=policy,
                provider=provider,
                known_at=moments.get("known_at"),
                include_forming=params.get("include_forming") == "true",
                include_calculated=params.get("include_calculated") == "true",
            )
        except SeriesNotOffered as exc:
            raise OracleError(422, "SERIES_NOT_OFFERED", str(exc), psas_op=PSAS_SERIES) from exc
        except RangeTooLong as exc:
            raise OracleError(
                400, "INVALID_REQUEST", str(exc), psas_op=PSAS_SERIES, violations=[("to", str(exc))]
            ) from exc
        except ValueError as exc:
            raise OracleError(
                400, "INVALID_REQUEST", str(exc), psas_op=PSAS_SERIES, violations=[("from", str(exc))]
            ) from exc
        return JSONResponse(series_json(series))

    @app.get("/v1/asset-catalogue")
    async def asset_catalogue() -> JSONResponse:
        return JSONResponse(catalogue_json(container.config, container.registry))

    @app.get("/v1/price-policies")
    async def price_policies() -> JSONResponse:
        return JSONResponse(policies_json(container.config))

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
        moments = _moments(params, ("from", "to"), violations)
        if violations:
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
            # The configuration changes only with a restart, so a subscriber hears of it when it connects again.
            yield _frame("config", {"config_version": container.config.config_version})
            async for event in container.publisher.subscribe():
                if isinstance(event, BarChanged):
                    yield _frame("bar", bar_changed_json(event))
                elif isinstance(event, KeepAlive):
                    yield b": keep-alive\n\n"
                else:
                    yield _frame("price", update_json(event))

        return StreamingResponse(frames(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})

    @app.get("/health")
    async def health() -> dict[str, Any]:
        problems = [
            {"provider": provider.value, "asset": asset, "reason": reason}
            for provider, asset, reason in container.registry.problems()
        ]
        empty = [
            {"provider": key.provider.value, "asset": key.asset, "interval": key.interval.value}
            for key in container.historic.empty_histories()
        ]
        failing = container.supervisor.recent()
        return {
            "status": "degraded" if failing or empty else "ok",
            "restarted_jobs": failing,
            "unusable_instruments": problems,
            "empty_histories": empty,
        }

    @app.get("/ready")
    async def ready() -> JSONResponse:
        accepted = {a.symbol for a in container.config.assets if a.collateral_status is CollateralStatus.ACCEPTED}
        fresh = [u for u in container.publisher.latest() if u.policy == HOUSE and u.asset in accepted and not u.stale]
        body = {"status": "ready" if fresh else "starting", "assets_with_fresh_price": len(fresh)}
        return JSONResponse(body, status_code=200 if fresh else 503)

    return app
