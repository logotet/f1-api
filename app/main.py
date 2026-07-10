import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from slowapi import Limiter, _rate_limit_exceeded_handler
from slowapi.errors import RateLimitExceeded
from slowapi.middleware import SlowAPIMiddleware
from slowapi.util import get_remote_address

from app.api.auth import require_api_key
from app.api.dependencies import get_f1_service, get_telemetry_service
from app.api.routes import admin, drivers, live, races, session, track, ws
from app.core.config import settings
from app.services.bundle_store import RaceNotAvailableError
from app.services.f1_service import UpstreamUnavailableError

logging.basicConfig(
    level=settings.log_level,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


async def _cache_warmer_loop() -> None:
    f1 = get_f1_service()
    tel = get_telemetry_service()
    # Live data is computed on demand per request; this loop only keeps the
    # current-session info resolved and its bundle prepared. On schedule
    # failures, back off exponentially instead of hammering FastF1 — retry
    # storms trip its hourly rate limiter.
    backoff = 30.0
    max_backoff = 900.0
    missing_logged = False
    while True:
        try:
            info = await f1.get_current_session()
            await tel.prepare(info.year, info.round)
        except asyncio.CancelledError:
            raise
        except RaceNotAvailableError as exc:
            # Not an upstream problem — the race just hasn't been ingested.
            if not missing_logged:
                logger.info(
                    "Current race not ingested yet (%s); run scripts/ingest_race.py", exc
                )
                missing_logged = True
            await asyncio.sleep(settings.warm_interval)
            continue
        except Exception as exc:
            delay = backoff
            if isinstance(exc, UpstreamUnavailableError):
                delay = max(delay, float(exc.retry_after))
            logger.warning("Cache warm-up failed (%s); retrying in %.0fs", exc, delay)
            await asyncio.sleep(delay)
            backoff = min(backoff * 2, max_backoff)
            continue
        backoff = 30.0
        missing_logged = False
        await asyncio.sleep(settings.warm_interval)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings.fastf1_cache_dir.mkdir(parents=True, exist_ok=True)
    task = asyncio.create_task(_cache_warmer_loop())
    logger.info("%s started", settings.app_name)
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        logger.info("%s stopped", settings.app_name)


def _client_ip(request: Request) -> str:
    # Behind Fly's proxy, the real client IP arrives in Fly-Client-IP.
    # Fall back to X-Forwarded-For, then to the socket peer for local dev.
    fly_ip = request.headers.get("fly-client-ip")
    if fly_ip:
        return fly_ip
    xff = request.headers.get("x-forwarded-for", "")
    if xff:
        return xff.split(",")[0].strip()
    return get_remote_address(request)


limiter = Limiter(key_func=_client_ip, default_limits=[settings.rate_limit_default])

app = FastAPI(title=settings.app_name, lifespan=lifespan)
app.state.limiter = limiter
app.add_exception_handler(RateLimitExceeded, _rate_limit_exceeded_handler)


@app.exception_handler(UpstreamUnavailableError)
async def _upstream_unavailable_handler(
    request: Request, exc: UpstreamUnavailableError
) -> JSONResponse:
    return JSONResponse(
        status_code=503,
        content={"detail": str(exc)},
        headers={"Retry-After": str(exc.retry_after)},
    )


@app.exception_handler(RaceNotAvailableError)
async def _race_not_available_handler(
    request: Request, exc: RaceNotAvailableError
) -> JSONResponse:
    return JSONResponse(status_code=404, content={"detail": str(exc)})
app.add_middleware(SlowAPIMiddleware)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

_protected = [Depends(require_api_key)]
app.include_router(session.router, dependencies=_protected)
app.include_router(track.router, dependencies=_protected)
app.include_router(drivers.router, dependencies=_protected)
app.include_router(live.router, dependencies=_protected)
app.include_router(races.router, dependencies=_protected)
# Admin routes carry their own require_admin_key dependency.
app.include_router(admin.router)
# WS auth is handled by its own require_ws_api_key dependency (Header deps
# don't apply to WebSocket routes), so no _protected here.
app.include_router(ws.router)


@app.get("/health", tags=["meta"])
async def health() -> dict:
    return {"status": "ok"}
