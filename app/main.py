import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.api.dependencies import get_f1_service, get_telemetry_service
from app.api.routes import drivers, live, session, track
from app.core.config import settings

logging.basicConfig(
    level=settings.log_level,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


async def _live_refresh_loop() -> None:
    f1 = get_f1_service()
    tel = get_telemetry_service()
    while True:
        try:
            info = await f1.get_current_session()
            await tel.get_live_positions(info.year, info.round)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("Background refresh skipped: %s", exc)
        await asyncio.sleep(settings.live_refresh_interval)


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings.fastf1_cache_dir.mkdir(parents=True, exist_ok=True)
    task = asyncio.create_task(_live_refresh_loop())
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


app = FastAPI(title=settings.app_name, lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(session.router)
app.include_router(track.router)
app.include_router(drivers.router)
app.include_router(live.router)


@app.get("/health", tags=["meta"])
async def health() -> dict:
    return {"status": "ok"}
