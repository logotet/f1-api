import asyncio
import gzip
import io
import json
import logging
from typing import Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Path, Request, status

from app.api.dependencies import get_bundle_store, get_cache, get_telemetry_service
from app.core.cache import InMemoryCache
from app.core.config import settings
from app.models.schemas import RacesResponse, RaceSummary
from app.services.bundle_store import BundleStore, BundleValidationError
from app.services.telemetry_service import TelemetryService

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/admin", tags=["admin"])

MAX_BODY_BYTES = 25 * 1024 * 1024
MAX_DECOMPRESSED_BYTES = 100 * 1024 * 1024


async def require_admin_key(x_admin_key: Optional[str] = Header(default=None)) -> None:
    """Admin routes are hard-disabled until F1_ADMIN_KEY is configured —
    unlike require_api_key there is no local-dev no-op, because these
    routes write to disk."""
    expected = settings.admin_key
    if not expected:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="admin routes disabled (F1_ADMIN_KEY not configured)",
        )
    if x_admin_key != expected:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid admin key"
        )


@router.get("/bundles", response_model=RacesResponse, dependencies=[Depends(require_admin_key)])
async def list_bundles(store: BundleStore = Depends(get_bundle_store)) -> RacesResponse:
    races = await asyncio.to_thread(store.list_races)
    return RacesResponse(races=[RaceSummary(**race) for race in races])


@router.put("/bundles/{year}/{round_num}", dependencies=[Depends(require_admin_key)])
async def put_bundle(
    request: Request,
    year: int = Path(..., ge=1950, le=2100),
    round_num: int = Path(..., ge=1, le=30),
    store: BundleStore = Depends(get_bundle_store),
    tel: TelemetryService = Depends(get_telemetry_service),
    cache: InMemoryCache = Depends(get_cache),
) -> dict:
    """Upload one race bundle (gzipped or plain JSON body) built by
    scripts/ingest_race.py, and serve it immediately."""
    body = await request.body()
    if len(body) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="bundle body too large")

    if body[:2] == b"\x1f\x8b":  # gzip magic
        with gzip.GzipFile(fileobj=io.BytesIO(body)) as fh:
            raw = fh.read(MAX_DECOMPRESSED_BYTES + 1)
        if len(raw) > MAX_DECOMPRESSED_BYTES:
            raise HTTPException(status_code=413, detail="bundle decompresses too large")
    else:
        raw = body

    try:
        bundle = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise HTTPException(status_code=400, detail=f"bundle is not valid JSON: {exc}")
    if not isinstance(bundle, dict) or bundle.get("year") != year or bundle.get("round") != round_num:
        raise HTTPException(
            status_code=400,
            detail="bundle year/round does not match the URL path",
        )

    try:
        await asyncio.to_thread(store.save, bundle)
    except BundleValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    # Drop everything derived from a previous version of this race.
    await tel.invalidate(year, round_num)
    for cache_key in (
        f"track:{year}:{round_num}",
        f"drivers:{year}:{round_num}",
        f"live:positions:{year}:{round_num}",
        f"live:update:{year}:{round_num}",
    ):
        await cache.delete(cache_key)

    logger.info("Ingested bundle %s:%s (%s)", year, round_num, bundle.get("event_name"))
    return {"status": "ok", "year": year, "round": round_num, "event_name": bundle.get("event_name")}
