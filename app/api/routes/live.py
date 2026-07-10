import logging
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query

from app.api.dependencies import get_f1_service, get_telemetry_service
from app.models.schemas import LivePositions, LiveTimingResponse
from app.services.bundle_store import RaceNotAvailableError
from app.services.f1_service import F1Service, UpstreamUnavailableError
from app.services.telemetry_service import TelemetryService

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/live", tags=["live"])


async def _resolve_session(
    f1: F1Service, year: Optional[int], round_num: Optional[int]
) -> tuple[int, int]:
    if year is not None and round_num is not None:
        return year, round_num
    info = await f1.get_current_session()
    return year or info.year, round_num or info.round


@router.get("/positions", response_model=LivePositions)
async def positions(
    year: Optional[int] = Query(None, ge=1950, le=2100),
    round_num: Optional[int] = Query(None, ge=1, le=30, alias="round"),
    f1: F1Service = Depends(get_f1_service),
    tel: TelemetryService = Depends(get_telemetry_service),
) -> LivePositions:
    try:
        y, r = await _resolve_session(f1, year, round_num)
        return await tel.get_live_positions(y, r)
    except (UpstreamUnavailableError, RaceNotAvailableError):
        raise  # handled globally (503 + Retry-After / 404)
    except Exception as exc:
        logger.exception("Failed to compute live positions")
        raise HTTPException(status_code=502, detail=f"Failed to compute live positions: {exc}")


@router.get("/timing", response_model=LiveTimingResponse)
async def timing(
    year: Optional[int] = Query(None, ge=1950, le=2100),
    round_num: Optional[int] = Query(None, ge=1, le=30, alias="round"),
    f1: F1Service = Depends(get_f1_service),
    tel: TelemetryService = Depends(get_telemetry_service),
) -> LiveTimingResponse:
    try:
        y, r = await _resolve_session(f1, year, round_num)
        return await tel.get_live_timing(y, r)
    except (UpstreamUnavailableError, RaceNotAvailableError):
        raise  # handled globally (503 + Retry-After / 404)
    except Exception as exc:
        logger.exception("Failed to compute live timing")
        raise HTTPException(status_code=502, detail=f"Failed to compute live timing: {exc}")
