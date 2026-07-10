import logging

from fastapi import APIRouter, Depends, HTTPException, Path

from app.api.dependencies import get_f1_service
from app.models.schemas import TrackLayout
from app.services.bundle_store import RaceNotAvailableError
from app.services.f1_service import F1Service, UpstreamUnavailableError

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/track", tags=["track"])


@router.get("/{year}/{round_num}", response_model=TrackLayout)
async def track_layout(
    year: int = Path(..., ge=1950, le=2100),
    round_num: int = Path(..., ge=1, le=30),
    svc: F1Service = Depends(get_f1_service),
) -> TrackLayout:
    try:
        return await svc.get_track_layout(year, round_num)
    except (UpstreamUnavailableError, RaceNotAvailableError):
        raise  # handled globally (503 + Retry-After / 404)
    except Exception as exc:
        logger.exception("Failed to load track layout %s/%s", year, round_num)
        raise HTTPException(status_code=502, detail=f"Failed to load track layout: {exc}")
