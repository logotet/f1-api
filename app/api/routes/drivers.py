import logging

from fastapi import APIRouter, Depends, HTTPException, Path

from app.api.dependencies import get_f1_service
from app.models.schemas import DriversResponse
from app.services.bundle_store import RaceNotAvailableError
from app.services.f1_service import F1Service, UpstreamUnavailableError

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/drivers", tags=["drivers"])


@router.get("/{year}/{round_num}", response_model=DriversResponse)
async def list_drivers(
    year: int = Path(..., ge=1950, le=2100),
    round_num: int = Path(..., ge=1, le=30),
    svc: F1Service = Depends(get_f1_service),
) -> DriversResponse:
    try:
        return await svc.get_drivers(year, round_num)
    except (UpstreamUnavailableError, RaceNotAvailableError):
        raise  # handled globally (503 + Retry-After / 404)
    except Exception as exc:
        logger.exception("Failed to load drivers for %s/%s", year, round_num)
        raise HTTPException(status_code=502, detail=f"Failed to load drivers: {exc}")
