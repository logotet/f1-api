import asyncio
import logging

from fastapi import APIRouter, Depends

from app.api.dependencies import get_bundle_store
from app.models.schemas import RacesResponse, RaceSummary
from app.services.bundle_store import BundleStore

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/races", tags=["races"])


@router.get("", response_model=RacesResponse)
async def list_races(store: BundleStore = Depends(get_bundle_store)) -> RacesResponse:
    """Races with an ingested bundle — the set the frontend can offer in search."""
    races = await asyncio.to_thread(store.list_races)
    return RacesResponse(races=[RaceSummary(**race) for race in races])
