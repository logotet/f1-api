import logging

from fastapi import APIRouter, Depends, HTTPException

from app.api.dependencies import get_f1_service
from app.models.schemas import SessionInfo
from app.services.f1_service import F1Service, UpstreamUnavailableError

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/session", tags=["session"])


@router.get("/current", response_model=SessionInfo)
async def current_session(svc: F1Service = Depends(get_f1_service)) -> SessionInfo:
    try:
        return await svc.get_current_session()
    except UpstreamUnavailableError:
        raise  # handled globally as 503 + Retry-After
    except Exception as exc:
        logger.exception("Failed to resolve current session")
        raise HTTPException(status_code=502, detail=f"Failed to resolve current session: {exc}")
