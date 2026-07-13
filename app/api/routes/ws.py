import asyncio
import logging
import time
from typing import Optional

from fastapi import APIRouter, Depends, Query, WebSocket, WebSocketDisconnect

from app.api.auth import require_ws_api_key
from app.api.dependencies import get_f1_service, get_telemetry_service
from app.api.routes.live import _resolve_session
from app.core.config import settings
from app.models.schemas import LiveError
from app.services.bundle_store import RaceNotAvailableError
from app.services.f1_service import F1Service, UpstreamUnavailableError
from app.services.telemetry_service import TelemetryService

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/ws", tags=["live"])


@router.websocket("/live")
async def live_ws(
    websocket: WebSocket,
    year: Optional[int] = Query(None, ge=1950, le=2100),
    round_num: Optional[int] = Query(None, ge=1, le=30, alias="round"),
    f1: F1Service = Depends(get_f1_service),
    tel: TelemetryService = Depends(get_telemetry_service),
    _auth: None = Depends(require_ws_api_key),
) -> None:
    """Push a merged positions+timing snapshot every live_refresh_interval seconds."""
    await websocket.accept()
    # Each connection gets its own race clock so every viewer sees a
    # green-flag start at lap 1, re-armed if the current race rolls over.
    current: Optional[tuple] = None
    race_origin = 0.0
    try:
        while True:
            # Upstream outages must not close the socket: clients would
            # reconnect in a loop. Emit an error frame and keep streaming
            # once the circuit breaker clears.
            try:
                y, r = await _resolve_session(f1, year, round_num)
                if (y, r) != current:
                    current = (y, r)
                    race_origin = time.monotonic()
                update = await tel.get_live_update(y, r, origin=race_origin)
            except UpstreamUnavailableError as exc:
                error = LiveError(detail=str(exc), retry_after=exc.retry_after)
                await websocket.send_text(error.model_dump_json())
                await asyncio.sleep(min(max(exc.retry_after, 1), 30))
                continue
            except RaceNotAvailableError as exc:
                # A missing bundle won't appear mid-connection; tell the
                # client and close normally.
                await websocket.send_text(LiveError(detail=str(exc)).model_dump_json())
                await websocket.close(code=1000)
                return
            await websocket.send_text(update.model_dump_json())
            await asyncio.sleep(settings.live_refresh_interval)
    except WebSocketDisconnect:
        pass
    except Exception as exc:
        logger.exception("Live WebSocket stream failed")
        try:
            await websocket.send_text(LiveError(detail=str(exc)).model_dump_json())
            await websocket.close(code=1011)
        except Exception:
            pass
