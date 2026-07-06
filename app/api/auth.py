from typing import Optional

from fastapi import Header, HTTPException, WebSocket, WebSocketException, status

from app.core.config import settings


async def require_api_key(x_api_key: Optional[str] = Header(default=None)) -> None:
    """Reject the request unless X-API-Key matches settings.api_key.

    If no api_key is configured, the dependency is a no-op so local development
    works without setting a secret. In production, set F1_API_KEY via
    `flyctl secrets set F1_API_KEY=<random>` to enforce auth.
    """
    expected = settings.api_key
    if not expected:
        return
    if x_api_key != expected:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="invalid api key")


async def require_ws_api_key(websocket: WebSocket) -> None:
    """WebSocket counterpart of require_api_key.

    Accepts the key from the X-API-Key handshake header, or from an `api_key`
    query parameter as a fallback for clients/CLIs that cannot set headers.
    No-op when no api_key is configured.
    """
    expected = settings.api_key
    if not expected:
        return
    supplied = websocket.headers.get("x-api-key") or websocket.query_params.get("api_key")
    if supplied != expected:
        raise WebSocketException(code=status.WS_1008_POLICY_VIOLATION, reason="invalid api key")
