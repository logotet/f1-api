from typing import Optional

from fastapi import Header, HTTPException, status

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
