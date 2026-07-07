from pathlib import Path
from typing import List, Optional

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="F1_", extra="ignore")

    app_name: str = "F1 Live Track API"
    debug: bool = False
    log_level: str = "INFO"

    fastf1_cache_dir: Path = Path(".fastf1_cache")

    cache_ttl_session: int = 3600
    cache_ttl_track: int = 86400
    cache_ttl_drivers: int = 86400
    cache_ttl_live: int = 1

    live_refresh_interval: float = 1.5

    rate_limit_default: str = "120/minute"

    # Circuit breaker: block ALL FastF1 calls this long after its internal
    # rate limiter ("any API: 500 calls/h") trips.
    rate_limit_cooldown: int = 1800
    # Don't retry a failed session load more often than this.
    prepare_retry_cooldown: int = 120

    api_key: Optional[str] = None

    cors_origins: List[str] = ["*"]


settings = Settings()
