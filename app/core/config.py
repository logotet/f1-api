from pathlib import Path
from typing import List, Optional

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_prefix="F1_", extra="ignore")

    app_name: str = "F1 Live Track API"
    debug: bool = False
    log_level: str = "INFO"

    fastf1_cache_dir: Path = Path(".fastf1_cache")

    # Precomputed race bundles (built by scripts/ingest_race.py). Production
    # serves all telemetry from these; livetiming is unreachable from
    # datacenter IPs.
    bundle_dir: Path = Path(".bundles")

    cache_ttl_session: int = 21600
    cache_ttl_track: int = 86400
    cache_ttl_drivers: int = 86400
    cache_ttl_live: int = 1

    live_refresh_interval: float = 1.5

    # Background warmer: how often to re-check that the current session is
    # resolved and its telemetry prepared. All request-time data is computed
    # on demand, so this only keeps caches warm.
    warm_interval: int = 900

    rate_limit_default: str = "120/minute"

    # Circuit breaker: block ALL FastF1 calls this long after its internal
    # rate limiter ("any API: 500 calls/h") trips. Must exceed FastF1's
    # sliding one-hour window or the first retry re-trips instantly.
    rate_limit_cooldown: int = 3900

    api_key: Optional[str] = None
    # Separate key for bundle uploads; the /admin routes are disabled (403)
    # while this is unset.
    admin_key: Optional[str] = None

    cors_origins: List[str] = ["*"]


settings = Settings()
