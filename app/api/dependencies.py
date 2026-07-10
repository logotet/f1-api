from functools import lru_cache

from app.core.cache import InMemoryCache
from app.core.config import settings
from app.services.bundle_store import BundleStore
from app.services.f1_service import F1Service
from app.services.telemetry_service import TelemetryService


@lru_cache(maxsize=1)
def get_cache() -> InMemoryCache:
    return InMemoryCache()


@lru_cache(maxsize=1)
def get_bundle_store() -> BundleStore:
    return BundleStore(settings.bundle_dir)


@lru_cache(maxsize=1)
def get_f1_service() -> F1Service:
    return F1Service(get_cache(), get_bundle_store())


@lru_cache(maxsize=1)
def get_telemetry_service() -> TelemetryService:
    return TelemetryService(get_cache(), get_bundle_store())
