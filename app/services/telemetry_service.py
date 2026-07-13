import asyncio
import logging
import time
from typing import Dict, Optional, Tuple

import numpy as np

from app.core.cache import InMemoryCache
from app.core.config import settings
from app.models.schemas import (
    DriverPosition,
    DriverTiming,
    LiveDriverState,
    LivePositions,
    LiveTimingResponse,
    LiveUpdate,
)
from app.services.bundle_store import BundleStore, RaceNotAvailableError

logger = logging.getLogger(__name__)


class TelemetryService:
    """Serves smoothly interpolated driver positions from precomputed race
    bundles: drivers are simulated by phase-shifted traversal of their
    fastest-lap telemetry traces."""

    def __init__(self, cache: InMemoryCache, store: BundleStore) -> None:
        self._cache = cache
        self._store = store
        self._sessions: Dict[str, dict] = {}
        # Per-session single-flight so concurrent pollers/WS clients share
        # one bundle load+build.
        self._locks: Dict[str, asyncio.Lock] = {}

    async def prepare(self, year: int, round_: int) -> str:
        key = f"{year}:{round_}"
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            if key in self._sessions:
                return key
            bundle = await asyncio.to_thread(self._store.load, year, round_)
            if bundle is None:
                raise RaceNotAvailableError(year, round_)
            self._sessions[key] = _session_from_bundle(bundle)
            return key

    async def invalidate(self, year: int, round_: int) -> None:
        """Drop the built session so a re-ingested bundle is picked up."""
        key = f"{year}:{round_}"
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            self._sessions.pop(key, None)

    async def get_live_positions(self, year: int, round_: int) -> LivePositions:
        cache_key = f"live:positions:{year}:{round_}"
        cached = await self._cache.get(cache_key)
        if cached:
            return cached

        key = await self.prepare(year, round_)
        track = self._sessions[key]
        elapsed = time.monotonic() - track["started_at"]
        positions = []
        for grid_pos, (num, drv) in enumerate(track["drivers"].items()):
            stagger = grid_pos * 1.2
            t = max(0.0, elapsed - stagger)
            x, y, speed = _interpolate(drv, t)
            positions.append(
                DriverPosition(
                    driver_id=drv["abbr"],
                    number=int(num),
                    x=round(x, 5),
                    y=round(y, 5),
                    speed=round(float(speed), 1),
                )
            )
        result = LivePositions(year=year, round=round_, timestamp=time.time(), positions=positions)
        await self._cache.set(cache_key, result, ttl=settings.cache_ttl_live)
        return result

    async def get_live_update(
        self, year: int, round_: int, origin: Optional[float] = None
    ) -> LiveUpdate:
        """Merged positions + timing snapshot in a single pass, sharing one
        elapsed-time reading so position and timing never disagree. Cached so
        concurrent WebSocket clients share the computation — unless `origin`
        (a monotonic timestamp) personalizes the race clock, giving that
        caller its own green flag; personalized results bypass the cache."""
        cache_key = f"live:update:{year}:{round_}"
        if origin is None:
            cached = await self._cache.get(cache_key)
            if cached:
                return cached

        key = await self.prepare(year, round_)
        track = self._sessions[key]
        elapsed = time.monotonic() - (track["started_at"] if origin is None else origin)
        total_laps = track.get("total_laps")
        drivers = []
        for grid_pos, (num, drv) in enumerate(track["drivers"].items(), start=1):
            stagger = (grid_pos - 1) * 1.2
            effective = max(0.0, elapsed - stagger)
            duration = drv["duration"] or 90.0
            x, y, speed = _interpolate(drv, effective)
            drivers.append(
                LiveDriverState(
                    driver_id=drv["abbr"],
                    number=int(num),
                    x=round(x, 5),
                    y=round(y, 5),
                    speed=round(float(speed), 1),
                    position=grid_pos,
                    lap=_lap_number(effective, duration, total_laps),
                    last_lap_time=round(duration, 3),
                    gap_to_leader=f"+{stagger:.3f}s" if grid_pos > 1 else None,
                )
            )
        result = LiveUpdate(
            year=year,
            round=round_,
            timestamp=time.time(),
            interval=settings.live_refresh_interval,
            total_laps=total_laps,
            drivers=drivers,
        )
        if origin is None:
            await self._cache.set(cache_key, result, ttl=settings.cache_ttl_live)
        return result

    async def get_live_timing(self, year: int, round_: int) -> LiveTimingResponse:
        key = await self.prepare(year, round_)
        track = self._sessions[key]
        elapsed = time.monotonic() - track["started_at"]
        timings = []
        for grid_pos, (num, drv) in enumerate(track["drivers"].items(), start=1):
            stagger = (grid_pos - 1) * 1.2
            duration = drv["duration"] or 90.0
            effective = max(0.0, elapsed - stagger)
            lap = _lap_number(effective, duration, track.get("total_laps"))
            gap = f"+{stagger:.3f}s" if grid_pos > 1 else None
            timings.append(
                DriverTiming(
                    driver_id=drv["abbr"],
                    number=int(num),
                    position=grid_pos,
                    lap=lap,
                    last_lap_time=round(duration, 3),
                    gap_to_leader=gap,
                )
            )
        return LiveTimingResponse(year=year, round=round_, timestamp=time.time(), timing=timings)


def _session_from_bundle(bundle: dict) -> dict:
    """Map a bundle onto the in-memory session shape the simulation runs on."""
    per_driver: Dict[str, dict] = {}
    for drv in bundle["drivers"]:
        per_driver[str(drv["number"])] = {
            "abbr": drv["abbr"],
            "team_color": drv.get("team_color", "FFFFFF"),
            "x": np.asarray(drv["x"], dtype=float),
            "y": np.asarray(drv["y"], dtype=float),
            "speed": np.asarray(drv["speed"], dtype=float),
            "duration": float(drv.get("duration") or 90.0),
        }
    return {
        "drivers": per_driver,
        "started_at": time.monotonic(),
        "bounds": bundle["track"]["bounds"],
        "total_laps": bundle.get("total_laps"),
    }


def _lap_number(effective: float, duration: float, total_laps: Optional[int]) -> int:
    """1-based lap counter, wrapping at the real race distance when known."""
    laps_done = int(effective // duration)
    if total_laps:
        return laps_done % total_laps + 1
    return laps_done + 1


def _interpolate(drv: dict, elapsed: float) -> Tuple[float, float, float]:
    n = len(drv["x"])
    if n == 0:
        return 0.0, 0.0, 0.0
    duration = drv["duration"] or 90.0
    phase = (elapsed % duration) / duration
    idx = phase * (n - 1)
    i = int(idx)
    frac = idx - i
    j = (i + 1) % n
    x = drv["x"][i] * (1.0 - frac) + drv["x"][j] * frac
    y = drv["y"][i] * (1.0 - frac) + drv["y"][j] * frac
    speed = drv["speed"][i] * (1.0 - frac) + drv["speed"][j] * frac
    return float(x), float(y), float(speed)

