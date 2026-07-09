import asyncio
import logging
import time
from typing import Dict, Tuple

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
from app.services.f1_service import F1Service, UpstreamUnavailableError, _safe

logger = logging.getLogger(__name__)


class TelemetryService:
    """Builds per-driver normalized position arrays and serves smoothly interpolated
    positions on every poll. When a real live timing feed is unavailable, drivers
    are simulated by phase-shifted traversal of their fastest-lap telemetry."""

    def __init__(self, cache: InMemoryCache, f1: F1Service) -> None:
        self._cache = cache
        self._f1 = f1
        self._sessions: Dict[str, dict] = {}
        # key -> (monotonic ts, error message) of the last failed load, so a
        # broken session isn't re-loaded on every poll (retry storms trip
        # FastF1's hourly rate limiter).
        self._failures: Dict[str, Tuple[float, str]] = {}
        # Per-session single-flight: held across the whole load+build so
        # concurrent pollers/WS clients share one upstream load instead of
        # stampeding FastF1 while the session is cold.
        self._locks: Dict[str, asyncio.Lock] = {}

    async def prepare(self, year: int, round_: int) -> str:
        key = f"{year}:{round_}"
        lock = self._locks.setdefault(key, asyncio.Lock())
        async with lock:
            return await self._prepare_locked(key, year, round_)

    async def _prepare_locked(self, key: str, year: int, round_: int) -> str:
        if key in self._sessions:
            return key
        # Explicit membership check: time.monotonic() starts near zero on a
        # freshly booted VM, so a (0.0, "") default would read as a failure
        # "just now" and block every load for the first cooldown after boot.
        if key in self._failures:
            failed_at, error = self._failures[key]
            cooldown_left = failed_at + settings.prepare_retry_cooldown - time.monotonic()
            if cooldown_left > 0:
                raise UpstreamUnavailableError(
                    f"session {key} failed recently ({error}); retry in ~{int(cooldown_left)}s",
                    retry_after=int(cooldown_left) + 1,
                )

        try:
            session = await self._f1.load_session(year, round_, "R")
        except UpstreamUnavailableError:
            # The breaker has its own cooldown clock; recording it here too
            # would extend the outage past breaker expiry.
            raise
        except Exception as exc:
            self._failures[key] = (time.monotonic(), str(exc))
            raise

        def _build() -> dict:
            laps = session.laps
            if laps is None or len(laps) == 0:
                raise RuntimeError("No lap data for this session")

            ref = laps.pick_fastest().get_telemetry()
            x_min = float(ref["X"].min())
            x_max = float(ref["X"].max())
            y_min = float(ref["Y"].min())
            y_max = float(ref["Y"].max())
            x_range = max(x_max - x_min, 1e-6)
            y_range = max(y_max - y_min, 1e-6)
            scale = max(x_range, y_range)
            x_pad = (1.0 - x_range / scale) / 2.0
            y_pad = (1.0 - y_range / scale) / 2.0

            per_driver: Dict[str, dict] = {}
            for num in session.drivers:
                try:
                    drv_laps = _pick_driver_laps(laps, num)
                    fastest = drv_laps.pick_fastest()
                    if fastest is None:
                        continue
                    tel = fastest.get_telemetry()
                    xs = tel["X"].to_numpy(dtype=float)
                    ys = tel["Y"].to_numpy(dtype=float)
                    if len(xs) < 2:
                        continue
                    nx = (xs - x_min) / scale + x_pad
                    ny = (ys - y_min) / scale + y_pad
                    speeds = (
                        tel["Speed"].to_numpy(dtype=float)
                        if "Speed" in tel.columns
                        else np.zeros_like(xs)
                    )
                    lap_time = fastest["LapTime"]
                    duration = float(lap_time.total_seconds()) if lap_time is not None and not _is_nat(lap_time) else 90.0
                    info = session.get_driver(num)
                    per_driver[str(num)] = {
                        "abbr": _safe(info, "Abbreviation", str(num)),
                        "team_color": _safe(info, "TeamColor", "FFFFFF").lstrip("#") or "FFFFFF",
                        "x": nx,
                        "y": ny,
                        "speed": speeds,
                        "duration": duration,
                    }
                except Exception as exc:
                    logger.warning("Skipping driver %s telemetry: %s", num, exc)
            if not per_driver:
                raise RuntimeError("No usable driver telemetry")
            return {
                "drivers": per_driver,
                "started_at": time.monotonic(),
                "bounds": {"x_min": x_min, "x_max": x_max, "y_min": y_min, "y_max": y_max},
            }

        try:
            built = await asyncio.to_thread(_build)
        except Exception as exc:
            self._failures[key] = (time.monotonic(), str(exc))
            raise
        self._sessions[key] = built
        self._failures.pop(key, None)
        return key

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

    async def get_live_update(self, year: int, round_: int) -> LiveUpdate:
        """Merged positions + timing snapshot in a single pass, sharing one
        elapsed-time reading so position and timing never disagree. Cached so
        concurrent WebSocket clients share the computation."""
        cache_key = f"live:update:{year}:{round_}"
        cached = await self._cache.get(cache_key)
        if cached:
            return cached

        key = await self.prepare(year, round_)
        track = self._sessions[key]
        elapsed = time.monotonic() - track["started_at"]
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
                    lap=int(effective // duration) + 1,
                    last_lap_time=round(duration, 3),
                    gap_to_leader=f"+{stagger:.3f}s" if grid_pos > 1 else None,
                )
            )
        result = LiveUpdate(
            year=year,
            round=round_,
            timestamp=time.time(),
            interval=settings.live_refresh_interval,
            drivers=drivers,
        )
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
            lap = int(effective // duration) + 1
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


def _pick_driver_laps(laps, num):
    # Compatibility shim: pick_drivers replaced pick_driver in fastf1 3.3.
    if hasattr(laps, "pick_drivers"):
        return laps.pick_drivers([num])
    return laps.pick_driver(num)


def _is_nat(value) -> bool:
    try:
        import pandas as pd

        return bool(pd.isna(value))
    except Exception:
        return value is None
