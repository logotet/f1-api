import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Any, Optional, Tuple

import fastf1
import numpy as np
import pandas as pd
from fastf1.exceptions import RateLimitExceededError

from app.core.cache import InMemoryCache
from app.core.config import settings
from app.models.schemas import (
    Driver,
    DriversResponse,
    SessionInfo,
    TrackLayout,
    TrackPoint,
)

logger = logging.getLogger(__name__)


class UpstreamUnavailableError(RuntimeError):
    """FastF1's upstream is rate-limited (or otherwise blocked); callers should
    fail fast and retry after `retry_after` seconds instead of hitting FastF1."""

    def __init__(self, detail: str, retry_after: int) -> None:
        super().__init__(detail)
        self.retry_after = retry_after


def _safe(series: Any, key: str, default: str = "") -> str:
    try:
        value = series[key]
    except (KeyError, IndexError, TypeError):
        return default
    if value is None:
        return default
    if isinstance(value, float) and np.isnan(value):
        return default
    return str(value)


class F1Service:
    def __init__(self, cache: InMemoryCache) -> None:
        self._cache = cache
        # Circuit breaker (all fields mutated only on the event loop thread):
        # once FastF1's own rate limiter trips, block every upstream call for
        # rate_limit_cooldown, then go half-open and admit a single probe.
        self._blocked_until: float = 0.0  # monotonic
        self._tripped: bool = False
        self._probing: bool = False
        self._last_session_info: Optional[SessionInfo] = None
        settings.fastf1_cache_dir.mkdir(parents=True, exist_ok=True)
        fastf1.Cache.enable_cache(str(settings.fastf1_cache_dir))

    def _acquire_upstream(self) -> None:
        """Gate an upstream FastF1 call. Raises while the breaker is open; in
        the half-open window after cooldown, admits exactly one probe call."""
        remaining = self._blocked_until - time.monotonic()
        if remaining > 0:
            raise UpstreamUnavailableError(
                f"FastF1 upstream rate-limited; retry in ~{int(remaining)}s",
                retry_after=int(remaining) + 1,
            )
        if self._tripped:
            if self._probing:
                raise UpstreamUnavailableError(
                    "FastF1 upstream recovery probe in flight; retry shortly",
                    retry_after=15,
                )
            self._probing = True

    def _upstream_succeeded(self) -> None:
        self._probing = False
        self._tripped = False

    def _upstream_failed(self) -> None:
        # Non-rate-limit failure: free the half-open slot for the next probe.
        self._probing = False

    def _trip_breaker(self, exc: RateLimitExceededError) -> UpstreamUnavailableError:
        self._probing = False
        self._tripped = True
        self._blocked_until = time.monotonic() + settings.rate_limit_cooldown
        logger.warning(
            "FastF1 rate limiter tripped (%s); blocking upstream calls for %ss",
            exc,
            settings.rate_limit_cooldown,
        )
        return UpstreamUnavailableError(
            f"FastF1 upstream rate-limited ({exc}); retry in ~{settings.rate_limit_cooldown}s",
            retry_after=settings.rate_limit_cooldown,
        )

    async def load_session(self, year: int, round_: int, session_type: str = "R"):
        self._acquire_upstream()

        def _load():
            session = fastf1.get_session(year, round_, session_type)
            session.load(telemetry=True, laps=True, weather=False, messages=False)
            return session

        try:
            session = await asyncio.to_thread(_load)
        except RateLimitExceededError as exc:
            raise self._trip_breaker(exc) from exc
        except Exception:
            self._upstream_failed()
            raise
        self._upstream_succeeded()
        return session

    def _stale_session_info_or_raise(self, err: Exception) -> SessionInfo:
        """Serve the last successfully resolved SessionInfo through upstream
        outages; the latest completed race changes at most weekly."""
        if self._last_session_info is not None:
            logger.warning(
                "Current-session resolve unavailable (%s); serving stale info", err
            )
            return self._last_session_info
        raise err

    async def get_current_session(self) -> SessionInfo:
        cached = await self._cache.get("session:current")
        if cached:
            return cached

        def _resolve():
            now = datetime.now(timezone.utc).replace(tzinfo=None)
            year = now.year

            def _latest_completed(target_year: int):
                schedule = fastf1.get_event_schedule(target_year, include_testing=False)
                if "RoundNumber" in schedule.columns:
                    schedule = schedule.sort_values("RoundNumber")
                latest = None
                for _, row in schedule.iterrows():
                    race_date = row.get("Session5Date") if "Session5Date" in row.index else row.get("EventDate")
                    if race_date is None or pd.isna(race_date):
                        continue
                    race_dt = pd.to_datetime(race_date).to_pydatetime()
                    if race_dt.tzinfo is not None:
                        race_dt = race_dt.replace(tzinfo=None)
                    if race_dt <= now:
                        latest = row
                    else:
                        break
                return latest, schedule

            event, _ = _latest_completed(year)
            if event is None:
                # No race finished yet this year — fall back to last race of previous year.
                event, _ = _latest_completed(year - 1)
                if event is not None:
                    year -= 1
            return event, year

        try:
            self._acquire_upstream()
            event, year = await asyncio.to_thread(_resolve)
        except UpstreamUnavailableError as exc:
            return self._stale_session_info_or_raise(exc)
        except RateLimitExceededError as exc:
            err = self._trip_breaker(exc)
            try:
                return self._stale_session_info_or_raise(err)
            except UpstreamUnavailableError:
                raise err from exc
        except Exception as exc:
            self._upstream_failed()
            return self._stale_session_info_or_raise(exc)
        self._upstream_succeeded()
        if event is None:
            return self._stale_session_info_or_raise(
                RuntimeError("No F1 events found for current year")
            )

        info = SessionInfo(
            year=year,
            round=int(event["RoundNumber"]),
            event_name=_safe(event, "EventName"),
            session_type="R",
            session_name="Race",
            location=_safe(event, "Location"),
            country=_safe(event, "Country"),
            start_time_utc=_safe(event, "Session5DateUtc") or _safe(event, "EventDate") or None,
            is_live=False,
        )
        self._last_session_info = info
        await self._cache.set("session:current", info, ttl=settings.cache_ttl_session)
        return info

    async def get_track_layout(self, year: int, round_: int) -> TrackLayout:
        cache_key = f"track:{year}:{round_}"
        cached = await self._cache.get(cache_key)
        if cached:
            return cached

        session = await self.load_session(year, round_, "R")

        def _extract() -> Tuple[list, dict, str]:
            laps = session.laps
            if laps is None or len(laps) == 0:
                raise RuntimeError("No lap data available for this session")
            fastest = laps.pick_fastest()
            tel = fastest.get_telemetry()
            xs = tel["X"].to_numpy(dtype=float)
            ys = tel["Y"].to_numpy(dtype=float)
            points, bounds = _normalize_xy(xs, ys, max_points=600)
            circuit = _safe(session.event, "EventName") or _safe(session.event, "Location")
            return points, bounds, circuit

        points, bounds, circuit_name = await asyncio.to_thread(_extract)
        layout = TrackLayout(
            year=year,
            round=round_,
            circuit_name=circuit_name,
            points=[TrackPoint(x=x, y=y) for x, y in points],
            bounds=bounds,
        )
        await self._cache.set(cache_key, layout, ttl=settings.cache_ttl_track)
        return layout

    async def get_drivers(self, year: int, round_: int) -> DriversResponse:
        cache_key = f"drivers:{year}:{round_}"
        cached = await self._cache.get(cache_key)
        if cached:
            return cached

        session = await self.load_session(year, round_, "R")

        def _extract():
            drivers = []
            for num in session.drivers:
                try:
                    info = session.get_driver(num)
                except Exception as exc:
                    logger.warning("Driver %s lookup failed: %s", num, exc)
                    continue
                color = _safe(info, "TeamColor", "FFFFFF").lstrip("#") or "FFFFFF"
                drivers.append(
                    Driver(
                        driver_id=_safe(info, "Abbreviation", str(num)),
                        number=int(num),
                        abbreviation=_safe(info, "Abbreviation", str(num)),
                        full_name=_safe(info, "FullName"),
                        team=_safe(info, "TeamName"),
                        team_color=color,
                    )
                )
            return drivers

        drivers = await asyncio.to_thread(_extract)
        resp = DriversResponse(year=year, round=round_, drivers=drivers)
        await self._cache.set(cache_key, resp, ttl=settings.cache_ttl_drivers)
        return resp


def _normalize_xy(xs: np.ndarray, ys: np.ndarray, max_points: int = 600) -> Tuple[list, dict]:
    """Normalize raw track coordinates into [0, 1] preserving aspect ratio."""
    x_min, x_max = float(xs.min()), float(xs.max())
    y_min, y_max = float(ys.min()), float(ys.max())
    x_range = max(x_max - x_min, 1e-6)
    y_range = max(y_max - y_min, 1e-6)
    scale = max(x_range, y_range)
    x_pad = (1.0 - x_range / scale) / 2.0
    y_pad = (1.0 - y_range / scale) / 2.0
    nx = (xs - x_min) / scale + x_pad
    ny = (ys - y_min) / scale + y_pad
    step = max(1, len(xs) // max_points)
    points = list(zip(nx[::step].tolist(), ny[::step].tolist()))
    bounds = {"x_min": x_min, "x_max": x_max, "y_min": y_min, "y_max": y_max}
    return points, bounds
