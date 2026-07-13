"""Builds compact per-race bundles from a loaded fastf1 session.

Run from a network where livetiming.formula1.com is reachable (residential
IPs; datacenter IPs are blocked) — see scripts/ingest_race.py. The server
only consumes bundles, it never builds them.
"""
import logging

import numpy as np
import pandas as pd

from app.services.f1_service import _normalize_xy, _safe

logger = logging.getLogger(__name__)

BUNDLE_VERSION = 1
MAX_TRACK_POINTS = 600
MAX_TRACE_POINTS = 800


def build_race_bundle(session, year: int, round_: int) -> dict:
    """Extract everything the API serves for one race: track layout, driver
    info, and per-driver fastest-lap traces normalized into [0, 1] with a
    single shared transform so traces overlay the track exactly."""
    laps = session.laps
    if laps is None or len(laps) == 0:
        raise RuntimeError("No lap data for this session")

    _, ref = _fastest_usable_telemetry(laps, session)
    if ref is None:
        raise RuntimeError("No lap with usable position telemetry in this session")
    xs = ref["X"].to_numpy(dtype=float)
    ys = ref["Y"].to_numpy(dtype=float)
    points, bounds = _normalize_xy(xs, ys, max_points=MAX_TRACK_POINTS)

    x_min, x_max = bounds["x_min"], bounds["x_max"]
    y_min, y_max = bounds["y_min"], bounds["y_max"]
    x_range = max(x_max - x_min, 1e-6)
    y_range = max(y_max - y_min, 1e-6)
    scale = max(x_range, y_range)
    x_pad = (1.0 - x_range / scale) / 2.0
    y_pad = (1.0 - y_range / scale) / 2.0

    drivers = []
    for num in session.drivers:
        try:
            drv_laps = _pick_driver_laps(laps, num)
            fastest, tel = _fastest_usable_telemetry(drv_laps, session)
            if fastest is None:
                continue
            txs = tel["X"].to_numpy(dtype=float)
            tys = tel["Y"].to_numpy(dtype=float)
            speeds = (
                tel["Speed"].to_numpy(dtype=float)
                if "Speed" in tel.columns
                else np.zeros_like(txs)
            )
            step = max(1, len(txs) // MAX_TRACE_POINTS)
            nx = (txs[::step] - x_min) / scale + x_pad
            ny = (tys[::step] - y_min) / scale + y_pad
            speeds = speeds[::step]

            lap_time = fastest["LapTime"]
            duration = (
                float(lap_time.total_seconds())
                if lap_time is not None and not _is_nat(lap_time)
                else 90.0
            )
            info = session.get_driver(num)
            drivers.append(
                {
                    "number": int(num),
                    "abbr": _safe(info, "Abbreviation", str(num)),
                    "full_name": _safe(info, "FullName"),
                    "team": _safe(info, "TeamName"),
                    "team_color": _safe(info, "TeamColor", "FFFFFF").lstrip("#") or "FFFFFF",
                    "duration": round(duration, 3),
                    "x": [round(float(v), 5) for v in nx],
                    "y": [round(float(v), 5) for v in ny],
                    "speed": [round(float(v), 1) for v in speeds],
                }
            )
        except Exception as exc:
            logger.warning("Skipping driver %s telemetry: %s", num, exc)
    if not drivers:
        raise RuntimeError("No usable driver telemetry")

    try:
        total_laps = int(session.total_laps)
    except Exception:
        total_laps = None

    event = session.event
    return {
        "version": BUNDLE_VERSION,
        "year": year,
        "round": round_,
        "total_laps": total_laps,
        "event_name": _safe(event, "EventName"),
        "location": _safe(event, "Location"),
        "country": _safe(event, "Country"),
        "start_time_utc": _safe(event, "Session5DateUtc") or _safe(event, "EventDate") or None,
        "track": {
            "circuit_name": _safe(event, "EventName") or _safe(event, "Location"),
            "points": [[round(float(x), 5), round(float(y), 5)] for x, y in points],
            "bounds": bounds,
        },
        "drivers": drivers,
    }


MIN_POS_SAMPLES = 50


def _fastest_usable_telemetry(laps, session, max_candidates: int = 12):
    """Telemetry of the fastest lap that actually has position data.

    Position data can be partial or gappy upstream (e.g. Monaco 2026 has a
    sparse feed with hour-long holes), so windowing doesn't work — count the
    position samples that fall inside each candidate lap instead, keep the
    well-covered ones, and try them in ascending LapTime order.
    """
    pos_data = getattr(session, "pos_data", None) or {}

    def _pos_samples(row) -> int:
        try:
            df = pos_data.get(str(row.get("DriverNumber", "")))
            start = row.get("LapStartDate")
            lap_time = row.get("LapTime")
            if df is None or len(df) == 0 or "Date" not in df.columns:
                return 0
            if pd.isna(start) or pd.isna(lap_time):
                return 0
            end = start + lap_time
            return int(((df["Date"] >= start) & (df["Date"] <= end)).sum())
        except Exception:
            return 0

    try:
        candidates = laps[laps["LapTime"].notna()]
        covered = candidates[candidates.apply(_pos_samples, axis=1) >= MIN_POS_SAMPLES]
        if len(covered) > 0:
            candidates = covered
        candidates = candidates.sort_values("LapTime")
    except Exception:
        candidates = laps
    for i in range(min(len(candidates), max_candidates)):
        lap = candidates.iloc[i]
        try:
            tel = lap.get_telemetry()
        except Exception:
            continue
        if len(tel) >= 2 and "X" in tel.columns and "Y" in tel.columns:
            return lap, tel
    return None, None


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
