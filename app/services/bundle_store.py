"""Disk store for precomputed race bundles (see bundle_builder.py).

Bundles live as {year}_{round:02d}.json.gz under settings.bundle_dir — in
production that's the persistent /data volume.
"""
import gzip
import json
import logging
import os
import threading
from pathlib import Path
from typing import List, Optional

logger = logging.getLogger(__name__)

BUNDLE_VERSION = 1


class RaceNotAvailableError(RuntimeError):
    """Requested race has no ingested bundle; ingestion is a manual step
    (scripts/ingest_race.py) because production cannot reach livetiming."""

    def __init__(self, year: int, round_: int) -> None:
        super().__init__(
            f"race {year}:{round_} is not available; see /races for available races"
        )
        self.year = year
        self.round = round_


class BundleValidationError(ValueError):
    pass


def validate_bundle(bundle: dict) -> None:
    if not isinstance(bundle, dict):
        raise BundleValidationError("bundle must be a JSON object")
    if bundle.get("version") != BUNDLE_VERSION:
        raise BundleValidationError(f"unsupported bundle version {bundle.get('version')!r}")
    for field in ("year", "round"):
        if not isinstance(bundle.get(field), int):
            raise BundleValidationError(f"bundle {field} must be an integer")
    track = bundle.get("track")
    if not isinstance(track, dict) or not track.get("points"):
        raise BundleValidationError("bundle track.points missing or empty")
    drivers = bundle.get("drivers")
    if not isinstance(drivers, list) or not drivers:
        raise BundleValidationError("bundle drivers missing or empty")
    for drv in drivers:
        if not isinstance(drv.get("number"), int):
            raise BundleValidationError("driver number must be an integer")
        xs, ys, speeds = drv.get("x"), drv.get("y"), drv.get("speed")
        if not (isinstance(xs, list) and isinstance(ys, list) and isinstance(speeds, list)):
            raise BundleValidationError(f"driver {drv.get('number')} traces must be lists")
        if not (len(xs) == len(ys) == len(speeds)) or len(xs) < 2:
            raise BundleValidationError(
                f"driver {drv.get('number')} traces must be equal-length (>=2)"
            )


class BundleStore:
    def __init__(self, directory: Path) -> None:
        self._dir = directory
        self._dir.mkdir(parents=True, exist_ok=True)
        self._listing: Optional[List[dict]] = None
        # Guards writes and listing rebuilds; callers run us in worker
        # threads via asyncio.to_thread.
        self._lock = threading.Lock()

    def _path(self, year: int, round_: int) -> Path:
        return self._dir / f"{year}_{round_:02d}.json.gz"

    def save(self, bundle: dict) -> None:
        validate_bundle(bundle)
        path = self._path(bundle["year"], bundle["round"])
        tmp = path.with_suffix(".gz.tmp")
        with self._lock:
            with gzip.open(tmp, "wt", encoding="utf-8") as fh:
                json.dump(bundle, fh, separators=(",", ":"))
            os.replace(tmp, path)
            self._listing = None
        logger.info(
            "Stored bundle %s:%s (%s, %.0f KiB)",
            bundle["year"], bundle["round"], bundle.get("event_name"),
            path.stat().st_size / 1024,
        )

    def load(self, year: int, round_: int) -> Optional[dict]:
        path = self._path(year, round_)
        if not path.exists():
            return None
        with gzip.open(path, "rt", encoding="utf-8") as fh:
            return json.load(fh)

    def list_races(self) -> List[dict]:
        with self._lock:
            if self._listing is None:
                races = []
                for path in sorted(self._dir.glob("*.json.gz")):
                    try:
                        with gzip.open(path, "rt", encoding="utf-8") as fh:
                            bundle = json.load(fh)
                        validate_bundle(bundle)
                    except Exception as exc:
                        logger.warning("Skipping unreadable bundle %s: %s", path.name, exc)
                        continue
                    races.append(
                        {
                            "year": bundle["year"],
                            "round": bundle["round"],
                            "event_name": bundle.get("event_name", ""),
                            "location": bundle.get("location", ""),
                            "country": bundle.get("country", ""),
                            "start_time_utc": bundle.get("start_time_utc"),
                        }
                    )
                races.sort(key=lambda r: (r["year"], r["round"]))
                self._listing = races
            return self._listing
