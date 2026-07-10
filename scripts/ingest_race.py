"""Build compact race bundles locally and upload them to the API.

Livetiming.formula1.com blocks datacenter IPs, so production can never fetch
telemetry itself — run this from a residential network. Examples:

    # one race, upload to production
    python scripts/ingest_race.py --race 2026:9 --api-url https://f1-api.fly.dev

    # whole-season backfill
    python scripts/ingest_race.py --season 2024 --api-url https://f1-api.fly.dev

    # build bundle files locally without uploading
    python scripts/ingest_race.py --season 2024 --out bundles/

The admin key is read from --admin-key or the F1_ADMIN_KEY environment
variable. Already-uploaded races are skipped unless --force is given.
"""
import argparse
import gzip
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import fastf1  # noqa: E402
import pandas as pd  # noqa: E402
import requests  # noqa: E402
from fastf1.exceptions import RateLimitExceededError  # noqa: E402

from app.services.bundle_builder import build_race_bundle  # noqa: E402

logging.basicConfig(level="INFO", format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ingest")

RATE_LIMIT_SLEEP = 900  # seconds to wait when fastf1's hourly budget is spent


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--race", action="append", default=[], metavar="YEAR:ROUND",
                        help="single race, e.g. 2026:9 (repeatable)")
    parser.add_argument("--season", action="append", default=[], type=int,
                        help="every completed race of a season (repeatable)")
    parser.add_argument("--api-url", default="http://127.0.0.1:8000",
                        help="API base URL to upload to")
    parser.add_argument("--admin-key", default=os.environ.get("F1_ADMIN_KEY"),
                        help="X-Admin-Key value (default: env F1_ADMIN_KEY)")
    parser.add_argument("--out", type=Path, default=None,
                        help="write bundle files to this directory instead of uploading")
    parser.add_argument("--force", action="store_true",
                        help="re-ingest races the API already has")
    parser.add_argument("--cache", type=Path, default=Path(".fastf1_cache"),
                        help="fastf1 cache directory")
    args = parser.parse_args()
    if not args.race and not args.season:
        parser.error("give at least one --race or --season")
    if args.out is None and not args.admin_key:
        parser.error("uploading requires --admin-key or F1_ADMIN_KEY (or use --out)")
    return args


def completed_rounds(year: int) -> list:
    schedule = fastf1.get_event_schedule(year, include_testing=False)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rounds = []
    for _, row in schedule.sort_values("RoundNumber").iterrows():
        race_date = row.get("Session5Date") if "Session5Date" in row.index else row.get("EventDate")
        if race_date is None or pd.isna(race_date):
            continue
        race_dt = pd.to_datetime(race_date).to_pydatetime()
        if race_dt.tzinfo is not None:
            race_dt = race_dt.replace(tzinfo=None)
        if race_dt <= now:
            rounds.append(int(row["RoundNumber"]))
    return rounds


def existing_races(api_url: str, admin_key: str) -> set:
    resp = requests.get(
        f"{api_url}/admin/bundles", headers={"X-Admin-Key": admin_key}, timeout=30
    )
    resp.raise_for_status()
    return {(race["year"], race["round"]) for race in resp.json()["races"]}


def load_session_throttled(year: int, round_: int):
    while True:
        try:
            session = fastf1.get_session(year, round_, "R")
            session.load(telemetry=True, laps=True, weather=False, messages=False)
            return session
        except RateLimitExceededError as exc:
            logger.warning("fastf1 rate limit hit (%s); sleeping %ss", exc, RATE_LIMIT_SLEEP)
            time.sleep(RATE_LIMIT_SLEEP)


def upload(api_url: str, admin_key: str, bundle: dict) -> None:
    payload = gzip.compress(json.dumps(bundle, separators=(",", ":")).encode())
    resp = requests.put(
        f"{api_url}/admin/bundles/{bundle['year']}/{bundle['round']}",
        data=payload,
        headers={"X-Admin-Key": admin_key, "Content-Type": "application/json"},
        timeout=120,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"upload failed ({resp.status_code}): {resp.text[:300]}")
    logger.info("Uploaded %s:%s (%.0f KiB)", bundle["year"], bundle["round"], len(payload) / 1024)


def main() -> int:
    args = parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)
    fastf1.Cache.enable_cache(str(args.cache))

    targets = []
    for spec in args.race:
        year, _, round_ = spec.partition(":")
        targets.append((int(year), int(round_)))
    for year in args.season:
        targets.extend((year, rnd) for rnd in completed_rounds(year))
    targets = sorted(set(targets))

    skip = set()
    if args.out is None and not args.force:
        skip = existing_races(args.api_url, args.admin_key)

    failed = []
    for year, round_ in targets:
        if (year, round_) in skip:
            logger.info("Skipping %s:%s (already ingested)", year, round_)
            continue
        logger.info("Loading %s round %s ...", year, round_)
        try:
            session = load_session_throttled(year, round_)
            bundle = build_race_bundle(session, year, round_)
        except Exception as exc:
            logger.error("Failed to build %s:%s: %s", year, round_, exc)
            failed.append((year, round_))
            continue
        if args.out is not None:
            args.out.mkdir(parents=True, exist_ok=True)
            path = args.out / f"{year}_{round_:02d}.json.gz"
            path.write_bytes(gzip.compress(json.dumps(bundle, separators=(",", ":")).encode()))
            logger.info("Wrote %s (%.0f KiB)", path, path.stat().st_size / 1024)
        else:
            try:
                upload(args.api_url, args.admin_key, bundle)
            except Exception as exc:
                logger.error("Failed to upload %s:%s: %s", year, round_, exc)
                failed.append((year, round_))

    if failed:
        logger.error("Done with %d failure(s): %s", len(failed), failed)
        return 1
    logger.info("Done: %d race(s) processed", len(targets) - len(skip & set(targets)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
