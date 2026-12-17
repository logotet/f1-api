# F1 Live Track API

FastAPI backend that serves F1 race data (2024 onward) to an Android live-track
visualization client from **precomputed race bundles** — compact gzipped-JSON
artifacts holding a race's track layout, driver info, and per-driver
fastest-lap telemetry traces.

Bundles exist because `livetiming.formula1.com` rejects requests from
datacenter IPs (and FastF1's mirror is empty), so the deployed API can never
fetch telemetry itself. Instead, `scripts/ingest_race.py` runs on a
residential connection, builds a ~120 KiB bundle per race with FastF1, and
uploads it to the API. At runtime the only upstream call left is resolving
the current-race schedule, which works from anywhere.

## Endpoints

| Method | Path                              | Description                                             |
|--------|-----------------------------------|---------------------------------------------------------|
| GET    | `/session/current`                | Year, round, event info for the latest completed GP     |
| GET    | `/races`                          | Races with an ingested bundle (drive search UIs from this) |
| GET    | `/track/{year}/{round}`           | Track centerline normalized to `[0, 1]` + `total_laps`  |
| GET    | `/drivers/{year}/{round}`         | Driver list with number, team, team color               |
| GET    | `/live/positions`                 | Driver `(x, y)` positions (simulated from telemetry)    |
| GET    | `/live/timing`                    | Lap, gap to leader, last lap time                       |
| WS     | `/ws/live`                        | Merged position+timing stream, one frame per 1.5 s      |
| GET    | `/admin/bundles`                  | List ingested bundles (admin key)                       |
| PUT    | `/admin/bundles/{year}/{round}`   | Upload a bundle built by the ingest script (admin key)  |
| GET    | `/health`                         | Liveness probe                                          |

`/live/*` and `/ws/live` accept optional `?year=...&round=...`; without them
the current session is used. Each WebSocket connection gets its **own race
clock**: the race starts at lap 1 when the client connects, and laps wrap at
the real race distance (`total_laps`).

## Authentication

- Data routes require the `X-API-Key` header matching `F1_API_KEY`
  (a no-op while the variable is unset, so local dev needs no key). The
  WebSocket also accepts `?api_key=...` for clients that cannot set headers.
- Admin routes require `X-Admin-Key` matching `F1_ADMIN_KEY` and return 403
  while it is unset. The admin key belongs only on the machine running the
  ingest script — never in a client app.

## Error contract

| Status | Meaning | Client behavior |
|--------|---------|-----------------|
| 404    | Race has no ingested bundle (`{"detail": "race 2023:5 is not available; ..."}`) | Permanent until ingested — don't retry; offer races from `/races` |
| 503    | Temporary upstream issue (schedule resolution only), with `Retry-After` header | Retry after the given seconds |
| 429    | Per-IP rate limit exceeded (default 120 req/min) | Slow down |

The WebSocket emits `{"type": "error", "detail": ..., "retry_after": ...}`
frames instead of failing: with `retry_after` present the outage is temporary
— keep the socket open, updates resume on their own; without it (race not
available) the server closes the socket after the frame. Clients must
dispatch frames on `type` and not assume every frame is an update.

## Ingesting races

```bash
# one race, straight to production (set F1_ADMIN_KEY in the environment,
# or pass --admin-key; the .env file is read by the server, not this script)
python scripts/ingest_race.py --race 2026:9 --api-url https://f1-api.fly.dev

# whole-season backfill (skips races already ingested)
python scripts/ingest_race.py --season 2024 --api-url https://f1-api.fly.dev

# build bundle files locally without uploading
python scripts/ingest_race.py --season 2024 --out bundles/

# re-ingest existing races (e.g. after a bundle format improvement)
python scripts/ingest_race.py --season 2024 --force --api-url ...
```

Run it from a residential network (see intro). It self-throttles against
FastF1's 500 calls/hour limit and tolerates gappy upstream position data by
picking each driver's fastest lap that actually has position samples.
After a race weekend, one `--race` invocation makes the new GP available.

## Run

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
# Linux / macOS
source .venv/bin/activate
# Windows (PowerShell)
.venv\Scripts\Activate.ps1

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start the server
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload

# 4. Give it data: bundles live in .bundles/ — either copy files built with
#    --out, or set F1_ADMIN_KEY and ingest against the local server:
python scripts/ingest_race.py --race 2026:9 --api-url http://127.0.0.1:8000
```

Open the docs at `http://localhost:8000/docs`.

## Postman

A ready-made collection of the frontend-facing endpoints lives in `docs/postman/`. Import `f1-api.postman_collection.json` plus one of the environments (`f1-api.local.postman_environment.json` or `f1-api.production.postman_environment.json`), select the environment, and set `apiKey` if the server has `F1_API_KEY` configured. The WebSocket endpoint (`/ws/live`) can't be exported in collection format — the collection description explains how to connect to it manually.

## Configuration

Environment variables (prefix `F1_`):

| Variable                    | Default            | Description                                      |
|-----------------------------|--------------------|--------------------------------------------------|
| `F1_BUNDLE_DIR`             | `.bundles`         | Race bundle store (`/data/bundles` in prod)      |
| `F1_FASTF1_CACHE_DIR`       | `.fastf1_cache`    | FastF1 disk cache location                       |
| `F1_API_KEY`                | unset              | Data-route auth; auth disabled while unset       |
| `F1_ADMIN_KEY`              | unset              | Admin-route auth; admin routes 403 while unset   |
| `F1_LIVE_REFRESH_INTERVAL`  | `1.5`              | WebSocket send cadence (sec)                     |
| `F1_WARM_INTERVAL`          | `900`              | Background warmer period (sec)                   |
| `F1_RATE_LIMIT_DEFAULT`     | `120/minute`       | Per-client-IP request limit                      |
| `F1_RATE_LIMIT_COOLDOWN`    | `3900`             | Circuit-breaker block after FastF1 rate limit (sec) |
| `F1_CACHE_TTL_SESSION`      | `21600`            | Current session cache TTL (sec)                  |
| `F1_CACHE_TTL_TRACK`        | `86400`            | Track layout cache TTL (sec)                     |
| `F1_CACHE_TTL_DRIVERS`      | `86400`            | Driver list cache TTL (sec)                      |
| `F1_CACHE_TTL_LIVE`         | `1`                | Live position cache TTL (sec)                    |
| `F1_CORS_ORIGINS`           | `["*"]`            | CORS allow-list                                  |
| `F1_LOG_LEVEL`              | `INFO`             | Logging level                                    |

## Deployment (Fly.io)

```bash
fly secrets set F1_API_KEY=<random> F1_ADMIN_KEY=<random>
fly deploy
```

A persistent volume mounted at `/data` holds the bundle store and the FastF1
HTTP cache, so ingested races survive restarts and deploys.

## Notes

- Positions are simulated: each driver traverses their fastest-lap telemetry
  trace (from the bundle) with a per-grid-position phase offset, linearly
  interpolated between samples. Coordinates share the track layout's `[0, 1]`
  normalization, so they overlay exactly.
- The one runtime FastF1 call (current-race schedule) is guarded by a circuit
  breaker with a half-open probe and serves the last-known-good answer during
  outages, so it cannot take the API down.
- The in-memory cache (`app/core/cache.py`) is intentionally minimal. To swap
  in Redis, implement the same async `get/set/delete/clear` interface.
