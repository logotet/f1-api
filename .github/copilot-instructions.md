# F1 Live Track API — Copilot Instructions

FastAPI backend that exposes simplified, mobile-friendly endpoints over
[FastF1](https://docs.fastf1.dev/) data for an Android live-track visualization
client. Python 3.11.

## Commands

```bash
# Setup
python -m venv .venv
.venv\Scripts\Activate.ps1          # Windows PowerShell (source .venv/bin/activate on *nix)
pip install -r requirements.txt

# Run locally (docs at http://localhost:8000/docs)
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload

# Container / prod parity (serves on 8080, matches Dockerfile & fly.toml)
docker build -t f1-api . ; docker run -p 8080:8080 f1-api

# Deploy (Fly.io)
flyctl deploy
```

There is **no test suite, linter, or formatter configured** in this repo. Do not
invent one; if you add tests, propose the tooling first.

## Architecture

Request → route → service → cache, all async. Layers under `app/`:

- `api/routes/` — thin FastAPI routers, one file per resource
  (`session`, `track`, `drivers`, `live`, `ws`, `races`, `admin`). Routers only
  translate HTTP/WS ↔ service calls and map errors to status codes; **no business
  logic here.**
- `api/dependencies.py` — the single wiring point. Services are process-wide
  singletons via `@lru_cache(maxsize=1)` and injected with FastAPI `Depends`
  (`get_cache`, `get_bundle_store`, `get_f1_service`, `get_telemetry_service`).
- `services/` — all logic. `F1Service` resolves the current session (FastF1) and
  reads track/drivers from bundles; `TelemetryService` produces the simulated
  live feed from a bundle; `bundle_store.py` persists/loads gzipped bundles;
  `bundle_builder.py` builds them (offline only).
- `core/config.py` — `Settings` (pydantic-settings), the single source of config.
- `core/cache.py` — `InMemoryCache`, an async TTL cache.
- `models/schemas.py` — all Pydantic response models. Every route declares
  `response_model=`.

`app/main.py` assembles the app: lifespan-managed background cache-warmer task,
CORS, per-IP rate limiting (slowapi), API-key dependency applied to all data
routers, and the global `UpstreamUnavailableError → 503 + Retry-After` and
`RaceNotAvailableError → 404` handlers.

### Data flow: precomputed bundles

Production serves **all** telemetry from precomputed per-race bundles, because
`livetiming.formula1.com` blocks datacenter IPs. Races are ingested **offline**
(residential IP) and served from disk:

```
scripts/ingest_race.py  →  build_race_bundle()  →  PUT /admin/bundles/{y}/{r}
       (FastF1)                                          │
                                          BundleStore.save → {year}_{round:02d}.json.gz
                                          under settings.bundle_dir (= /data/bundles in prod)
       request-time:  F1Service / TelemetryService  →  BundleStore.load  →  response
```

- `F1Service.get_track_layout` / `get_drivers` read from the bundle
  (`_load_bundle`), **not** FastF1.
- `TelemetryService` builds an in-memory session from the bundle and simulates
  driver motion.
- **The only remaining live FastF1 call is `F1Service.get_current_session`**,
  which resolves the latest completed race from the event schedule. That call is
  what the circuit breaker still protects.
- Missing bundle ⇒ `RaceNotAvailableError` ⇒ 404 (points clients at `/races`).
- **Invariant: the server only consumes bundles; it never builds them.** Bundle
  building lives in `bundle_builder.py` and runs only from `scripts/ingest_race.py`.

## Key conventions

- **Blocking work off the event loop** — dispatch FastF1 calls and gzip/disk I/O
  (`BundleStore.load/save`, `list_races`) with `asyncio.to_thread(...)`. Never
  call them directly in an async function.
- **Circuit breaker for FastF1**: FastF1 enforces ~500 calls/hour. `F1Service`
  wraps its session-resolution call in `_acquire_upstream()` and, on
  `RateLimitExceededError`, trips a breaker that blocks calls for
  `rate_limit_cooldown` (must exceed FastF1's 1h window), then half-opens with a
  single probe. Raise `UpstreamUnavailableError` (carries `retry_after`) for
  outage conditions — rendered globally as `503 + Retry-After`.
- **Route error contract**: routes re-raise `UpstreamUnavailableError` and
  `RaceNotAvailableError` (mapped globally to 503 / 404) and wrap everything else
  as 502. WebSocket handlers emit a `LiveError` frame instead: they keep the
  socket open on `UpstreamUnavailableError`, but close normally (1000) on
  `RaceNotAvailableError`.
- **Caching pattern in services**: build a namespaced key
  (`track:{year}:{round}`, `live:positions:{year}:{round}`, …), `get` from cache,
  compute on miss, `set` with the matching `cache_ttl_*` from settings. On bundle
  upload, `admin.put_bundle` invalidates the built session + all derived keys.
- **Live simulation clock**: `TelemetryService` simulates driver motion by
  traversing per-driver fastest-lap traces from a `monotonic()` origin, staggered
  by grid position. `_lap_number(...)` wraps the lap counter modulo the bundle's
  `total_laps` (when known). `get_live_update(..., origin=...)` uses a
  **per-connection** origin so each WebSocket viewer gets a green-flag start at
  lap 1; personalized (`origin` set) results **bypass the cache**, shared-clock
  (`origin=None`) results are cached.
- **Config**: read everything from `settings`. Env vars use the `F1_` prefix
  (e.g. `F1_API_KEY`, `F1_ADMIN_KEY`, `F1_BUNDLE_DIR`); production secrets via
  `flyctl secrets set`. `require_api_key` is a no-op when `api_key` is unset (local
  dev needs no secret); `/admin` routes are hard-disabled with 403 until
  `admin_key` is set (they write to disk).
- **Normalization**: track and driver-trace coordinates are normalized to
  `[0, 1]` with a *single shared* transform (`_normalize_xy`, applied once in
  `build_race_bundle`) so traces overlay the track exactly. Reuse it; don't
  re-derive scale/padding.
- **FastF1 3.3 compatibility**: in `bundle_builder.py` use the `_pick_driver_laps`
  shim (`pick_drivers` replaced `pick_driver`) and guard NaT with `_is_nat`.
- New endpoints: add a router in `api/routes/`, define its model in
  `models/schemas.py`, and register it in `app/main.py` (add
  `dependencies=_protected` for API-key protection; WS uses `require_ws_api_key`,
  admin uses `require_admin_key`).

## Ingesting races

```bash
# one race → upload to prod (needs F1_ADMIN_KEY)
python scripts/ingest_race.py --race 2026:9 --api-url https://f1-api.fly.dev
# whole season backfill
python scripts/ingest_race.py --season 2024 --api-url https://f1-api.fly.dev
# build bundle files locally without uploading
python scripts/ingest_race.py --season 2024 --out bundles/
```

Already-uploaded races are skipped unless `--force`. Must run from a residential
network (datacenter IPs are blocked by FastF1's livetiming source).
