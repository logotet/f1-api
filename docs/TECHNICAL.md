# F1 Live Track API — Technical Documentation

Backend service that transforms Formula 1 timing/telemetry data (via
[FastF1](https://docs.fastf1.dev/)) into compact, normalized, mobile-friendly
payloads for an Android live-track visualization client.

- **Language / runtime:** Python 3.11
- **Framework:** FastAPI (ASGI, served by Uvicorn)
- **Upstream data:** FastF1 (which reads from the Ergast API and the F1
  livetiming feed)
- **Deployment:** Docker image on [Fly.io](https://fly.io) (`fra` region)

---

## Table of contents

1. [System overview](#1-system-overview)
2. [Directory layout](#2-directory-layout)
3. [Application bootstrap (`app/main.py`)](#3-application-bootstrap-appmainpy)
4. [Configuration (`app/core/config.py`)](#4-configuration-appcoreconfigpy)
5. [Caching (`app/core/cache.py`)](#5-caching-appcorecachepy)
6. [Dependency injection (`app/api/dependencies.py`)](#6-dependency-injection-appapidependenciespy)
7. [Domain services](#7-domain-services)
8. [HTTP & WebSocket API](#8-http--websocket-api)
9. [Data models (`app/models/schemas.py`)](#9-data-models-appmodelsschemaspy)
10. [Resilience: circuit breaker & rate limiting](#10-resilience-circuit-breaker--rate-limiting)
11. [Coordinate normalization](#11-coordinate-normalization)
12. [Data serving: bundles & offline ingest](#12-data-serving-bundles--offline-ingest)
13. [Security](#13-security)
14. [Deployment & operations](#14-deployment--operations)
15. [Local development](#15-local-development)
16. [Known gaps / TODO](#16-known-gaps--todo)

---

## 1. System overview

The service exposes a small set of read endpoints that an Android client polls
(HTTP) or subscribes to (WebSocket) to render a live-track visualization: the
circuit outline, the driver roster, and each driver's animated position and
timing.

Because a genuine real-time telemetry feed is not reliably reachable from
datacenter IPs, driver motion is **simulated**: each driver traverses their
own fastest-lap telemetry trace, phase-shifted by grid position, with linear
interpolation between samples. The result looks like a live race replay.

High-level request flow:

```
Client ──HTTP/WS──▶ Route (app/api/routes/*)
                        │  (thin: validate, delegate, map errors)
                        ▼
                    Service (app/services/*)
                        │  (business logic, data access)
                        ├──▶ InMemoryCache (app/core/cache.py)   [TTL read/write]
                        ├──▶ BundleStore (bundle files)          [via asyncio.to_thread]
                        └──▶ FastF1 (current-session only)       [via asyncio.to_thread]
```

Every layer is `async`. All blocking work (FastF1 network/parse, gzip disk I/O)
is dispatched to a thread pool with `asyncio.to_thread(...)` so the event loop
stays responsive. In production, the **only** live FastF1 call is resolving the
current session; all track/driver/telemetry data comes from precomputed bundles
(see [§12](#12-data-serving-bundles--offline-ingest)).

---

## 2. Directory layout

```
app/
├── main.py                     # ASGI app assembly, middleware, lifespan, /health
├── api/
│   ├── auth.py                 # X-API-Key dependencies (HTTP + WebSocket)
│   ├── dependencies.py         # Singleton service providers (DI wiring)
│   └── routes/
│       ├── session.py          # GET /session/current
│       ├── track.py            # GET /track/{year}/{round}
│       ├── drivers.py          # GET /drivers/{year}/{round}
│       ├── live.py             # GET /live/positions, /live/timing
│       ├── races.py            # GET /races  (ingested bundles)
│       ├── admin.py            # GET/PUT /admin/bundles/... (X-Admin-Key)
│       └── ws.py               # WS  /ws/live
├── core/
│   ├── config.py               # Settings (pydantic-settings, F1_* env)
│   └── cache.py                # InMemoryCache (async TTL)
├── models/
│   └── schemas.py              # All Pydantic request/response models
└── services/
    ├── f1_service.py           # Current-session (FastF1), track/drivers from bundles, circuit breaker
    ├── telemetry_service.py    # Simulated live positions/timing from bundles
    ├── bundle_builder.py       # Offline: build compact per-race bundle
    └── bundle_store.py         # Disk store for gzipped bundles

scripts/
└── ingest_race.py   # Offline: build bundles from FastF1 and upload to /admin

Dockerfile        # python:3.11-slim, serves on :8080
fly.toml          # Fly.io app config, /data volume mount
requirements.txt  # Pinned minimum versions
```

---

## 3. Application bootstrap (`app/main.py`)

`main.py` is the composition root. In order, it:

1. **Configures logging** from `settings.log_level`.
2. **Defines the lifespan** (`lifespan` async context manager):
   - Ensures the FastF1 cache directory exists.
   - Launches the background **cache-warmer loop** as an asyncio task.
   - On shutdown, cancels and awaits that task cleanly.
3. **Builds the rate limiter** (`slowapi.Limiter`) keyed by real client IP
   (`_client_ip`), with `settings.rate_limit_default` as the default limit.
4. **Instantiates `FastAPI(title=..., lifespan=lifespan)`** and registers:
   - `RateLimitExceeded` handler + `SlowAPIMiddleware`.
   - A global exception handler mapping `UpstreamUnavailableError → 503` with a
     `Retry-After` header.
   - A global exception handler mapping `RaceNotAvailableError → 404`.
   - `CORSMiddleware` using `settings.cors_origins`.
5. **Includes routers.** The data routers (`session`, `track`, `drivers`,
   `live`, `races`) are mounted with `dependencies=[Depends(require_api_key)]`.
   The `admin` router carries its own `require_admin_key` dependency, and the
   WebSocket router (`ws`) is mounted **without** the API-key dependency because
   `Header` dependencies don't apply to WebSocket routes — it authenticates
   itself via `require_ws_api_key`.
6. **Adds `GET /health`** — an unauthenticated liveness probe returning
   `{"status": "ok"}`.

### The cache-warmer loop (`_cache_warmer_loop`)

A single long-lived background task that periodically:

- resolves the current session (`F1Service.get_current_session`), and
- prepares its bundle-backed telemetry (`TelemetryService.prepare`),

so that the first real client request hits warm caches. Key behaviors:

- **Exponential backoff on failure** (30s → doubling → 900s cap) to avoid
  hammering FastF1 and tripping its hourly rate limiter.
- If the failure is an `UpstreamUnavailableError`, it respects
  `exc.retry_after` as a floor for the delay.
- **`RaceNotAvailableError` is treated as non-fatal** — it just means the current
  race hasn't been ingested yet. It's logged once (`missing_logged` flag) and the
  loop sleeps `settings.warm_interval` without backing off.
- Re-raises `asyncio.CancelledError` so shutdown is prompt.
- On success, resets backoff and sleeps `settings.warm_interval` (default 900s).

> Note: all request-time data is computed on demand; the warmer only keeps the
> current-session resolution and its bundle-backed session hot.

---

## 4. Configuration (`app/core/config.py`)

Configuration is a single `pydantic_settings.BaseSettings` subclass exported as
the module-level singleton `settings`. Environment variables use the **`F1_`
prefix** and may also be supplied via a `.env` file (`extra="ignore"`).

| Setting | Env var | Default | Meaning |
|---|---|---|---|
| `app_name` | `F1_APP_NAME` | `F1 Live Track API` | Display name / log tag |
| `debug` | `F1_DEBUG` | `False` | Debug flag |
| `log_level` | `F1_LOG_LEVEL` | `INFO` | Root logging level |
| `fastf1_cache_dir` | `F1_FASTF1_CACHE_DIR` | `.fastf1_cache` | FastF1 disk cache |
| `bundle_dir` | `F1_BUNDLE_DIR` | `.bundles` | Precomputed race bundles |
| `cache_ttl_session` | `F1_CACHE_TTL_SESSION` | `21600` | Current-session TTL (s) |
| `cache_ttl_track` | `F1_CACHE_TTL_TRACK` | `86400` | Track layout TTL (s) |
| `cache_ttl_drivers` | `F1_CACHE_TTL_DRIVERS` | `86400` | Driver list TTL (s) |
| `cache_ttl_live` | `F1_CACHE_TTL_LIVE` | `1` | Live position/update TTL (s) |
| `live_refresh_interval` | `F1_LIVE_REFRESH_INTERVAL` | `1.5` | WS push interval (s) |
| `warm_interval` | `F1_WARM_INTERVAL` | `900` | Cache-warmer re-check period (s) |
| `rate_limit_default` | `F1_RATE_LIMIT_DEFAULT` | `120/minute` | Per-IP request limit |
| `rate_limit_cooldown` | `F1_RATE_LIMIT_COOLDOWN` | `3900` | Breaker open duration (s) |
| `api_key` | `F1_API_KEY` | `None` | Data-route API key (no-op if unset) |
| `admin_key` | `F1_ADMIN_KEY` | `None` | Bundle-upload key (admin disabled if unset) |
| `cors_origins` | `F1_CORS_ORIGINS` | `["*"]` | CORS allow-list |

**Design intent:** unset secrets degrade gracefully to open/no-op so local
development requires no configuration; production sets secrets via
`flyctl secrets set`. `rate_limit_cooldown` (65 min) intentionally exceeds
FastF1's sliding one-hour rate window so the first post-cooldown probe doesn't
instantly re-trip.

---

## 5. Caching (`app/core/cache.py`)

`InMemoryCache` is an `async` TTL key-value store backed by a `dict` and guarded
by an `asyncio.Lock`.

```python
async def get(key) -> Optional[Any]      # returns None on miss or expiry (lazy eviction)
async def set(key, value, ttl=None)      # ttl=None/0 ⇒ no expiry
async def delete(key)
async def clear()
```

- Entries are `(expiry_epoch, value)`; expired entries are evicted lazily on
  read.
- It stores **fully-built Pydantic model instances**, not serialized JSON — the
  cache sits in front of the expensive compute, and FastAPI serializes on the
  way out.
- **Swap surface:** the docstring and design treat this interface
  (`get/set/delete/clear`) as the contract. A Redis-backed implementation with
  the same async signatures can be dropped in via `dependencies.get_cache`.

### Cache key namespaces

| Key pattern | Producer | TTL |
|---|---|---|
| `session:current` | `F1Service.get_current_session` | `cache_ttl_session` |
| `track:{year}:{round}` | `F1Service.get_track_layout` | `cache_ttl_track` |
| `drivers:{year}:{round}` | `F1Service.get_drivers` | `cache_ttl_drivers` |
| `live:positions:{year}:{round}` | `TelemetryService.get_live_positions` | `cache_ttl_live` |
| `live:update:{year}:{round}` | `TelemetryService.get_live_update` (shared clock only) | `cache_ttl_live` |

The short `cache_ttl_live=1s` collapses bursts of concurrent pollers/WebSocket
clients onto a single computation per second. `get_live_update` **bypasses this
cache entirely when called with a personalized `origin`** (per-connection race
clock — see [§7.2](#72-telemetryservice-servicestelemetry_servicepy)).

---

## 6. Dependency injection (`app/api/dependencies.py`)

Services are **process-wide singletons** created lazily via
`functools.lru_cache(maxsize=1)` and injected into routes with FastAPI
`Depends`:

```python
get_cache()             -> InMemoryCache
get_bundle_store()      -> BundleStore(settings.bundle_dir)
get_f1_service()        -> F1Service(get_cache(), get_bundle_store())
get_telemetry_service() -> TelemetryService(get_cache(), get_bundle_store())
```

This gives a single shared cache, a single `BundleStore`, and a single stateful
`F1Service` (whose circuit breaker must be shared across all requests). Because
`lru_cache` memoizes, every `Depends(get_f1_service)` resolves to the same
instance. Both `F1Service` and `TelemetryService` read race data through the
shared `BundleStore`.

---

## 7. Domain services

### 7.1 `F1Service` (`services/f1_service.py`)

Resolves the current session from FastF1, serves track/driver data from
precomputed bundles, and owns the FastF1 circuit breaker. It is **stateful**
(breaker fields, last-known session) and therefore a singleton. Constructed with
`(cache, store: BundleStore)`.

Public methods:

| Method | Returns | Source | Notes |
|---|---|---|---|
| `get_current_session()` | `SessionInfo` | FastF1 (schedule) | Resolves the latest **completed** race; cached; serves stale on outage; the only live upstream call |
| `get_track_layout(year, round_)` | `TrackLayout` | Bundle | Normalized `[0,1]` centerline from `bundle["track"]` |
| `get_drivers(year, round_)` | `DriversResponse` | Bundle | Number, abbreviation, name, team, team color from `bundle["drivers"]` |

Key implementation details:

- **`_load_bundle(year, round_)`** loads the bundle via
  `asyncio.to_thread(store.load, …)` and raises `RaceNotAvailableError` if absent.
  `get_track_layout`/`get_drivers` build their responses purely from bundle data —
  **they never touch FastF1.**
- **`_safe(series, key, default)`** — defensive accessor for pandas rows that
  swallows `KeyError`/`IndexError`/`TypeError`, `None`, and `NaN`, returning a
  string default. Used when reading the FastF1 schedule.
- **Current-session resolution** (`get_current_session._resolve`) walks the
  event schedule (sorted by `RoundNumber`), picks the last race whose
  `Session5Date`/`EventDate` is `<= now (UTC, naive)`, and falls back to the
  previous season's final race if none has completed yet this year. This is the
  only method gated by `_acquire_upstream()` / the circuit breaker.
- **Stale-serve fallback** (`_stale_session_info_or_raise`) — the "current race"
  changes at most weekly, so on any upstream failure the last successfully
  resolved `SessionInfo` is returned rather than erroring.
- FastF1's cache is enabled in `__init__` via
  `fastf1.Cache.enable_cache(settings.fastf1_cache_dir)`.

### 7.2 `TelemetryService` (`services/telemetry_service.py`)

Produces the simulated live feed from bundles. Holds prepared per-race sessions
in memory and uses **per-race single-flight locks** so concurrent
pollers/WebSocket clients share one bundle load + build. Constructed with
`(cache, store: BundleStore)`.

| Method | Returns | Purpose |
|---|---|---|
| `prepare(year, round_)` | `str` (session key) | Load a bundle and build the in-memory session once (single-flight); raises `RaceNotAvailableError` if the bundle is missing |
| `invalidate(year, round_)` | — | Drop a built session so a re-ingested bundle is picked up |
| `get_live_positions(year, round_)` | `LivePositions` | `(x, y, speed)` per driver (shared clock, cached) |
| `get_live_timing(year, round_)` | `LiveTimingResponse` | position/lap/gap per driver (shared clock) |
| `get_live_update(year, round_, origin=None)` | `LiveUpdate` | Merged positions+timing (WS payload). `origin` personalizes the race clock and bypasses the cache |

`_session_from_bundle(bundle)` maps the bundle onto the in-memory shape the
simulation runs on: a `started_at` monotonic origin, `total_laps`, and, per
driver, numpy `x`/`y`/`speed` arrays plus lap `duration`.

Simulation model:

- Each prepared session records `started_at` (a `time.monotonic()` origin),
  `total_laps`, and a per-driver dict of `x`, `y`, `speed` arrays plus lap
  `duration`.
- `elapsed = monotonic() - started_at`.
- Each driver is **staggered** by grid position (`stagger = grid_pos * 1.2s`) to
  spread the field out around the track.
- **`_interpolate(drv, elapsed)`** computes `phase = (elapsed % duration) /
  duration`, indexes into the trace, and linearly interpolates between the two
  bracketing samples (wrapping at the lap boundary) — yielding smooth motion.
- **`_lap_number(effective, duration, total_laps)`** gives a 1-based lap counter
  that wraps modulo `total_laps` when the real race distance is known (falls back
  to an ever-increasing counter when `total_laps` is `None`, e.g. bundles ingested
  before lap counts were captured).
- `get_live_update` computes positions and timing from **one shared `elapsed`
  reading** so a driver's rendered position and reported lap/gap never disagree.
- **Per-connection race clock:** when `get_live_update` is passed an `origin`
  (a monotonic timestamp), `elapsed` is measured from that origin instead of the
  session's shared `started_at`. This lets each WebSocket viewer see a green-flag
  start at lap 1. Personalized results are **not cached** (each caller has its own
  clock); the shared-clock path (`origin=None`, used by polling routes) still
  caches under `live:update:{year}:{round}`.

### 7.3 `bundle_builder.py` (offline)

`build_race_bundle(session, year, round_)` extracts everything the API serves
for one race into a plain dict:

- Track centerline (fastest lap of the session), normalized via `_normalize_xy`
  to ≤`MAX_TRACK_POINTS` (600).
- The **shared** `(x_min, scale, x_pad, …)` transform derived from that track is
  reused for every driver trace so traces overlay the track exactly.
- Per driver: fastest-lap `x`/`y`/`speed` traces (downsampled to
  ≤`MAX_TRACE_POINTS` = 800), lap `duration`, and identity fields.
- Bundle metadata: `version` (`BUNDLE_VERSION = 1`), year/round, `total_laps`
  (from `session.total_laps`, `None` if unavailable), event/location/country,
  start time.

This module **must run where `livetiming.formula1.com` is reachable**
(residential IPs) — the server never builds bundles, only consumes them.
Compatibility shims live here: `_pick_driver_laps` (handles `pick_drivers` vs.
`pick_driver`, renamed in FastF1 3.3) and `_is_nat` (NaT guard).

### 7.4 `bundle_store.py`

Disk persistence for bundles as `{year}_{round:02d}.json.gz` under
`settings.bundle_dir` (the `/data` volume in production).

- **`validate_bundle(bundle)`** — strict schema/consistency checks (version,
  integer year/round, non-empty track points, equal-length driver traces of
  length ≥ 2). Raises `BundleValidationError`.
- **`save(bundle)`** — validates, writes atomically (`.gz.tmp` then
  `os.replace`), invalidates the cached listing. Thread-locked.
- **`load(year, round_)`** — returns the bundle dict or `None` if absent.
- **`list_races()`** — cached, validated directory scan returning race metadata,
  sorted by `(year, round)`.
- **`RaceNotAvailableError`** — raised when a requested race has no bundle;
  points the caller at `/races`. Mapped globally to **404**.

### 7.5 `scripts/ingest_race.py` (offline CLI)

The operator tool that builds bundles and (optionally) uploads them. It runs
`app.services.bundle_builder.build_race_bundle` against FastF1 sessions and PUTs
the gzipped result to `/admin/bundles/{year}/{round}`.

- **Targets:** `--race YEAR:ROUND` (repeatable) and/or `--season YEAR`
  (repeatable; expands to every completed round via `completed_rounds`).
- **Destinations:** upload to `--api-url` (default `http://127.0.0.1:8000`) using
  `--admin-key`/`F1_ADMIN_KEY`, **or** write bundle files locally with `--out DIR`.
- **Idempotency:** when uploading, already-ingested races (from
  `GET /admin/bundles`) are skipped unless `--force`.
- **Throttling:** `load_session_throttled` sleeps `RATE_LIMIT_SLEEP` (900s) and
  retries on FastF1 `RateLimitExceededError`, so long backfills ride out the
  hourly budget.
- Exits non-zero if any race failed to build/upload.

Must run from a residential network (datacenter IPs are blocked by FastF1's
livetiming source).

---

## 8. HTTP & WebSocket API

Data routers (`session`, `track`, `drivers`, `live`, `races`) are **API-key
protected**; `admin` routes require the separate admin key; `ws` self-authenticates
(see [§13](#13-security)). Routers are thin: they resolve services via `Depends`,
call the service, and translate errors. The common HTTP error contract is:

- `UpstreamUnavailableError` → re-raised → global handler → **503** +
  `Retry-After`.
- `RaceNotAvailableError` → re-raised → global handler → **404**.
- Any other exception → logged (`logger.exception`) → **502** with detail.

| Method | Path | Handler | Auth | Response model | Notes |
|---|---|---|---|---|---|
| GET | `/session/current` | `session.current_session` | api-key | `SessionInfo` | Current/most-recent race |
| GET | `/track/{year}/{round_num}` | `track.track_layout` | api-key | `TrackLayout` | `year∈[1950,2100]`, `round∈[1,30]` |
| GET | `/drivers/{year}/{round_num}` | `drivers.list_drivers` | api-key | `DriversResponse` | Driver roster |
| GET | `/live/positions` | `live.positions` | api-key | `LivePositions` | Optional `?year=&round=` |
| GET | `/live/timing` | `live.timing` | api-key | `LiveTimingResponse` | Optional `?year=&round=` |
| GET | `/races` | `races.list_races` | api-key | `RacesResponse` | Races with an ingested bundle |
| GET | `/admin/bundles` | `admin.list_bundles` | admin-key | `RacesResponse` | Ingested-bundle inventory |
| PUT | `/admin/bundles/{year}/{round_num}` | `admin.put_bundle` | admin-key | `{status,year,round,event_name}` | Upload one bundle (gzip or JSON body) |
| WS | `/ws/live` | `ws.live_ws` | ws-key | `LiveUpdate` / `LiveError` frames | Optional `?year=&round=` |
| GET | `/health` | `main.health` | none | `{"status":"ok"}` | Liveness probe |

### Admin bundle upload (`PUT /admin/bundles/{year}/{round}`)

Accepts a gzipped (detected by the `\x1f\x8b` magic bytes) or plain JSON body:

1. Enforces `MAX_BODY_BYTES` (25 MiB) and `MAX_DECOMPRESSED_BYTES` (100 MiB).
2. Parses JSON and checks the bundle's `year`/`round` match the URL path.
3. `BundleStore.save` (validates + atomic write) via `asyncio.to_thread`;
   `BundleValidationError` → 400.
4. **Invalidates** the built `TelemetryService` session and deletes the derived
   cache keys (`track:`, `drivers:`, `live:positions:`, `live:update:`) so the new
   bundle is served immediately.

### Session resolution helper

`live._resolve_session(f1, year, round_num)` is shared by the live routes and
the WebSocket: if both `year` and `round` are provided they're used directly;
otherwise the current session is resolved and used to fill any missing value.
The `round` query/path parameter is exposed to clients as `round` but bound to
`round_num` internally (`alias="round"`) to avoid shadowing the builtin.

### WebSocket protocol (`/ws/live`)

1. Client connects (optionally with `?year=&round=`, and API key via header or
   `?api_key=`).
2. Server `accept()`s and enters a push loop:
   - It maintains a **per-connection race clock**: on first tick, and whenever the
     resolved `(year, round)` changes (rollover), it records
     `race_origin = time.monotonic()` and calls `get_live_update(y, r,
     origin=race_origin)`. Each viewer therefore sees a green-flag start at lap 1,
     independent of other clients, and these frames bypass the shared cache.
   - Every `settings.live_refresh_interval` seconds it sends a `LiveUpdate`
     frame (`type:"update"`).
   - On `UpstreamUnavailableError` it sends a `LiveError` frame
     (`type:"error"`, with `retry_after`) and **keeps the socket open**, sleeping
     `min(max(retry_after,1),30)` before retrying. This prevents client
     reconnect storms during outages.
   - On `RaceNotAvailableError` (a missing bundle won't appear mid-connection) it
     sends a `LiveError` frame and closes **normally** (code 1000).
3. On `WebSocketDisconnect` it exits quietly; on unexpected errors it emits a
   final `LiveError` and closes with code `1011`.

---

## 9. Data models (`app/models/schemas.py`)

All Pydantic v2 models. Every route declares `response_model=` for validation +
OpenAPI docs.

| Model | Purpose | Notable fields |
|---|---|---|
| `SessionInfo` | Current/most-recent race meta | `year`, `round`, `event_name`, `session_type`, `location`, `country`, `start_time_utc`, `is_live` |
| `TrackPoint` | One normalized point | `x`,`y` constrained to `[0.0, 1.0]` |
| `TrackLayout` | Circuit outline | `circuit_name`, `points: List[TrackPoint]`, `bounds` (raw min/max), `total_laps` (opt) |
| `Driver` / `DriversResponse` | Roster | `driver_id`, `number`, `abbreviation`, `full_name`, `team`, `team_color` |
| `DriverPosition` / `LivePositions` | Position snapshot | `x`,`y`,`speed`; response has `timestamp` |
| `DriverTiming` / `LiveTimingResponse` | Timing snapshot | `position`, `lap`, `last_lap_time`, `gap_to_leader` |
| `LiveDriverState` / `LiveUpdate` | Merged WS frame | `type:"update"`, `interval`, `total_laps` (opt), `drivers` |
| `LiveError` | WS error frame | `type:"error"`, `detail`, `retry_after` |
| `RaceSummary` / `RacesResponse` | Ingested-bundle listing | `year`, `round`, `event_name`, `location`, `country`, `start_time_utc` |

`bounds` carries the original coordinate extents (`x_min/x_max/y_min/y_max`) so a
client can map normalized `[0,1]` values back to real distances if needed.

---

## 10. Resilience: circuit breaker & rate limiting

Two independent protection layers:

### 10.1 Inbound: per-client rate limiting

`slowapi` limits requests per client IP to `settings.rate_limit_default`
(`120/minute`). The client IP is resolved by `_client_ip`, which prefers
`Fly-Client-IP` (Fly's proxy header), then the first `X-Forwarded-For` entry,
then the socket peer for local dev. Exceeding the limit yields the standard
`429` via slowapi's handler.

### 10.2 Outbound: FastF1 circuit breaker

FastF1's upstream enforces ~500 calls/hour; exceeding it raises
`RateLimitExceededError` and can lock the app out for a long window. The **only**
upstream FastF1 call at request time is `get_current_session` (schedule
resolution); track/driver/telemetry data is served from bundles and never hits
FastF1. `F1Service` guards that one call with a three-state breaker:

- **Closed (normal):** `_acquire_upstream()` admits the call.
- **Open (tripped):** after a `RateLimitExceededError`, `_trip_breaker` sets
  `_blocked_until = monotonic() + rate_limit_cooldown` and `_tripped = True`.
  While `_blocked_until` is in the future, `_acquire_upstream()` raises
  `UpstreamUnavailableError(retry_after=remaining)` **without** calling FastF1.
- **Half-open (probe):** once the cooldown elapses but `_tripped` is still set,
  exactly **one** probe call is admitted (`_probing = True`); concurrent callers
  get a short `retry_after=15`. On success `_upstream_succeeded()` fully closes
  the breaker; a non-rate-limit failure frees the probe slot for the next
  attempt; another rate-limit re-trips it.

`UpstreamUnavailableError` carries `retry_after` and is the canonical signal for
"upstream is unavailable, back off." It surfaces to clients as **503 +
Retry-After** (HTTP) or a `LiveError` frame (WS). This design keeps a single
tripped upstream from cascading into a request/retry storm.

---

## 11. Coordinate normalization

`F1Service._normalize_xy(xs, ys, max_points)` (used by `bundle_builder`) maps raw
track coordinates into `[0, 1]` **while preserving aspect ratio**:

1. Compute per-axis min/max and ranges (floored at `1e-6` to avoid divide-by-0).
2. `scale = max(x_range, y_range)` — the larger axis fills `[0,1]`.
3. Center the shorter axis with padding `(1 - range/scale)/2`.
4. Downsample with `step = max(1, len(xs)//max_points)`.
5. Return `points` (list of `(x, y)`) and `bounds` (raw extents).

`bundle_builder.build_race_bundle` recomputes the **same** transform from the
track's `bounds` and applies it to every driver trace, guaranteeing traces
overlay the track exactly. When touching either, keep the two transforms
identical.

---

## 12. Data serving: bundles & offline ingest

Because `livetiming.formula1.com` blocks datacenter IPs, production cannot fetch
telemetry itself. All track/driver/telemetry data is served from **precomputed
per-race bundles**; the only live upstream call is current-session resolution.

### Offline ingest (operator)

Run `scripts/ingest_race.py` from a residential network:

```
build_race_bundle(session) ──▶ gzip JSON ──▶ PUT /admin/bundles/{year}/{round}
        (FastF1)                                        │ (X-Admin-Key)
                                          admin.put_bundle ─▶ validate_bundle
                                                            ─▶ BundleStore.save
                                                            ─▶ invalidate caches
                                                    {year}_{round:02d}.json.gz
                                                    under settings.bundle_dir
```

`--out DIR` writes bundle files locally instead of uploading. See
[§7.5](#75-scriptsingest_racepy-offline-cli).

### Request-time serving (server)

```
GET /track|/drivers   ─▶ F1Service._load_bundle ─▶ BundleStore.load ─▶ response
GET /live/* , WS      ─▶ TelemetryService.prepare ─▶ BundleStore.load
                                             ─▶ in-memory session ─▶ simulated feed
GET /races            ─▶ BundleStore.list_races
```

A missing bundle raises `RaceNotAvailableError` → **404** (or a `LiveError` +
normal WS close). On upload, `admin.put_bundle` invalidates the built session and
derived cache keys so the new data is served immediately.

**Invariant: the server only consumes bundles; it never builds them.** Bundle
building lives in `bundle_builder.py` and runs solely from `scripts/ingest_race.py`.

### Bundle format

Gzipped JSON at `{year}_{round:02d}.json.gz` (`BUNDLE_VERSION = 1`): top-level
`year`/`round`/`total_laps`/event metadata, a `track` object (`circuit_name`,
normalized `points`, raw `bounds`), and a `drivers` list where each entry carries
`number`, `abbr`, identity fields, `duration`, and equal-length `x`/`y`/`speed`
traces. `validate_bundle` enforces this shape on both save and listing.

---

## 13. Security

- **API key (data routes):** `require_api_key` checks the `X-API-Key` header
  against `settings.api_key`. If `api_key` is unset, it's a **no-op** (open) so
  local dev needs no secret; set `F1_API_KEY` in production to enforce.
- **API key (WebSocket):** `require_ws_api_key` reads the key from the
  `X-API-Key` handshake header **or** an `?api_key=` query param (fallback for
  clients that can't set headers), closing with `1008` on mismatch. WS needs its
  own dependency because header `Depends` don't apply to WebSocket routes.
- **Admin key:** `settings.admin_key` gates the `/admin` bundle routes via
  `require_admin_key`. Unlike `require_api_key`, there is **no local-dev no-op** —
  the routes are hard-disabled with **403** until `F1_ADMIN_KEY` is set (they
  write to disk); a wrong key yields **401**.
- **CORS:** controlled by `settings.cors_origins` (default `["*"]`; tighten in
  production).
- Secrets are provided in production via `flyctl secrets set F1_API_KEY=...` etc.

---

## 14. Deployment & operations

### Container (`Dockerfile`)

- Base `python:3.11-slim`; installs `curl` (for health checks) and the pinned
  requirements.
- Copies only `app/`, exposes `8080`, and runs
  `uvicorn app.main:app --host 0.0.0.0 --port 8080`.
- Sets `F1_FASTF1_CACHE_DIR=/data/fastf1_cache` and `F1_BUNDLE_DIR=/data/bundles`
  so both the FastF1 cache and race bundles land on the persistent volume.

### Fly.io (`fly.toml`)

- App `f1-api`, region `fra`.
- `http_service` on internal port `8080`, `force_https`, autostop/autostart with
  `min_machines_running = 1` and `max_machines_running = 1` (single machine — the
  in-memory cache and breaker state are per-process and not shared).
- Mounts the `fastf1_data` volume at `/data` (holds FastF1 cache and bundles).
- VM: 1 CPU, 1 GB RAM.

### Observability

- Structured logging (`%(asctime)s [%(levelname)s] %(name)s: %(message)s`).
- `GET /health` for liveness.
- Watch for `Cache warm-up failed` and `FastF1 rate limiter tripped` warnings to
  detect upstream trouble, and `Current race not ingested yet` when a bundle is
  missing.

### Ingesting races (operator)

Bundles are the only source of race data in production. From a residential
network, build and upload them (see [§7.5](#75-scriptsingest_racepy-offline-cli)):

```bash
export F1_ADMIN_KEY=...   # or pass --admin-key
python scripts/ingest_race.py --season 2024 --api-url https://f1-api.fly.dev
```

Bundles persist on the `/data` volume (`F1_BUNDLE_DIR=/data/bundles`), so they
survive restarts and only need re-ingesting for new/corrected races (`--force`).

---

## 15. Local development

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1            # Windows PowerShell
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

- Interactive docs: `http://localhost:8000/docs`.
- No API key needed locally (auth is a no-op while `F1_API_KEY` is unset).
- **You need at least one bundle to serve track/driver/live data.** Ingest one
  locally (from a residential network) — either upload to the running server
  (set `F1_ADMIN_KEY` and pass `--admin-key`) or write files into `F1_BUNDLE_DIR`
  (default `.bundles/`):

  ```powershell
  python scripts/ingest_race.py --race 2024:1 --out .bundles
  ```

- The first `get_current_session` call is slow while FastF1 populates its disk
  cache (`.fastf1_cache/`); subsequent runs are fast.

There is currently **no test suite, linter, or formatter** configured. Any such
tooling would be a new addition and should be proposed before adoption.

---

## 16. Known gaps / TODO

- **Distributed state:** the in-memory cache, built telemetry sessions, and
  circuit breaker are per-process; Fly is capped at one machine as a result.
  Horizontal scaling requires a shared cache (Redis, matching the `InMemoryCache`
  interface), shared breaker state, and a shared/synced bundle volume.
- **Bundle freshness is manual:** races only appear after
  `scripts/ingest_race.py` runs from a residential network. There is no automatic
  ingest; the cache-warmer logs (once) when the current race isn't ingested yet.
- **README drift:** `README.md` predates auth, the WebSocket endpoint, and the
  bundle/`/races`/`/admin` routes; update it to match.
- **Tests:** none exist. Priority candidates: `_normalize_xy` / bundle-transform
  parity, `_interpolate` wrap-around, the circuit-breaker state machine,
  `validate_bundle`, and the `admin.put_bundle` size/decompression guards.
