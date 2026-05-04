# F1 Live Track API

FastAPI backend that exposes simplified, mobile-friendly endpoints over FastF1 data
for an Android live-track visualization client.

## Endpoints

| Method | Path                       | Description                                            |
|--------|----------------------------|--------------------------------------------------------|
| GET    | `/session/current`         | Year, round, event/session info for the current GP    |
| GET    | `/track/{year}/{round}`    | Track centerline normalized to `[0, 1]` (aspect-true) |
| GET    | `/drivers/{year}/{round}`  | Driver list with number, team, team color             |
| GET    | `/live/positions`          | Driver `(x, y)` positions (real or simulated)         |
| GET    | `/live/timing`             | Lap, gap to leader, last lap time                     |
| GET    | `/health`                  | Liveness probe                                        |

`/live/positions` and `/live/timing` accept optional `?year=...&round=...` query
parameters. Without them, the current session is used.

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
```

Open the docs at `http://localhost:8000/docs`.

## Configuration

Environment variables (prefix `F1_`):

| Variable                    | Default            | Description                          |
|-----------------------------|--------------------|--------------------------------------|
| `F1_FASTF1_CACHE_DIR`       | `.fastf1_cache`    | FastF1 disk cache location           |
| `F1_LIVE_REFRESH_INTERVAL`  | `1.5`              | Background refresh seconds           |
| `F1_CACHE_TTL_TRACK`        | `86400`            | Track layout cache TTL (sec)         |
| `F1_CACHE_TTL_DRIVERS`      | `86400`            | Driver list cache TTL (sec)          |
| `F1_CACHE_TTL_SESSION`      | `3600`             | Current session cache TTL (sec)     |
| `F1_CACHE_TTL_LIVE`         | `1`                | Live position cache TTL (sec)        |
| `F1_CORS_ORIGINS`           | `["*"]`            | CORS allow-list                      |
| `F1_LOG_LEVEL`              | `INFO`             | Logging level                        |

## Notes

- FastF1 calls are blocking; they are dispatched to a thread pool via
  `asyncio.to_thread`, so the event loop stays responsive.
- The in-memory cache (`app/core/cache.py`) is intentionally minimal. To swap in
  Redis, implement the same async `get/set/delete/clear` interface.
- When a true live telemetry feed is unavailable, `/live/positions` simulates the
  field by traversing each driver's fastest-lap telemetry with a per-grid-position
  phase offset, smoothed by linear interpolation between samples.
