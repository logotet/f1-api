from typing import Dict, List, Optional

from pydantic import BaseModel, Field


class SessionInfo(BaseModel):
    year: int
    round: int
    event_name: str
    session_type: str
    session_name: str
    location: str
    country: str
    start_time_utc: Optional[str] = None
    is_live: bool = False


class TrackPoint(BaseModel):
    x: float = Field(..., ge=0.0, le=1.0)
    y: float = Field(..., ge=0.0, le=1.0)


class TrackLayout(BaseModel):
    year: int
    round: int
    circuit_name: str
    points: List[TrackPoint]
    bounds: Dict[str, float]
    # None for bundles ingested before lap counts were captured.
    total_laps: Optional[int] = None


class Driver(BaseModel):
    driver_id: str
    number: int
    abbreviation: str
    full_name: str
    team: str
    team_color: str


class DriversResponse(BaseModel):
    year: int
    round: int
    drivers: List[Driver]


class DriverPosition(BaseModel):
    driver_id: str
    number: int
    x: float
    y: float
    speed: Optional[float] = None


class LivePositions(BaseModel):
    year: int
    round: int
    timestamp: float
    positions: List[DriverPosition]


class LiveDriverState(BaseModel):
    """Merged position + timing snapshot for one driver, pushed over WebSocket."""

    driver_id: str
    number: int
    x: float
    y: float
    speed: Optional[float] = None
    position: int
    lap: int
    last_lap_time: Optional[float] = None
    gap_to_leader: Optional[str] = None


class LiveUpdate(BaseModel):
    """One WebSocket tick: everything a client needs to render the race."""

    type: str = "update"
    year: int
    round: int
    timestamp: float
    interval: float
    total_laps: Optional[int] = None
    drivers: List[LiveDriverState]


class LiveError(BaseModel):
    type: str = "error"
    detail: str
    # Seconds until the upstream outage is expected to clear; clients should
    # keep the socket open — updates resume automatically.
    retry_after: Optional[int] = None


class DriverTiming(BaseModel):
    driver_id: str
    number: int
    position: int
    lap: int
    last_lap_time: Optional[float] = None
    gap_to_leader: Optional[str] = None


class LiveTimingResponse(BaseModel):
    year: int
    round: int
    timestamp: float
    timing: List[DriverTiming]


class RaceSummary(BaseModel):
    """One ingested race bundle, i.e. a race the API can serve."""

    year: int
    round: int
    event_name: str
    location: str
    country: str
    start_time_utc: Optional[str] = None


class RacesResponse(BaseModel):
    races: List[RaceSummary]
