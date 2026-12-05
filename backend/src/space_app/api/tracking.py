"""Tracking endpoints backed by Cassandra: positions, tracks, elements and passes."""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import grpc
from fastapi import APIRouter, Depends, HTTPException, Query
from pydgraph.errors import ConnectionError as DgraphConnectionError
from pymongo.database import Database

from ..config import Settings
from ..queries import catalog, graph, tracking
from ..stores import dgraph
from .deps import get_cassandra, get_database

router = APIRouter(prefix="/api", tags=["tracking"])

CASSANDRA_UNAVAILABLE = "Tracking data is temporarily unavailable because Cassandra could not be reached."
POSITION_UNAVAILABLE = "Position not available"
TRACK_UNAVAILABLE = "Track not available"
SINGLE_POINT_NOTE = "History builds up as data is collected"


def resolve_satellite(db: Database, satellite_id: str) -> dict:
    if satellite_id.isdigit():
        found = catalog.satellite_detail(db, norad_id=int(satellite_id))
    else:
        found = catalog.satellite_detail(db, satellite_id=satellite_id)
    if found is None:
        raise HTTPException(status_code=404, detail="satellite not found")
    return found


def require_session(session):
    if session is None:
        raise HTTPException(status_code=503, detail=CASSANDRA_UNAVAILABLE)
    return session


def observer_of(user: dict | None, settings: Settings | None = None) -> dict:
    """The user's observer, or the .env one for anonymous requests."""
    settings = settings or Settings()
    obs = ((user or {}).get("settings") or {}).get("observer") or {}
    return {
        "observer_id": (user or {}).get("observer_id") or settings.observer_id,
        "name": obs.get("name") or settings.observer_name,
        "timezone": obs.get("timezone") or settings.observer_tz,
    }


def local_zone(name: str | None):
    """Observer time zone, or UTC if it's unknown."""
    try:
        return ZoneInfo(name) if name else timezone.utc
    except (ZoneInfoNotFoundError, ValueError):
        return timezone.utc


def followed_norad_ids(user: dict) -> tuple[list[dict] | None, str | None]:
    """(followed satellites, error message) from Dgraph."""
    try:
        with closing(dgraph.get_client(Settings())) as client:
            followed = graph.followed_satellites(client, user["_id"])
    except graph.DuplicateEntityError:
        return None, "The graph contains duplicate records for this account."
    except (grpc.RpcError, DgraphConnectionError):
        return None, "Followed satellites are temporarily unavailable because the graph could not be reached."
    if followed is None:
        return None, "Followed satellites appear once your account is synced to the graph."
    return followed, None


def followed_passes(session, user: dict, followed: list[dict], now: datetime | None = None,
                    hours: int = 24) -> dict:
    """Next passes of the followed satellites over the user's observer."""
    observer = observer_of(user)
    result = {"observer": observer, "passes": [], "message": None}
    if not followed:
        result["message"] = "Follow a satellite to see its passes."
        return result
    if session is None:
        result["message"] = "Passes are temporarily unavailable because Cassandra could not be reached."
        return result
    ids = {n for n in (tracking.norad_from_xid(s["xid"]) for s in followed) if n is not None}
    zone = local_zone(observer["timezone"])
    observer["timezone"] = getattr(zone, "key", None) or "UTC"
    rows = tracking.upcoming_passes(session, observer["observer_id"], now, hours, ids)
    for p in rows:
        p["satellite_id"] = f"sat_{p['norad_id']}"
        for key in ("rise_ts", "culminate_ts", "set_ts"):
            p[f"{key}_local"] = p[key].astimezone(zone) if p.get(key) else None
    result["passes"] = rows
    if not rows:
        result["message"] = f"None of the satellites you follow passes over {observer['name']} in the next {hours} hours."
    return result


@router.get("/satellites/{satellite_id}/position")
def satellite_position(
    satellite_id: str, db: Database = Depends(get_database), session=Depends(get_cassandra)
) -> dict:
    sat = resolve_satellite(db, satellite_id)
    row = tracking.current_position(require_session(session), sat["norad_id"])
    return {
        "satellite_id": sat["_id"], "norad_id": sat["norad_id"], "name": sat.get("name"),
        "position": row, "message": None if row else POSITION_UNAVAILABLE,
    }


@router.get("/satellites/{satellite_id}/track")
def satellite_track(
    satellite_id: str,
    hours_back: int = Query(24, ge=0, le=72),
    hours_ahead: int = Query(24, ge=0, le=72),
    db: Database = Depends(get_database),
    session=Depends(get_cassandra),
) -> dict:
    sat = resolve_satellite(db, satellite_id)
    result = tracking.track_window(
        require_session(session), sat["norad_id"], hours_back=hours_back, hours_ahead=hours_ahead
    )
    available = bool(result["past"] or result["future"])
    return {"satellite_id": sat["_id"], **result,
            "message": None if available else TRACK_UNAVAILABLE}


@router.get("/satellites/{satellite_id}/elements")
def satellite_elements(
    satellite_id: str, db: Database = Depends(get_database), session=Depends(get_cassandra)
) -> dict:
    sat = resolve_satellite(db, satellite_id)
    row = tracking.latest_elements(
        require_session(session), sat["norad_id"], sat.get("latest_elements_epoch")
    )
    if row is None:
        raise HTTPException(status_code=404, detail="no element set stored for this satellite")
    return {"satellite_id": sat["_id"], "elements": row}


@router.get("/satellites/{satellite_id}/elements/history")
def satellite_element_history(
    satellite_id: str,
    months: int = Query(tracking.DEFAULT_HISTORY_MONTHS, ge=1, le=120),
    db: Database = Depends(get_database),
    session=Depends(get_cassandra),
) -> dict:
    sat = resolve_satellite(db, satellite_id)
    rows = tracking.element_history(
        require_session(session), sat["norad_id"], sat.get("latest_elements_epoch"), months
    )
    return {
        "satellite_id": sat["_id"], "norad_id": sat["norad_id"], "points": rows,
        "note": SINGLE_POINT_NOTE if len(rows) == 1 else None,
    }


@router.get("/passes")
def passes(
    observer_id: str | None = None,
    day: str | None = Query(None, description="YYYY-MM-DD (UTC); default today"),
    session=Depends(get_cassandra),
) -> dict:
    observer_id = observer_id or Settings().observer_id
    the_day = tracking.parse_day(day)
    rows = tracking.passes_on_day(require_session(session), observer_id, the_day)
    return {"observer_id": observer_id, "day": the_day, "passes": rows}


@router.get("/passes/upcoming")
def passes_upcoming(
    observer_id: str | None = None,
    hours: int = Query(24, ge=1, le=tracking.MAX_PASS_HOURS),
    session=Depends(get_cassandra),
) -> dict:
    observer_id = observer_id or Settings().observer_id
    rows = tracking.upcoming_passes(require_session(session), observer_id, hours=hours)
    return {"observer_id": observer_id, "hours": hours, "passes": rows}


@router.get("/users/{username}/passes")
def user_passes(
    username: str,
    hours: int = Query(24, ge=1, le=tracking.MAX_PASS_HOURS),
    db: Database = Depends(get_database),
    session=Depends(get_cassandra),
) -> dict:
    """Next passes of the satellites this user follows."""
    user = catalog.get_user(db, username)
    if user is None:
        raise HTTPException(status_code=404, detail="user not found")
    followed, error = followed_norad_ids(user)
    if error:
        raise HTTPException(status_code=503, detail=error)
    if followed:
        require_session(session)
    result = followed_passes(session, user, followed, hours=hours)
    for p in result["passes"]:
        for key in ("rise_ts_local", "culminate_ts_local", "set_ts_local"):
            p.pop(key, None)
    return {"username": username, **result}
