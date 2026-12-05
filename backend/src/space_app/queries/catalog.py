"""MongoDB catalog reads, one function per page."""

from __future__ import annotations

import re
from datetime import datetime, timezone

from pymongo.database import Database

from ..stores import pipelines
from ..stores.mongo import CI_COLLATION

MIN_SEARCH_CHARS = 2
DEFAULT_PAGE_SIZE = 20
DEFAULT_RADIUS_KM = 500.0


class ValidationError(ValueError):
    """Input the UI must reject with a message instead of querying."""


def _now(now: datetime | None = None) -> datetime:
    return now or datetime.now(timezone.utc)


def upcoming_launches(
    db: Database,
    provider_id: str | None = None,
    orbit: str | None = None,
    page: int = 1,
    page_size: int = DEFAULT_PAGE_SIZE,
    now: datetime | None = None,
    upcoming: bool = True,
) -> dict:
    """One page of launches, soonest first, plus the total."""
    if page < 1:
        raise ValidationError("page must be 1 or more")
    if not 1 <= page_size <= 100:
        raise ValidationError("page_size must be between 1 and 100")
    pipeline = pipelines.launch_catalog(
        _now(now),
        provider_id=provider_id,
        orbit=orbit,
        skip=(page - 1) * page_size,
        limit=page_size,
        upcoming=upcoming,
    )
    result = next(iter(db.launches.aggregate(pipeline)), {})
    total = next((t["n"] for t in result.get("total", [])), 0)
    return {
        "items": result.get("items", []),
        "total": total,
        "page": page,
        "page_size": page_size,
        "pages": max(1, -(-total // page_size)),
    }


def launch_filter_options(db: Database, now: datetime | None = None) -> dict:
    match = {"net": {"$gte": _now(now)}}
    providers = db.launches.aggregate(
        [
            {"$match": {**match, "provider._id": {"$ne": None}}},
            {
                "$group": {
                    "_id": "$provider._id",
                    "name": {"$first": "$provider.name"},
                    "launches": {"$sum": 1},
                }
            },
            {"$sort": {"launches": -1, "name": 1}},
        ]
    )
    orbits = db.launches.aggregate(
        [
            {"$match": {**match, "mission.orbit": {"$ne": None}}},
            {"$group": {"_id": "$mission.orbit", "launches": {"$sum": 1}}},
            {"$sort": {"launches": -1, "_id": 1}},
        ]
    )
    return {"providers": list(providers), "orbits": list(orbits)}


def launch_detail(db: Database, launch_id: str) -> dict | None:
    """Launch with its deployed satellites, or None."""
    return next(iter(db.launches.aggregate(pipelines.launch_page(launch_id))), None)


SATELLITE_LIST_FIELDS = {
    "norad_id": 1,
    "name": 1,
    "status": 1,
    "owner": 1,
    "constellation": 1,
    "orbit.class": 1,
}


def search_satellites(
    db: Database,
    text: str | None = None,
    constellation: str | None = None,
    limit: int = DEFAULT_PAGE_SIZE,
) -> list[dict]:
    """Case-insensitive name search, optionally within one constellation."""
    query: dict = {}
    text = (text or "").strip() or None
    if text is not None:
        if len(text) < MIN_SEARCH_CHARS:
            raise ValidationError(
                f"type at least {MIN_SEARCH_CHARS} characters to search"
            )
        query["name"] = {"$regex": re.escape(text), "$options": "i"}
    if constellation:
        query["constellation"] = constellation
    if not query:
        raise ValidationError("give a name to search for, a constellation, or both")
    cursor = (
        db.satellites.find(query, SATELLITE_LIST_FIELDS)
        .collation(CI_COLLATION)
        .sort("name", 1)
        .limit(limit)
    )
    return list(cursor)


def constellations(db: Database) -> list[str]:
    return sorted(c for c in db.satellites.distinct("constellation") if c)


def satellite_detail(
    db: Database, satellite_id: str | None = None, norad_id: int | None = None
) -> dict | None:
    if satellite_id:
        query = {"_id": satellite_id}
    elif norad_id is not None:
        query = {"norad_id": int(norad_id)}
    else:
        raise ValidationError("give a satellite id or a NORAD number")
    return db.satellites.find_one(query)


def agency_detail(db: Database, agency_id: str) -> dict | None:
    """Agency page. stats and recent_launches are precomputed by P1."""
    agency = db.agencies.find_one({"_id": agency_id})
    if agency is None:
        return None
    if not agency.get("stats"):
        agency["rockets_built"] = list(
            db.rockets.find(
                {"manufacturer._id": agency_id},
                {"name": 1, "family": 1, "variant": 1, "reusable": 1},
            ).sort("name", 1)
        )
    return agency


def pads_near(
    db: Database,
    lon: float,
    lat: float,
    radius_km: float = DEFAULT_RADIUS_KM,
    now: datetime | None = None,
) -> list[dict]:
    """Pads within radius_km, nearest first."""
    try:
        lon, lat, radius_km = float(lon), float(lat), float(radius_km)
    except (TypeError, ValueError):
        raise ValidationError("longitude, latitude and radius must be numbers") from None
    if not -180 <= lon <= 180:
        raise ValidationError("longitude must be between -180 and 180")
    if not -90 <= lat <= 90:
        raise ValidationError("latitude must be between -90 and 90")
    if radius_km <= 0:
        raise ValidationError("the radius must be greater than 0 km")
    return list(db.pads.aggregate(pipelines.pads_near(lon, lat, radius_km, _now(now))))


def constellation_summary(db: Database) -> list[dict]:
    return list(db.satellites.aggregate(pipelines.constellation_summary()))


def demo_users(db: Database) -> list[dict]:
    return list(
        db.users.find({}, {"username": 1, "display_name": 1, "settings": 1}).sort(
            "username", 1
        )
    )


def get_user(db: Database, username: str) -> dict | None:
    return db.users.find_one({"username": username})
