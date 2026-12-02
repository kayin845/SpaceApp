"""The MongoDB module of the API gateway: every catalog read, one function per page.

    upcoming_launches   the launch list, filtered by provider or by target orbit
    launch_detail       launch page with its deployed satellites
    search_satellites   satellite search by name, by constellation, or both
    satellite_detail    satellite page, with the link to its launch
    agency_detail       agency page with its 5 most recent launches
    pads_near           launch pads within a distance of a point
    demo_users          the seeded demo users to sign in as

"""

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


# ---------------------------------------------------------------- launch list
def upcoming_launches(
    db: Database,
    provider_id: str | None = None,
    orbit: str | None = None,
    page: int = 1,
    page_size: int = DEFAULT_PAGE_SIZE,
    now: datetime | None = None,
    upcoming: bool = True,
) -> dict:
    """One page of launches, soonest first, with the total so the UI can page (P2).

    provider_id and orbit are optional and combine.
    """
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
        "items": result.get("items", []),  # may be empty
        "total": total,
        "page": page,
        "page_size": page_size,
        "pages": max(1, -(-total // page_size)),
    }


def launch_filter_options(db: Database, now: datetime | None = None) -> dict:
    """The provider and orbit choices for the two filters."""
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


# ---------------------------------------------------------------- launch page
def launch_detail(db: Database, launch_id: str) -> dict | None:
    """The launch document with the satellites it deployed (P3).

    None when the id does not exist; `mission` may be absent.
    """
    return next(iter(db.launches.aggregate(pipelines.launch_page(launch_id))), None)


# ---------------------------------------------------------------- satellite search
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
    """Case-insensitive search on name, optionally narrowed to one constellation.

    At least one of the two must be given. The collation index serves the sort;
    the substring match itself is a scan.
    """
    query: dict = {}
    text = (text or "").strip() or None  # a blank name box means "no name filter"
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
    """The choices for the constellation filter."""
    return sorted(c for c in db.satellites.distinct("constellation") if c)


# ---------------------------------------------------------------- satellite page
def satellite_detail(
    db: Database, satellite_id: str | None = None, norad_id: int | None = None
) -> dict | None:
    """The satellite page: catalog data, orbit figures and the launch reference.

    An unmatched satellite has no `launch`.
    """
    if satellite_id:
        query = {"_id": satellite_id}
    elif norad_id is not None:
        query = {"norad_id": int(norad_id)}
    else:
        raise ValidationError("give a satellite id or a NORAD number")
    return db.satellites.find_one(query)


# ---------------------------------------------------------------- agency page
def agency_detail(db: Database, agency_id: str) -> dict | None:
    """The agency page, one read: P1 computed `stats` and `recent_launches` already.

    An agency that only builds rockets lists those instead.
    """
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


# ---------------------------------------------------------------- pads near a point
def pads_near(
    db: Database,
    lon: float,
    lat: float,
    radius_km: float = DEFAULT_RADIUS_KM,
    now: datetime | None = None,
) -> list[dict]:
    """Pads within radius_km, nearest first, with distance and past-launch count (P4).

    Pads without coordinates have no `location` and are left out by $geoNear.
    """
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


# ---------------------------------------------------------------- P5
def constellation_summary(db: Database) -> list[dict]:
    """One summary per constellation (P5)."""
    return list(db.satellites.aggregate(pipelines.constellation_summary()))


# ---------------------------------------------------------------- demo users
def demo_users(db: Database) -> list[dict]:
    """The seeded demo users offered by the sign-in menu; no passwords stored."""
    return list(
        db.users.find({}, {"username": 1, "display_name": 1, "settings": 1}).sort(
            "username", 1
        )
    )


def get_user(db: Database, username: str) -> dict | None:
    return db.users.find_one({"username": username})
