"""

P1  agency and rocket statistics      end of every ingestion run
P2  launch catalog list               every catalog request
P3  launch page + deployed satellites every launch page
P4  pads near a point                 every nearby-pads search
P5  constellation summary             index sync, before fact sheets
P6  ingestion quality report          end of every ingestion run
"""

from __future__ import annotations

from datetime import datetime

# older records use the long form
SUCCESS_STATUSES = ("Success", "Launch Successful")
RECENT_LIMIT = 5


# ---------------------------------------------------------------- P1
def agency_stats(now: datetime) -> list[dict]:
    """Computed + Subset: stats and the 5 newest launches, merged into `agencies`."""
    return _stats_pipeline("$provider._id", "agencies", now)


def rocket_stats(now: datetime) -> list[dict]:
    """Same, grouped by rocket."""
    return _stats_pipeline("$rocket._id", "rockets", now)


def _stats_pipeline(group_key: str, into: str, now: datetime) -> list[dict]:
    field = group_key.lstrip("$")
    return [
        {"$match": {"net": {"$lte": now}, field: {"$ne": None}}},
        {
            "$group": {
                "_id": group_key,
                "total_launches": {"$sum": 1},
                "successes": {
                    "$sum": {
                        "$cond": [{"$in": ["$status", list(SUCCESS_STATUSES)]}, 1, 0]
                    }
                },
                "first_launch": {"$min": "$net"},
                "last_launch": {"$max": "$net"},
                "recent_launches": {
                    "$topN": {
                        "n": RECENT_LIMIT,
                        "sortBy": {"net": -1},
                        "output": {"_id": "$_id", "name": "$name", "net": "$net"},
                    }
                },
            }
        },
        {
            "$project": {
                "stats": {
                    "total_launches": "$total_launches",
                    "successes": "$successes",
                    "first_launch": "$first_launch",
                    "last_launch": "$last_launch",
                },
                "recent_launches": 1,
            }
        },
        # discard: never create a document ingestion did not import
        {
            "$merge": {
                "into": into,
                "on": "_id",
                "whenMatched": "merge",
                "whenNotMatched": "discard",
            }
        },
    ]


# ---------------------------------------------------------------- P2
LIST_FIELDS = {
    "name": 1,
    "net": 1,
    "status": 1,
    "provider._id": 1,
    "provider.name": 1,
    "rocket._id": 1,
    "rocket.name": 1,
    "pad._id": 1,
    "pad.name": 1,
    "mission.orbit": 1,
}


def launch_catalog(
    now: datetime,
    provider_id: str | None = None,
    orbit: str | None = None,
    skip: int = 0,
    limit: int = 20,
    upcoming: bool = True,
) -> list[dict]:
    """One page of the launch list plus the total, in a single round trip."""
    match: dict = {"net": {"$gte": now} if upcoming else {"$lte": now}}
    if provider_id:
        match["provider._id"] = provider_id
    if orbit:
        match["mission.orbit"] = orbit
    return [
        {"$match": match},
        {"$sort": {"net": 1 if upcoming else -1}},
        {
            "$facet": {
                "items": [
                    {"$skip": skip},
                    {"$limit": limit},
                    {"$project": LIST_FIELDS},
                ],
                "total": [{"$count": "n"}],
            }
        },
    ]


# ---------------------------------------------------------------- P3
def launch_page(launch_id: str) -> list[dict]:
    """The launch document with the satellites it deployed."""
    return [
        {"$match": {"_id": launch_id}},
        {
            "$lookup": {
                "from": "satellites",
                "localField": "_id",
                "foreignField": "launch._id",
                "as": "satellites",
                "pipeline": [
                    {
                        "$project": {
                            "norad_id": 1,
                            "name": 1,
                            "status": 1,
                            "orbit.class": 1,
                        }
                    },
                    {"$sort": {"norad_id": 1}},
                ],
            }
        },
    ]


# ---------------------------------------------------------------- P4
def pads_near(lon: float, lat: float, radius_km: float, now: datetime) -> list[dict]:
    """Pads by distance, each with its number of past launches.

    $geoNear must be the first stage, and sorts by distance on its own.
    """
    return [
        {
            "$geoNear": {
                "near": {"type": "Point", "coordinates": [lon, lat]},
                "distanceField": "distance_m",
                "maxDistance": radius_km * 1000,
                "spherical": True,
            }
        },
        {
            "$lookup": {
                "from": "launches",
                "localField": "_id",
                "foreignField": "pad._id",
                "as": "past",
                "pipeline": [{"$match": {"net": {"$lte": now}}}, {"$count": "n"}],
            }
        },
        {
            "$project": {
                "name": 1,
                "location_name": 1,
                "country_code": 1,
                "location": 1,
                "distance_km": {"$round": [{"$divide": ["$distance_m", 1000]}, 1]},
                "past_launches": {"$ifNull": [{"$first": "$past.n"}, 0]},
            }
        },
    ]


# ---------------------------------------------------------------- P5
def constellation_summary() -> list[dict]:
    """Counts and averages per constellation, decayed objects excluded."""
    return [
        {"$match": {"constellation": {"$ne": None}, "decay_date": None}},
        {
            "$group": {
                "_id": "$constellation",
                "satellites": {"$sum": 1},
                "operational": {
                    "$sum": {"$cond": [{"$eq": ["$status", "operational"]}, 1, 0]}
                },
                "orbit_classes": {"$addToSet": "$orbit.class"},
                "avg_inclination_deg": {"$avg": "$orbit.inclination_deg"},
                "avg_period_min": {"$avg": "$orbit.period_min"},
                "newest_launch": {"$max": "$launch_date"},
            }
        },
        {"$sort": {"satellites": -1}},
    ]


# ---------------------------------------------------------------- P6
def ingestion_report() -> list[dict]:
    """Three counts in one result: match status, orbit classes, missing elements."""
    return [
        {
            "$facet": {
                "by_match_status": [
                    {"$group": {"_id": "$match_status", "n": {"$sum": 1}}},
                    {"$sort": {"n": -1}},
                ],
                "by_orbit_class": [
                    {"$group": {"_id": "$orbit.class", "n": {"$sum": 1}}},
                    {"$sort": {"n": -1}},
                ],
                "missing_elements": [
                    {"$match": {"latest_elements_epoch": None}},
                    {"$count": "n"},
                ],
            }
        }
    ]
