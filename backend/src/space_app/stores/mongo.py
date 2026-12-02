"""MongoDB connection, indexes and bulk upserts."""

from __future__ import annotations

import logging
from typing import Iterable

from pymongo import ASCENDING, DESCENDING, GEOSPHERE, MongoClient, UpdateOne
from pymongo.database import Database
from pymongo.errors import BulkWriteError

from ..config import Settings

log = logging.getLogger(__name__)


def constellation_id(name: str) -> str:
    return f"constellation_{name.casefold().replace(' ', '_')}"


# strength 2 = ignore case and accents
CI_COLLATION = {"locale": "en", "strength": 2}


def get_db(settings: Settings) -> Database:
    client = MongoClient(
        settings.mongo_uri, serverSelectionTimeoutMS=5000, tz_aware=True
    )
    client.admin.command("ping")  # fail fast if MongoDB is not running
    return client[settings.mongo_db]


# ---------------------------------------------------------------- indexes
# Section 7.1.3. Each entry is (collection, keys, options).
INDEXES: list[tuple[str, list[tuple[str, int]], dict]] = [
    # the partial filter keeps nameless records from colliding
    (
        "agencies",
        [("name", ASCENDING)],
        {
            "name": "name_unique",
            "unique": True,
            "partialFilterExpression": {"name": {"$type": "string"}},
        },
    ),
    ("agencies", [("roles", ASCENDING)], {"name": "roles"}),
    ("rockets", [("family", ASCENDING)], {"name": "family"}),
    ("rockets", [("manufacturer._id", ASCENDING)], {"name": "manufacturer"}),
    # 2dsphere: distances on the globe, not on a flat map
    ("pads", [("location", GEOSPHERE)], {"name": "location_2dsphere"}),
    ("launches", [("net", ASCENDING)], {"name": "net"}),
    ("launches", [("status", ASCENDING), ("net", ASCENDING)], {"name": "status_net"}),
    ("launches", [("provider._id", ASCENDING)], {"name": "provider"}),
    ("launches", [("rocket._id", ASCENDING)], {"name": "rocket"}),
    ("launches", [("mission.orbit", ASCENDING)], {"name": "mission_orbit"}),
    ("launches", [("pad._id", ASCENDING)], {"name": "pad"}),
    ("launches", [("launch_designator", ASCENDING)], {"name": "launch_designator"}),
    # norad_id is the key shared with Cassandra and Dgraph
    ("satellites", [("norad_id", ASCENDING)], {"name": "norad_unique", "unique": True}),
    ("satellites", [("constellation", ASCENDING)], {"name": "constellation"}),
    ("satellites", [("tracked", ASCENDING)], {"name": "tracked"}),
    ("satellites", [("launch._id", ASCENDING)], {"name": "launch"}),
    ("satellites", [("decay_date", ASCENDING)], {"name": "decay_date"}),
    (
        "satellites",
        [("name", ASCENDING)],
        {"name": "name_ci", "collation": CI_COLLATION},
    ),
    ("users", [("username", ASCENDING)], {"name": "username_unique", "unique": True}),
    # observations: stretch goal, indexes ready
    (
        "observations",
        [("norad_id", ASCENDING), ("ts", DESCENDING)],
        {"name": "norad_ts"},
    ),
    ("observations", [("location", GEOSPHERE)], {"name": "location_2dsphere"}),
]


def ensure_indexes(db: Database) -> int:
    """Create every index from section 7.1.3. Idempotent."""
    for coll, keys, options in INDEXES:
        db[coll].create_index(keys, **options)
    log.info("indexes ensured: %d", len(INDEXES))
    return len(INDEXES)


# ---------------------------------------------------------------- writes
def clean(doc: dict) -> dict:
    """Drop None so a partial source never overwrites stored data."""
    return {k: v for k, v in doc.items() if v is not None}


def upsert_many(
    db: Database,
    coll: str,
    docs: Iterable[dict],
    add_to_set: dict[str, list] | None = None,
    unset_none: Iterable[str] | None = None,
) -> int:
    """Upsert documents by _id.

    add_to_set maps _id -> values to $addToSet into `roles`.
    unset_none names fields derived fresh each run, where empty must clear the stored value.
    """
    unset_fields = tuple(unset_none or ())
    ops = []
    for doc in docs:
        body = clean(doc)
        _id = body.pop("_id")
        update = {"$set": body}
        if add_to_set and add_to_set.get(_id):
            update["$addToSet"] = {"roles": {"$each": sorted(add_to_set[_id])}}
        # clean() already dropped these if None, so $unset is safe
        stale = {f: "" for f in unset_fields if f not in body}
        if stale:
            update["$unset"] = stale
        ops.append(UpdateOne({"_id": _id}, update, upsert=True))
    if not ops:
        return 0
    try:
        result = db[coll].bulk_write(ops, ordered=False)
        upserted, modified = result.upserted_count, result.modified_count
        rejected = 0
    except BulkWriteError as exc:
        # one bad record must not lose the run; the rest of the unordered bulk already applied
        details = exc.details or {}
        rejected = len(details.get("writeErrors", []))
        upserted = details.get("nUpserted", 0)
        modified = details.get("nModified", 0)
        log.warning(
            "%s: %d document(s) rejected, first error: %s",
            coll,
            rejected,
            (details.get("writeErrors") or [{}])[0].get("errmsg", "")[:200],
        )
    log.info("%s: %d inserted, %d updated", coll, upserted, modified)
    return len(ops) - rejected
