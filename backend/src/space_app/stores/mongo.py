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
    # equality-sort-range: filter by provider/orbit, then sort or range on net.
    # The equality prefix still serves the plain provider and orbit lookups.
    (
        "launches",
        [("provider._id", ASCENDING), ("net", ASCENDING)],
        {"name": "provider_net"},
    ),
    ("launches", [("rocket._id", ASCENDING)], {"name": "rocket"}),
    (
        "launches",
        [("mission.orbit", ASCENDING), ("net", ASCENDING)],
        {"name": "orbit_net"},
    ),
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
    # FR-13: constellation equality + case-insensitive name sort in one index
    (
        "satellites",
        [("constellation", ASCENDING), ("name", ASCENDING)],
        {"name": "constellation_name", "collation": CI_COLLATION},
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


# Replaced by the compound provider_net and orbit_net indexes above.
OBSOLETE_INDEXES = (("launches", "provider"), ("launches", "mission_orbit"))


def ensure_indexes(db: Database) -> int:
    """Create every index from section 7.1.3 and drop replaced ones. Idempotent."""
    for coll, name in OBSOLETE_INDEXES:
        if name in db[coll].index_information():
            db[coll].drop_index(name)
            log.info("%s: dropped replaced index %s", coll, name)
    for coll, keys, options in INDEXES:
        db[coll].create_index(keys, **options)
    log.info("indexes ensured: %d", len(INDEXES))
    return len(INDEXES)


# ---------------------------------------------------------------- validators
# $jsonSchema rules for the catalog. validationLevel "moderate" checks inserts and
# updates of valid documents, so an older document is fixed by its next upsert.
_NUMBER = ["double", "int", "long", "decimal"]
_GEO_POINT = {
    "bsonType": "object",
    "required": ["type", "coordinates"],
    "properties": {
        "type": {"enum": ["Point"]},
        "coordinates": {
            "bsonType": "array",
            "minItems": 2,
            "maxItems": 2,
            "items": [
                {"bsonType": _NUMBER, "minimum": -180, "maximum": 180},  # longitude
                {"bsonType": _NUMBER, "minimum": -90, "maximum": 90},  # latitude
            ],
        },
    },
}

VALIDATORS: dict[str, dict] = {
    "satellites": {
        "bsonType": "object",
        "required": ["_id", "norad_id", "name", "tracked"],
        "properties": {
            "_id": {"bsonType": "string", "pattern": "^sat_[0-9]+$"},
            "norad_id": {"bsonType": ["int", "long"], "minimum": 1},  # key shared with Cassandra and Dgraph
            "name": {"bsonType": "string", "minLength": 1},
            "status": {"enum": [
                "operational", "nonoperational", "partially operational", "backup",
                "spare", "extended mission", "decayed", "unknown",
            ]},
            "orbit": {
                "bsonType": "object",
                "properties": {"class": {"enum": ["LEO", "MEO", "GEO", "HEO", None]}},
            },
            "match_status": {"enum": ["matched", "unmatched"]},
            "tracked": {"bsonType": "bool"},
        },
    },
    "launches": {
        "bsonType": "object",
        "required": ["_id", "name", "net"],
        "properties": {
            "_id": {"bsonType": "string", "pattern": "^launch_"},
            "name": {"bsonType": "string", "minLength": 1},
            "net": {"bsonType": "date"},
            "provider": {
                "bsonType": "object",
                "required": ["_id"],
                "properties": {"_id": {"bsonType": "string", "pattern": "^agency_"}},
            },
            "deployed_norad_ids": {"bsonType": "array", "items": {"bsonType": ["int", "long"]}},
        },
    },
    "agencies": {
        "bsonType": "object",
        "required": ["_id"],
        "properties": {
            "_id": {"bsonType": "string", "pattern": "^agency_"},
            "name": {"bsonType": "string", "minLength": 1},
        },
    },
    "rockets": {
        "bsonType": "object",
        "required": ["_id", "name"],
        "properties": {
            "_id": {"bsonType": "string", "pattern": "^rocket_"},
            "name": {"bsonType": "string", "minLength": 1},
        },
    },
    "pads": {
        "bsonType": "object",
        "required": ["_id", "name"],
        "properties": {
            "_id": {"bsonType": "string", "pattern": "^pad_"},
            "name": {"bsonType": "string", "minLength": 1},
            "location": _GEO_POINT,  # what the 2dsphere index needs
        },
    },
    "constellations": {
        "bsonType": "object",
        "required": ["_id", "name"],
        "properties": {
            "_id": {"bsonType": "string", "pattern": "^constellation_"},
            "name": {"bsonType": "string", "minLength": 1},
        },
    },
    "users": {
        "bsonType": "object",
        "required": ["_id", "username", "display_name"],
        "properties": {
            "_id": {"bsonType": "string", "pattern": "^user_"},
            "username": {"bsonType": "string", "pattern": "^[a-z0-9_]{3,20}$"},
            "display_name": {"bsonType": "string", "minLength": 1},
            # shared with Cassandra observations_by_observer_day.observer_id (text)
            "observer_id": {"bsonType": "string", "pattern": "^observer_[a-z0-9_]+$"},
            "settings": {
                "bsonType": "object",
                "properties": {
                    "observer": {
                        "bsonType": "object",
                        "properties": {"location": _GEO_POINT},
                    },
                },
            },
        },
    },
}


def check_validators(db: Database) -> dict[str, int]:
    """Count stored documents that would fail each schema (0 everywhere before enabling)."""
    return {
        coll: db[coll].count_documents({"$nor": [{"$jsonSchema": schema}]})
        for coll, schema in VALIDATORS.items()
        if coll in db.list_collection_names()
    }


def ensure_validators(db: Database) -> int:
    """Attach every $jsonSchema validator, creating the collection if needed. Idempotent."""
    existing = set(db.list_collection_names())
    for coll, schema in VALIDATORS.items():
        options = {
            "validator": {"$jsonSchema": schema},
            "validationLevel": "moderate",
            "validationAction": "error",
        }
        if coll in existing:
            db.command("collMod", coll, **options)
        else:
            db.create_collection(coll, **options)
    log.info("validators ensured: %d", len(VALIDATORS))
    return len(VALIDATORS)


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
