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
    client.admin.command("ping")
    return client[settings.mongo_db]


INDEXES: list[tuple[str, list[tuple[str, int]], dict]] = [
    # partial filter so records without a name don't collide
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
    ("pads", [("location", GEOSPHERE)], {"name": "location_2dsphere"}),
    ("launches", [("net", ASCENDING)], {"name": "net"}),
    ("launches", [("status", ASCENDING), ("net", ASCENDING)], {"name": "status_net"}),
    # equality first, then sort on net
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
    (
        "satellites",
        [("constellation", ASCENDING), ("name", ASCENDING)],
        {"name": "constellation_name", "collation": CI_COLLATION},
    ),
    ("users", [("username", ASCENDING)], {"name": "username_unique", "unique": True}),
    (
        "observations",
        [("norad_id", ASCENDING), ("ts", DESCENDING)],
        {"name": "norad_ts"},
    ),
    ("observations", [("location", GEOSPHERE)], {"name": "location_2dsphere"}),
]


# replaced by provider_net and orbit_net
OBSOLETE_INDEXES = (("launches", "provider"), ("launches", "mission_orbit"))


def ensure_indexes(db: Database) -> int:
    """Create the indexes and drop the replaced ones. Idempotent."""
    for coll, name in OBSOLETE_INDEXES:
        if name in db[coll].index_information():
            db[coll].drop_index(name)
            log.info("%s: dropped replaced index %s", coll, name)
    for coll, keys, options in INDEXES:
        db[coll].create_index(keys, **options)
    log.info("indexes ensured: %d", len(INDEXES))
    return len(INDEXES)


# moderate: old documents get checked on their next update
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
            "norad_id": {"bsonType": ["int", "long"], "minimum": 1},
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
            "location": _GEO_POINT,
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
    """Attach the $jsonSchema validators. Idempotent."""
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
    """Upsert documents by _id."""
    unset_fields = tuple(unset_none or ())
    ops = []
    for doc in docs:
        body = clean(doc)
        _id = body.pop("_id")
        update = {"$set": body}
        if add_to_set and add_to_set.get(_id):
            update["$addToSet"] = {"roles": {"$each": sorted(add_to_set[_id])}}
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
        # unordered bulk, so one bad record doesn't stop the rest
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
