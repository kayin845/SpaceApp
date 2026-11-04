"""MongoDB connection, indexes and bulk upserts."""

from __future__ import annotations

import logging
from typing import Iterable

from pymongo import ASCENDING, DESCENDING, MongoClient, UpdateOne
from pymongo.database import Database

from ..config import Settings

log = logging.getLogger(__name__)


def get_db(settings: Settings) -> Database:
    client = MongoClient(
        settings.mongo_uri, serverSelectionTimeoutMS=5000, tz_aware=True
    )
    client.admin.command(
        "ping"
    )  # fail fast with a clear error if MongoDB is not running
    return client[settings.mongo_db]


# Drop data from the DB
def clean(doc: dict) -> dict:
    """Drop None values so a partial source never overwrites data we already have."""
    return {k: v for k, v in doc.items() if v is not None}


# insert data
def upsert_many(
    db: Database,
    coll: str,
    docs: Iterable[dict],
    add_to_set: dict[str, list] | None = None,
) -> int:
    """Upsert documents by _id. add_to_set maps _id -> values to $addToSet into `roles`."""
    ops = []
    for doc in docs:
        body = clean(doc)
        _id = body.pop("_id")
        update = {"$set": body}
        if add_to_set and add_to_set.get(_id):
            update["$addToSet"] = {"roles": {"$each": sorted(add_to_set[_id])}}
        ops.append(UpdateOne({"_id": _id}, update, upsert=True))
    if not ops:
        return 0
    result = db[coll].bulk_write(ops, ordered=False)
    log.info(
        "%s: %d inserted, %d updated",
        coll,
        result.upserted_count,
        result.modified_count,
    )
    return len(ops)
