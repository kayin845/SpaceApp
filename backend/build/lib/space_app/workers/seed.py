"""Rebuilds the databases from the saved snapshots.

CLI tool:

    python -m space_app.workers.seed            # snapshots only
    python -m space_app.workers.seed --online   # allow API calls
    python -m space_app.workers.seed --drop     # start from empty collections

Steps, in the order of the use case:
  1. Check that every store is reachable.
  2. Create the collections and indexes.
  3. Run ingestion.
  4. Propagation and pass computation            -- Cassandra
  5. Graph sync and ChromaDB collections         -- Dgraph/ChromaDB
  6. Print a summary per store.
"""

from __future__ import annotations

import argparse
import logging
import sys

from pymongo.database import Database
from pymongo.errors import PyMongoError

from ..config import Settings
from ..sources.http_cache import SourceError
from ..stores.mongo import ensure_indexes, get_db, upsert_many
from . import ingest

log = logging.getLogger("seed")

# MongoDB collections
COLLECTIONS = (
    "launches",
    "rockets",
    "agencies",
    "pads",
    "satellites",
    "users",
    "observations",
)

# demo users
DEMO_USERS = [
    {
        "_id": "user_ana",
        "username": "ana",
        "display_name": "Ana Rivera",
        "settings": {
            "observer": {
                "name": "Guadalajara, MX",
                "location": {"type": "Point", "coordinates": [-103.3496, 20.6597]},
                "altitude_m": 1566,
            },
            "units": "metric",
        },
    },
    {
        "_id": "user_ben",
        "username": "ben",
        "display_name": "Ben Osei",
        "settings": {
            "observer": {
                "name": "Guadalajara, MX",
                "location": {"type": "Point", "coordinates": [-103.3496, 20.6597]},
                "altitude_m": 1566,
            },
            "units": "metric",
        },
    },
    {
        "_id": "user_mei",
        "username": "mei",
        "display_name": "Mei Tanaka",
        "settings": {
            "observer": {
                "name": "Guadalajara, MX",
                "location": {"type": "Point", "coordinates": [-103.3496, 20.6597]},
                "altitude_m": 1566,
            },
            "units": "metric",
        },
    },
]


def create_collections(db: Database) -> int:
    existing = set(db.list_collection_names())
    created = 0
    for name in COLLECTIONS:
        if name not in existing:
            db.create_collection(name)
            created += 1
    return created


def seed_users(db: Database) -> int:
    return upsert_many(db, "users", [dict(u) for u in DEMO_USERS])


def drop_collections(db: Database) -> None:
    for name in COLLECTIONS:
        db.drop_collection(name)
    log.warning("dropped %d collections", len(COLLECTIONS))


def run(
    settings: Settings, db: Database, offline: bool = True, drop: bool = False
) -> dict:
    if drop:
        drop_collections(db)

    # step 2
    created = create_collections(db)
    indexes = ensure_indexes(db)

    # step 3
    summary = ingest.run(settings, db, offline=offline)

    users = seed_users(db)

    return {
        "mongodb": {
            "collections_created": created,
            "indexes": indexes,
            "users": users,
            **summary,
        },
        "cassandra": "Not yet",
        "dgraph": "Not yet",
        "chromadb": "Not yet",
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Rebuild the databases from the snapshots."
    )
    ap.add_argument(
        "--online",
        action="store_true",
        help="allow API calls when a snapshot is stale (default: snapshots only)",
    )
    ap.add_argument(
        "--drop",
        action="store_true",
        help="drop the collections first, for a clean rebuild",
    )
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(name)s: %(message)s",
    )

    settings = Settings()
    # step 1: stop and name the store that is not reachable
    try:
        db = get_db(settings)
    except PyMongoError as exc:
        log.error(
            "MongoDB is not reachable at %s: %s",
            settings.mongo_uri.split("@")[-1],
            str(exc).split(" (configured")[0],
        )
        log.error("start it with: docker compose up -d mongodb")
        return 1

    try:
        summary = run(settings, db, offline=not args.online, drop=args.drop)
    except SourceError as exc:
        # a missing snapshot stops the run and names the file
        log.error("%s", exc)
        log.error(
            "run `python -m space_app.workers.ingest` once with network access first"
        )
        return 2

    # step 6
    print("\nSeed summary")
    for store, detail in summary.items():
        if isinstance(detail, dict):
            print(f"  {store}:")
            for k, v in detail.items():
                print(f"      {k:<22} {v}")
        else:
            print(f"  {store}: {detail}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
