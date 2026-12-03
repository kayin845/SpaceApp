"""Rebuilds the databases from the saved snapshots.

CLI tool:

    python -m space_app.workers.seed            # snapshots only
    python -m space_app.workers.seed --online   # allow API calls
    python -m space_app.workers.seed --drop     # reset MongoDB, Cassandra tables and Dgraph data

Steps, in the order of the use case:
  1. Check that every store is reachable.
  2. Create the collections, indexes, keyspace and tables.
  3. Run ingestion (MongoDB catalog, Cassandra element-set rows).
  4. Propagation and pass computation            -- Cassandra (last and next 24 h)
  5. Graph sync and ChromaDB collections         -- Dgraph/ChromaDB
  6. Print a summary per store.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
from datetime import datetime, timezone
from urllib.parse import urlsplit

import grpc
import httpx
from pydgraph import DgraphClient
from pydgraph.errors import ConnectionError as DgraphConnectionError
from pymongo.database import Database
from pymongo.errors import PyMongoError

from ..config import Settings
from ..sources.http_cache import SourceError
from ..stores import cassandra, dgraph, mongo
from ..workers import graph_sync
from . import ingest, propagate

log = logging.getLogger("seed")
# MongoDB collections
COLLECTIONS = (
    "launches",
    "rockets",
    "agencies",
    "pads",
    "satellites",
    "constellations",
    "users",
    "observations",
)

# demo users
DEMO_USERS = [
    {
        "_id": "user_ana",
        "username": "ana",
        "display_name": "Ana Rivera",
        # partition key of Cassandra observations_by_observer_day; same text value there
        "observer_id": "observer_gdl",
        "settings": {
            "observer": {
                "name": "Guadalajara, MX",
                "location": {"type": "Point", "coordinates": [-103.3496, 20.6597]},
                "altitude_m": 1566,
                "timezone": "America/Mexico_City",  # pass times are shown in local time
            },
            "units": "metric",
        },
    },
    {
        "_id": "user_ben",
        "username": "ben",
        "display_name": "Ben Osei",
        # partition key of Cassandra observations_by_observer_day; same text value there
        "observer_id": "observer_gdl",
        "settings": {
            "observer": {
                "name": "Guadalajara, MX",
                "location": {"type": "Point", "coordinates": [-103.3496, 20.6597]},
                "altitude_m": 1566,
                "timezone": "America/Mexico_City",  # pass times are shown in local time
            },
            "units": "metric",
        },
    },
    {
        "_id": "user_mei",
        "username": "mei",
        "display_name": "Mei Tanaka",
        # partition key of Cassandra observations_by_observer_day; same text value there
        "observer_id": "observer_gdl",
        "settings": {
            "observer": {
                "name": "Guadalajara, MX",
                "location": {"type": "Point", "coordinates": [-103.3496, 20.6597]},
                "altitude_m": 1566,
                "timezone": "America/Mexico_City",  # pass times are shown in local time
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
    return mongo.upsert_many(db, "users", [dict(u) for u in DEMO_USERS])


def seed_constellation_operators(db: Database) -> None:
    agency_id = "agency_eutelsat"
    db.agencies.update_one(
        {"_id": agency_id},
        {"$setOnInsert": {"name": "Eutelsat"}, "$addToSet": {"roles": "operator"}},
        upsert=True,
    )
    db.constellations.update_one(
        {"_id": "constellation_oneweb"},
        {"$set": {"name": "OneWeb", "operator": {"_id": agency_id}}},
        upsert=True,
    )


CHROMA_WAIT_SECONDS = 30
CHROMA_EXTRA_MISSING = 'skipped: install the chroma extra (pip install -e "./backend[chroma]")'


def chroma_reachable(settings: Settings, wait: float = CHROMA_WAIT_SECONDS) -> bool:
    """Poll the Chroma heartbeat; the container answers a few seconds after it starts."""
    url = httpx.URL(
        scheme="http", host=settings.chroma_host, port=settings.chroma_port, path="/api/v2/heartbeat"
    )
    deadline = time.monotonic() + wait
    while True:
        try:
            httpx.get(url, timeout=2, trust_env=False).raise_for_status()
            return True
        except httpx.HTTPError:
            if time.monotonic() >= deadline:
                return False
            time.sleep(1)


def sync_chroma(
    settings: Settings, mongo_db: Database, online: bool, cassandra_session=None
) -> dict | str:
    """Step 5: index catalog descriptions and fact sheets in Chroma. The satellite
    sheets include the Cassandra figures written in step 4 (UC-32)."""
    try:
        from ..stores import chroma
        from . import fact_sheets, index_sync
    except ImportError:
        return CHROMA_EXTRA_MISSING

    try:
        model = chroma.load_model(offline=True)
    except OSError:
        if not online:
            return "skipped: embedding model not cached; run the seed once with --online"
        log.info("downloading the embedding model %s", chroma.MODEL_NAME)
        model = chroma.load_model(offline=False)

    collections = chroma.get_collections(chroma.get_client(settings))
    return {
        "catalog_text": index_sync.run(mongo_db, collections["catalog_text"], model),
        "fact_sheets": fact_sheets.run(
            mongo_db, collections["fact_sheets"], model, datetime.now(timezone.utc).date(),
            cassandra_session=cassandra_session, settings=settings,
        ),
    }


def drop_collections(db: Database) -> None:
    for name in COLLECTIONS:
        db.drop_collection(name)
    log.warning("dropped %d collections", len(COLLECTIONS))


def run(
    settings: Settings,
    mongo_db: Database,
    dgraph_client: DgraphClient,
    cassandra_session=None,
    offline: bool = True,
    drop: bool = False,
) -> dict:
    """cassandra_session: without one (tests, partial runs) the Cassandra steps are skipped."""
    # step 2 (Cassandra): keyspace and the three tables, before any truncate
    tables = None
    if cassandra_session is not None:
        tables = cassandra.ensure_schema(cassandra_session, settings)

    if drop:
        dgraph_client.drop_data(timeout=30)
        log.warning("dropped Dgraph data")
        drop_collections(mongo_db)
        if cassandra_session is not None:
            cassandra.truncate_all(cassandra_session)

    # step 2
    created = create_collections(mongo_db)
    indexes = mongo.ensure_indexes(mongo_db)
    validators = mongo.ensure_validators(mongo_db)

    # step 3
    summary = ingest.run(settings, mongo_db, offline=offline, session=cassandra_session)
    element_sets = summary.pop("element_sets", None)
    element_failures = summary.pop("element_sets_failed", 0)

    seed_constellation_operators(mongo_db)
    users = seed_users(mongo_db)

    # step 4: positions for the last and next 24 hours and the passes over each
    # observer; the users (observer_id + location) must exist first
    cassandra_summary: dict | str = "skipped: no Cassandra session"
    if cassandra_session is not None:
        prop = propagate.run(
            settings, mongo_db, cassandra_session,
            hours_back=settings.track_hours_back,
        )
        # counts of what was written; COUNT(*) would be a full scan in Cassandra
        cassandra_summary = {
            "tables": tables,
            "element_sets": element_sets,
            "element_set_failures": element_failures,
            "satellites_propagated": prop["satellites_propagated"],
            "positions_written": prop["positions_written"],
            "passes_written": prop["passes_written"],
            "skipped": prop["skipped_no_elements"] + prop["skipped_errors"],
            "observers": ", ".join(prop.get("observers", [])),
            "propagation_seconds": prop["seconds"],
        }

    dgraph.apply_schema(dgraph_client)
    graph_summary = graph_sync.run(mongo_db, dgraph_client)

    # step 5 (ChromaDB part)
    chroma_summary = sync_chroma(settings, mongo_db, online=not offline,
                                 cassandra_session=cassandra_session)

    return {
        "mongodb": {
            "collections_created": created,
            "indexes": indexes,
            "validators": validators,
            "invalid_documents": sum(mongo.check_validators(mongo_db).values()),
            "users": users,
            **summary,
        },
        "cassandra": cassandra_summary,
        "dgraph": {"schema_applied": True, **graph_summary},
        "chromadb": chroma_summary,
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
        help="drop the managed MongoDB collections, truncate the Cassandra tables "
        "and drop all Dgraph data first",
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
        mongo_db = mongo.get_db(settings)
    except PyMongoError as exc:
        log.error(
            "MongoDB is not reachable at %s: %s",
            settings.mongo_uri.split("@")[-1],
            str(exc).split(" (configured")[0],
        )
        log.error("start it with: docker compose up -d mongodb")
        return 1

    try:
        cassandra_session = cassandra.get_session(settings, keyspace=False)
    except Exception as exc:
        log.error(
            "Cassandra is not reachable at %s:%s: %s",
            settings.cassandra_host, settings.cassandra_port, exc,
        )
        log.error("start it with: docker compose up -d cassandra (it needs about 90 s)")
        return 1

    dgraph_client = None
    try:
        dgraph_client = dgraph.get_client(settings)
        dgraph_client.check_version(timeout=5)
    except ValueError:
        log.error("Invalid DGRAPH_URI. Expected dgraph://host:port")
        return 1
    except grpc.RpcError as exc:
        if dgraph_client is not None:
            dgraph_client.close()
        dgraph_address = urlsplit(settings.dgraph_uri).netloc.rsplit("@", 1)[-1]
        log.error("Dgraph is not reachable at %s: %s", dgraph_address, exc.details())
        log.error("start it with: docker compose up -d dgraph-alpha")
        return 1

    if not chroma_reachable(settings):
        dgraph_client.close()
        log.error("ChromaDB is not reachable at %s:%s", settings.chroma_host, settings.chroma_port)
        log.error("start it with: docker compose up -d chromadb")
        return 1

    try:
        summary = run(
            settings, mongo_db, dgraph_client, cassandra_session,
            offline=not args.online, drop=args.drop,
        )
    except (grpc.RpcError, DgraphConnectionError) as exc:
        log.error("Dgraph setup failed: %s", exc)
        return 1
    except SourceError as exc:
        # a missing snapshot stops the run and names the file
        log.error("%s", exc)
        log.error(
            "run `python -m space_app.workers.ingest` once with network access first"
        )
        return 2
    finally:
        dgraph_client.close()
        cassandra_session.cluster.shutdown()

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
