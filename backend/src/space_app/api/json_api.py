"""JSON endpoints. The proposal makes the gateway the only reader of the databases,
so the pages and any other client go through the same functions."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from contextlib import closing

import httpx
from fastapi import APIRouter, Depends, HTTPException, Query
from fastapi.responses import JSONResponse
from pymongo import MongoClient
from pymongo.database import Database

from ..config import Settings
from ..queries import catalog
from ..stores import dgraph
from .deps import get_database

router = APIRouter(prefix="/api", tags=["catalog"])
log = logging.getLogger(__name__)
HEALTH_TIMEOUT = 2.0


def _mongo_collections(settings: Settings) -> list[str]:
    with MongoClient(settings.mongo_uri, timeoutMS=int(HEALTH_TIMEOUT * 1000)) as client:
        return sorted(client[settings.mongo_db].list_collection_names())


def _check_cassandra(settings: Settings) -> bool:
    from cassandra.cluster import Cluster

    with Cluster(
        [settings.cassandra_host],
        port=settings.cassandra_port,
        connect_timeout=HEALTH_TIMEOUT,
        control_connection_timeout=HEALTH_TIMEOUT,
        schema_metadata_enabled=False,
        token_metadata_enabled=False,
    ) as cluster:
        session = cluster.connect()
        session.execute("SELECT release_version FROM system.local", timeout=HEALTH_TIMEOUT)
    return True


def _check_dgraph(settings: Settings) -> bool:
    with closing(dgraph.get_client(settings)) as client:
        client.check_version(timeout=HEALTH_TIMEOUT)
    return True


def _check_chroma(settings: Settings) -> bool:
    url = httpx.URL(
        scheme="http", host=settings.chroma_host, port=settings.chroma_port, path="/api/v2/heartbeat"
    )
    httpx.get(url, timeout=HEALTH_TIMEOUT, trust_env=False).raise_for_status()
    return True


async def _probe(
    store: str, check: Callable[[Settings], list[str] | bool], settings: Settings
) -> list[str] | bool | None:
    try:
        return await asyncio.wait_for(asyncio.to_thread(check, settings), timeout=5)
    except Exception as exc:
        log.warning("Health check failed for %s (%s)", store, type(exc).__name__)
        return None


@router.get("/health")
async def health() -> JSONResponse:
    settings = Settings()
    checks = {
        "mongodb": _mongo_collections,
        "cassandra": _check_cassandra,
        "dgraph": _check_dgraph,
        "chromadb": _check_chroma,
    }
    outcomes = await asyncio.gather(*(_probe(store, check, settings) for store, check in checks.items()))
    results = dict(zip(checks, outcomes, strict=True))
    stores = {
        store: "ok" if result is not None else "unavailable"
        for store, result in results.items()
    }
    healthy = all(result is not None for result in results.values())
    return JSONResponse(
        {
            "status": "ok" if healthy else "degraded",
            "stores": stores,
            "collections": results["mongodb"] or [],
        },
        status_code=200 if healthy else 503,
    )


@router.get("/launches")
def launches(
    provider_id: str | None = None,
    orbit: str | None = None,
    page: int = 1,
    page_size: int = Query(catalog.DEFAULT_PAGE_SIZE, le=100),
    past: bool = False,
    db: Database = Depends(get_database),
) -> dict:
    return catalog.upcoming_launches(
        db,
        provider_id=provider_id,
        orbit=orbit,
        page=page,
        page_size=page_size,
        upcoming=not past,
    )


@router.get("/launches/filters")
def launch_filters(db: Database = Depends(get_database)) -> dict:
    return catalog.launch_filter_options(db)


@router.get("/launches/{launch_id}")
def launch(launch_id: str, db: Database = Depends(get_database)) -> dict:
    found = catalog.launch_detail(db, launch_id)
    if found is None:
        raise HTTPException(status_code=404, detail="launch not found")
    return found


@router.get("/satellites")
def satellites(
    q: str | None = None,
    constellation: str | None = None,
    limit: int = Query(catalog.DEFAULT_PAGE_SIZE, le=100),
    db: Database = Depends(get_database),
) -> list[dict]:
    return catalog.search_satellites(db, text=q, constellation=constellation, limit=limit)


@router.get("/satellites/{satellite_id}")
def satellite(satellite_id: str, db: Database = Depends(get_database)) -> dict:
    found = catalog.satellite_detail(db, satellite_id=satellite_id)
    if found is None:
        raise HTTPException(status_code=404, detail="satellite not found")
    return found


@router.get("/agencies/{agency_id}")
def agency(agency_id: str, db: Database = Depends(get_database)) -> dict:
    found = catalog.agency_detail(db, agency_id)
    if found is None:
        raise HTTPException(status_code=404, detail="agency not found")
    return found


@router.get("/pads/near")
def pads_near(
    lat: float,
    lon: float,
    radius_km: float = catalog.DEFAULT_RADIUS_KM,
    db: Database = Depends(get_database),
) -> list[dict]:
    return catalog.pads_near(db, lon=lon, lat=lat, radius_km=radius_km)


@router.get("/constellations")
def constellations(db: Database = Depends(get_database)) -> list[dict]:
    return catalog.constellation_summary(db)


@router.get("/users")
def users(db: Database = Depends(get_database)) -> list[dict]:
    return catalog.demo_users(db)


@router.get("/users/{username}/follows")
def user_follows(username: str, db: Database = Depends(get_database)) -> dict:
    """FR-23: the satellites a demo user follows, read from Dgraph."""
    import grpc
    from pydgraph.errors import ConnectionError as DgraphConnectionError

    from ..queries import graph

    user = catalog.get_user(db, username)
    if user is None:
        raise HTTPException(status_code=404, detail="user not found")
    try:
        with closing(dgraph.get_client(Settings())) as client:
            followed = graph.followed_satellites(client, user["_id"])
    except graph.DuplicateEntityError as exc:
        raise HTTPException(status_code=409, detail="Multiple nodes share that account ID.") from exc
    except (grpc.RpcError, DgraphConnectionError) as exc:
        raise HTTPException(status_code=503, detail="The graph is temporarily unavailable.") from exc
    if followed is None:
        raise HTTPException(status_code=409, detail="The account is not synced to the graph yet.")
    return {"username": username, "satellites": followed}
