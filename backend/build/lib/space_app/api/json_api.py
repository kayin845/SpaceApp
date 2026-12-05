"""JSON endpoints. The proposal makes the gateway the only reader of the databases,
so the pages and any other client go through the same functions."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from pymongo.database import Database

from ..queries import catalog
from .deps import get_database

router = APIRouter(prefix="/api", tags=["catalog"])


@router.get("/health")
def health(db: Database = Depends(get_database)) -> dict:
    return {"status": "ok", "collections": sorted(db.list_collection_names())}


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
