"""Server-rendered pages. A request from HTMX gets only the fragment it asked for."""

from __future__ import annotations

from contextlib import closing
from typing import Annotated, Literal
from urllib.parse import quote

import grpc
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.encoders import jsonable_encoder
from fastapi.responses import RedirectResponse
from pydgraph.errors import AbortedError, ConnectionError as DgraphConnectionError
from pymongo.database import Database

from ..config import Settings
from ..queries import catalog, graph
from ..stores import dgraph
from ..workers.ingest import quality_report
from .deps import USER_COOKIE, current_user, get_database

router = APIRouter(include_in_schema=False)

PROVIDER_CHART_LIMIT = 10
FOLLOW_SYNC_REQUIRED = "Follow is unavailable until this satellite and your account are synced to the graph."
GRAPH_UNAVAILABLE = (grpc.RpcError, DgraphConnectionError)


def _render(request: Request, name: str, context: dict, *, status_code: int = 200):
    from .main import templates

    return templates.TemplateResponse(request, name, context, status_code=status_code)


def _is_htmx(request: Request) -> bool:
    return request.headers.get("HX-Request") == "true"


# ---------------------------------------------------------------- home
@router.get("/")
def home(
    request: Request,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    counts = {
        name: db[name].count_documents({})
        for name in ("launches", "satellites", "agencies", "rockets", "pads")
    }
    context = {
        "user": user,
        "users": catalog.demo_users(db),
        "counts": counts,
        "next_launches": catalog.upcoming_launches(db, page_size=5)["items"],
    }
    if user:
        context.update(_followed(user))
    return _render(request, "home.html", context)


def _followed(user: dict) -> dict:
    """FR-23: the followed list, or the message to show instead."""
    try:
        with closing(dgraph.get_client(Settings())) as client:
            followed = graph.followed_satellites(client, user["_id"])
    except graph.DuplicateEntityError:
        return {"follows_error": "The graph contains duplicate records for this account."}
    except GRAPH_UNAVAILABLE:
        return {"follows_error": "Followed satellites are temporarily unavailable because the graph could not be reached."}
    if followed is None:
        return {"follows_error": "Followed satellites appear once your account is synced to the graph."}
    return {"followed": followed}


# ---------------------------------------------------------------- sign in
@router.post("/signin")
def signin(username: str = Form(...)):
    response = RedirectResponse("/", status_code=303)
    response.set_cookie(USER_COOKIE, username, httponly=True, samesite="lax")
    return response


@router.post("/signout")
def signout():
    response = RedirectResponse("/", status_code=303)
    response.delete_cookie(USER_COOKIE)
    return response


# ---------------------------------------------------------------- launch list
@router.get("/launches")
def launches(
    request: Request,
    provider: str | None = None,
    orbit: str | None = None,
    page: int = 1,
    past: bool = False,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    result = catalog.upcoming_launches(
        db, provider_id=provider, orbit=orbit, page=page, upcoming=not past
    )
    context = {
        "user": user,
        "result": result,
        "filters": catalog.launch_filter_options(db),
        "selected": {"provider": provider, "orbit": orbit, "past": past},
    }
    if _is_htmx(request):
        return _render(request, "_launch_table.html", context)
    return _render(request, "launches.html", context)


# ---------------------------------------------------------------- launch page
@router.get("/launches/{launch_id}")
def launch(
    request: Request,
    launch_id: str,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    found = catalog.launch_detail(db, launch_id)
    if found is None:
        raise HTTPException(status_code=404)
    return _render(request, "launch.html", {"user": user, "launch": found})


# ---------------------------------------------------------------- satellite search
@router.get("/satellites")
def satellites(
    request: Request,
    q: str | None = None,
    constellation: str | None = None,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    results, message = [], None
    if q or constellation:
        try:
            results = catalog.search_satellites(db, text=q, constellation=constellation)
        except catalog.ValidationError as exc:
            message = str(exc)
    context = {
        "user": user,
        "results": results,
        "message": message,
        "constellations": catalog.constellations(db),
        "selected": {"q": q or "", "constellation": constellation},
        "searched": bool(q or constellation),
    }
    if _is_htmx(request):
        return _render(request, "_satellite_table.html", context)
    return _render(request, "satellites.html", context)


# ---------------------------------------------------------------- satellite page
@router.get("/satellites/{satellite_id}")
def satellite(
    request: Request,
    satellite_id: str,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    found = catalog.satellite_detail(db, satellite_id=satellite_id)
    if found is None:
        raise HTTPException(status_code=404)
    context = {"user": user, "satellite": found}
    if user:
        try:
            with closing(dgraph.get_client(Settings())) as client:
                following = graph.satellite_following(client, user["_id"], satellite_id)
            if following is None:
                context["follow_error"] = FOLLOW_SYNC_REQUIRED
            else:
                context["following"] = following
        except graph.DuplicateEntityError:
            context["follow_error"] = "The graph contains duplicate records for this account or satellite."
        except GRAPH_UNAVAILABLE:
            context["follow_error"] = "Follow is temporarily unavailable because the graph could not be reached."
    return _render(request, "satellite.html", context)


@router.post("/satellites/{satellite_id}/follow")
def satellite_follow(
    request: Request,
    satellite_id: str,
    action: Annotated[Literal["follow", "unfollow"], Form()],
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    found = catalog.satellite_detail(db, satellite_id=satellite_id)
    if found is None:
        raise HTTPException(status_code=404)
    context = {"user": user, "satellite": found}
    if not user:
        return _render(request, "satellite.html", context, status_code=401)

    status_code = 409
    try:
        with closing(dgraph.get_client(Settings())) as client:
            updated = graph.set_satellite_follow(
                client, user["_id"], satellite_id, following=action == "follow"
            )
        if updated:
            return RedirectResponse(f"/satellites/{quote(satellite_id, safe='')}", status_code=303)
        context["follow_error"] = FOLLOW_SYNC_REQUIRED
    except graph.DuplicateEntityError:
        context["follow_error"] = "The graph contains duplicate records for this account or satellite."
    except AbortedError:
        context["follow_error"] = "The follow change was interrupted. Reload the page and try again."
    except GRAPH_UNAVAILABLE:
        context["follow_error"] = "Could not confirm the follow change. Reload the page before retrying."
        status_code = 503
    return _render(request, "satellite.html", context, status_code=status_code)


# ---------------------------------------------------------------- agency page
@router.get("/agencies/{agency_id}")
def agency(
    request: Request,
    agency_id: str,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    found = catalog.agency_detail(db, agency_id)
    if found is None:
        raise HTTPException(status_code=404)
    return _render(request, "agency.html", {"user": user, "agency": found})


# ---------------------------------------------------------------- pads near a point
@router.get("/pads")
def pads(
    request: Request,
    lat: float = 28.5,
    lon: float = -80.6,
    radius_km: float = catalog.DEFAULT_RADIUS_KM,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    results, message = [], None
    try:
        results = catalog.pads_near(db, lon=lon, lat=lat, radius_km=radius_km)
    except catalog.ValidationError as exc:
        message = str(exc)
    return _render(
        request,
        "pads.html",
        {
            "user": user,
            "pads": results,
            # handed to the map script as JSON, so dates and floats stay valid
            "pads_json": jsonable_encoder(results),
            "message": message,
            "centre": {"lat": lat, "lon": lon, "radius_km": radius_km},
        },
    )


@router.get("/pads/{pad_id}")
def pad(
    request: Request,
    pad_id: str,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    record = db["pads"].find_one({"_id": pad_id})
    if record is None:
        raise HTTPException(status_code=404)
    return _render(request, "catalog_source.html", {"user": user, "record": record, "entity_type": "pad"})


# ---------------------------------------------------------------- overview
@router.get("/overview")
def overview(
    request: Request,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    providers = catalog.launch_filter_options(db)["providers"]
    return _render(
        request,
        "overview.html",
        {
            "user": user,
            "providers": providers,
            "chart_providers": providers[:PROVIDER_CHART_LIMIT],
            "constellations": catalog.constellation_summary(db),
            "quality": quality_report(db),
        },
    )
