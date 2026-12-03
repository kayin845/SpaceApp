"""Server-rendered pages. A request from HTMX gets only the fragment it asked for."""

from __future__ import annotations

import logging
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
from ..queries import catalog, graph, tracking
from ..stores import dgraph
from ..workers.ingest import quality_report
from .deps import USER_COOKIE, current_user, get_cassandra, get_database
from .tracking import (
    CASSANDRA_UNAVAILABLE,
    POSITION_UNAVAILABLE,
    SINGLE_POINT_NOTE,
    TRACK_UNAVAILABLE,
    followed_norad_ids,
    followed_passes,
    observer_of,
)

router = APIRouter(include_in_schema=False)
log = logging.getLogger(__name__)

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
    """FR-23 followed list and FR-25 passes, or the messages to show instead."""
    followed, error = followed_norad_ids(user)
    if error:
        return {"follows_error": error, "observer": observer_of(user)}
    try:
        passes = followed_passes(get_cassandra(), user, followed)
    except Exception as exc:  # a Cassandra timeout must not take the home page down
        log.warning("passes unavailable: %s: %s", type(exc).__name__, exc)
        passes = {"observer": observer_of(user), "passes": [],
                  "message": "Passes are temporarily unavailable."}
    return {"followed": followed, "passes": passes["passes"],
            "passes_message": passes["message"], "observer": passes["observer"]}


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
    context = {"user": user, "satellite": found, **_tracking(found)}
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


def _position(session, sat: dict) -> dict:
    """FR-18 tiles: the current-minute row or the message instead."""
    if session is None:
        return {"position": None, "position_message": CASSANDRA_UNAVAILABLE}
    try:
        row = tracking.current_position(session, sat["norad_id"])
    except Exception as exc:
        log.warning("position unavailable: %s: %s", type(exc).__name__, exc)
        return {"position": None, "position_message": CASSANDRA_UNAVAILABLE}
    return {"position": row, "position_message": None if row else POSITION_UNAVAILABLE}


def _tracking(sat: dict) -> dict:
    """Cassandra panels of the satellite page: position, ground track, altitude."""
    session = get_cassandra()
    context = _position(session, sat)
    if session is None:
        return {**context, "track_message": CASSANDRA_UNAVAILABLE,
                "history_message": CASSANDRA_UNAVAILABLE}
    norad = sat["norad_id"]
    try:
        window = tracking.track_window(session, norad)
        history = tracking.element_history(
            session, norad, sat.get("latest_elements_epoch"),
            months=Settings().elements_history_months,
        )
    except Exception as exc:
        log.warning("tracking unavailable for %s: %s: %s", norad, type(exc).__name__, exc)
        return {**context, "track_message": CASSANDRA_UNAVAILABLE,
                "history_message": CASSANDRA_UNAVAILABLE}

    def line(points):
        return [[p["lat_deg"], p["lon_deg"]] for p in points]

    current = context["position"]
    if window["past"] or window["future"]:
        context["track_json"] = {
            "past": line(window["past"]),
            "future": line(window["future"]),
            "current": [current["lat_deg"], current["lon_deg"]] if current else None,
            "start": window["past"][0]["ts"] if window["past"] else window["future"][0]["ts"],
            "end": window["future"][-1]["ts"] if window["future"] else window["past"][-1]["ts"],
            "now": window["now"],
        }
        context["track_json"] = jsonable_encoder(context["track_json"])
        context["track_points"] = len(window["past"]) + len(window["future"]) - (
            1 if window["past"] and window["future"] else 0
        )
    else:
        context["track_message"] = TRACK_UNAVAILABLE
    if history:
        context["history"] = history
        context["history_json"] = jsonable_encoder(
            [{"epoch": h["epoch"], "alt": h["mean_altitude_km"]} for h in history]
        )
        context["history_note"] = SINGLE_POINT_NOTE if len(history) == 1 else None
    else:
        context["history_message"] = "No element sets are stored for this satellite yet."
    return context


@router.get("/satellites/{satellite_id}/position")
def satellite_position(
    request: Request,
    satellite_id: str,
    db: Database = Depends(get_database),
):
    """The position tiles alone, refreshed by HTMX every minute (UC-18 step 3)."""
    found = catalog.satellite_detail(db, satellite_id=satellite_id)
    if found is None:
        raise HTTPException(status_code=404)
    return _render(request, "_position.html",
                   {"satellite": found, **_position(get_cassandra(), found)})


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
    context = {"user": user, "satellite": found, **_tracking(found)}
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
