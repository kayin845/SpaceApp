"""Launch Library 2: fetch launches and map them to launches, agencies, rockets and pads documents."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import datetime
from typing import Any

from ..config import Settings
from .http_cache import SourceError, fetch_json

log = logging.getLogger(__name__)
KINDS = ("upcoming", "previous")
# These ISRO missions connect the older OneWeb satellites to their launches.
HISTORICAL_LAUNCHES = (
    ("76916ac0-5eab-4267-8e34-96a7e24bca8a", "2022-138"),
    ("6321fcb8-9d97-499c-9564-e58477f70fe5", "2023-043"),
)
HISTORICAL_CACHE_SECONDS = 30 * 24 * 60 * 60


def fetch_launches(settings: Settings, kind: str, offline: bool) -> list[dict]:
    url = (
        f"{settings.ll2_base}/launches/{kind}/?limit={settings.ll2_limit}&mode=detailed"
    )
    data = fetch_json(
        url,
        settings.snapshot_dir / "ll2" / f"launches_{kind}.json",
        settings.ll2_cache_seconds,
        offline,
        settings.user_agent,
    )
    return data.get("results", [])


def fetch_historical_launches(settings: Settings, offline: bool) -> Iterator[dict]:
    for launch_id, designator in HISTORICAL_LAUNCHES:
        path = settings.snapshot_dir / "ll2" / f"launch_{launch_id}.json"
        url = f"{settings.ll2_base}/launches/{launch_id}/?mode=detailed"
        try:
            data = fetch_json(url, path, HISTORICAL_CACHE_SECONDS, offline, settings.user_agent)
        except SourceError as exc:
            log.warning("Historical launch %s unavailable: %s", designator, exc)
            continue
        if not isinstance(data, dict) or data.get("id") != launch_id or data.get("launch_designator") != designator:
            raise SourceError(f"Unexpected Launch Library 2 record for {designator} in {path}")
        yield data


# ---------------------------------------------------------------- small helpers
def _name(x: Any) -> str | None:
    return x.get("name") if isinstance(x, dict) else x


def _abbrev(x: Any) -> str | None:
    return (x.get("abbrev") or x.get("name")) if isinstance(x, dict) else x


def _country(x: Any) -> str | None:
    """Accepts "USA", {"alpha_3_code": "USA"} or [{"alpha_3_code": "USA"}, ...]."""
    if isinstance(x, list):
        x = x[0] if x else None
    if isinstance(x, dict):
        return (
            x.get("alpha_3_code")
            or x.get("alpha_2_code")
            or x.get("code")
            or x.get("name")
        )
    return x


def _float(x: Any) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def parse_dt(s: str | None) -> datetime | None:
    if not s:
        return None
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def agency_id(raw_id: Any) -> str:
    return f"agency_{raw_id}"


# ---------------------------------------------------------------- mapping
def map_agency(a: dict) -> dict:
    return {
        "_id": agency_id(a["id"]),
        "name": a.get("name"),
        "abbrev": a.get("abbrev"),
        "type": _name(a.get("type")),
        "country_code": _country(a.get("country_code") or a.get("country")),
        "description": a.get("description"),
    }


def map_rocket(conf: dict) -> dict:
    family = conf.get("family")
    if not family and conf.get("families"):
        family = _name(conf["families"][0])
    manufacturer = conf.get("manufacturer")
    return {
        "_id": f"rocket_{conf['id']}",
        "name": conf.get("full_name") or conf.get("name"),
        "description": conf.get("description"),
        "family": family,
        "variant": conf.get("variant"),
        "manufacturer": (
            {"_id": agency_id(manufacturer["id"]), "name": manufacturer.get("name")}
            if isinstance(manufacturer, dict) and "id" in manufacturer
            else None
        ),
        "reusable": conf.get("reusable"),
        "leo_capacity_kg": conf.get("leo_capacity"),
        "gto_capacity_kg": conf.get("gto_capacity"),
    }


def map_pad(p: dict) -> dict:
    loc = p.get("location") or {}
    lat, lon = _float(p.get("latitude")), _float(p.get("longitude"))
    return {
        "_id": f"pad_{p['id']}",
        "name": p.get("name"),
        "location_name": loc.get("name"),
        "country_code": _country(loc.get("country_code") or loc.get("country")),
        # GeoJSON order is [longitude, latitude]; LL2 sends both as strings
        "location": {"type": "Point", "coordinates": [lon, lat]}
        if lat is not None and lon is not None
        else None,
    }


def map_launch(raw: dict) -> dict:
    """Returns {"launch": doc, "agencies": [(doc, role)], "rocket": doc|None, "pad": doc|None}."""
    lsp = raw.get("launch_service_provider") or {}
    conf = (raw.get("rocket") or {}).get("configuration") or {}
    pad = raw.get("pad") or {}
    mission = raw.get("mission")

    rocket_doc = map_rocket(conf) if "id" in conf else None
    pad_doc = map_pad(pad) if "id" in pad else None

    agencies: list[tuple[dict, str]] = []
    if "id" in lsp:
        agencies.append((map_agency(lsp), "provider"))
    if isinstance(conf.get("manufacturer"), dict) and "id" in conf["manufacturer"]:
        agencies.append((map_agency(conf["manufacturer"]), "manufacturer"))

    launch = {
        "_id": f"launch_{raw['id']}",
        "name": raw.get("name"),
        "net": parse_dt(raw.get("net")),
        "status": _abbrev(raw.get("status")),
        # Extended Reference: _id plus the fields list pages show
        "provider": {
            "_id": agency_id(lsp["id"]),
            "name": lsp.get("name"),
            "abbrev": lsp.get("abbrev"),
        }
        if "id" in lsp
        else None,
        "rocket": {"_id": rocket_doc["_id"], "name": rocket_doc["name"]}
        if rocket_doc
        else None,
        "pad": {
            "_id": pad_doc["_id"],
            "name": pad_doc["name"],
            "country_code": pad_doc["country_code"],
        }
        if pad_doc
        else None,
        "mission": {
            "name": mission.get("name"),
            "type": mission.get("type"),
            "description": mission.get("description"),
            "orbit": _abbrev(mission.get("orbit")),
        }
        if isinstance(mission, dict)
        else None,
        # International designator of the launch (e.g. "1998-067"), used to match satellites.
        # Only stored when the API provides it.
        "launch_designator": raw.get("launch_designator"),
    }
    return {
        "launch": launch,
        "agencies": agencies,
        "rocket": rocket_doc,
        "pad": pad_doc,
    }
