"""CelesTrak: SATCAT records and GP orbital elements to  satellites documents."""

from __future__ import annotations

import json
import math
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ..config import Settings
from .http_cache import fetch_json

STATUS = {
    "+": "operational",
    "-": "nonoperational",
    "P": "partially operational",
    "B": "backup",
    "S": "spare",
    "X": "extended mission",
    "D": "decayed",
    "?": "unknown",
}
CONSTELLATIONS = {
    "starlink": "Starlink",
    "oneweb": "OneWeb",
    "gps-ops": "GPS",
    "glo-ops": "GLONASS",
    "galileo": "Galileo",
    "beidou": "BeiDou",
    "iridium-NEXT": "Iridium NEXT",
    "planet": "Planet",
}
# Only real constellations are mapped. Purpose groups such as "weather" keep
# constellation = None and are told apart by `source_groups`.

# Earth gravitational parameter (km^3/s^2) and equatorial radius (km)
MU_EARTH = 398_600.4418
R_EARTH = 6_378.137

# "1998-067A" goes to "1998-067"
_DESIGNATOR = re.compile(r"^\s*(\d{4}-\d{3})")


def fetch_satcat(settings: Settings, group: str, offline: bool) -> list[dict]:
    url = f"{settings.celestrak_base}/satcat/records.php?GROUP={group}&FORMAT=json"
    return fetch_json(
        url,
        settings.snapshot_dir / "celestrak" / f"satcat_{group}.json",
        settings.celestrak_cache_seconds,
        offline,
        settings.user_agent,
    )


def gp_snapshot_path(settings: Settings, group: str) -> Path:
    return settings.snapshot_dir / "celestrak" / f"gp_{group}.json"


def fetch_gp(settings: Settings, group: str, offline: bool) -> list[dict]:
    url = f"{settings.celestrak_base}/NORAD/elements/gp.php?GROUP={group}&FORMAT=json"
    return fetch_json(
        url,
        gp_snapshot_path(settings, group),
        settings.celestrak_cache_seconds,
        offline,
        settings.user_agent,
    )


# ---------------------------------------------------------------- small helpers
def _float(x: Any) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


# This is completely neccessary!! I found a lot of weird bugs without this
def _date(s: str | None) -> datetime | None:
    if not s:
        return None
    return datetime.fromisoformat(s[:10]).replace(tzinfo=timezone.utc)


def parse_epoch(s: str | None) -> datetime | None:
    """CelesTrak epochs carry microseconds; BSON dates and Cassandra timestamps both
    keep milliseconds. Truncating here gives MongoDB and Cassandra the identical
    value, so an epoch read from one store matches the other exactly."""
    if not s:
        return None
    dt = datetime.fromisoformat(s.replace("Z", ""))
    dt = dt.replace(microsecond=dt.microsecond // 1000 * 1000)
    return dt.replace(tzinfo=timezone.utc)


def launch_part(intl_designator: str | None) -> str | None:
    """The launch designator shared by every object of one launch."""
    if not intl_designator:
        return None
    m = _DESIGNATOR.match(intl_designator)
    return m.group(1) if m else None


def mean_altitude_km(mean_motion_rev_per_day: float | None) -> float | None:
    """Semi-major axis from Kepler's third law, minus the Earth radius."""
    n = _float(mean_motion_rev_per_day)
    if not n or n <= 0:
        return None
    n_rad_s = n * 2 * math.pi / 86_400
    semi_major_km = (MU_EARTH / n_rad_s**2) ** (1 / 3)
    return round(semi_major_km - R_EARTH, 3)


def orbit_class(apogee: float | None, perigee: float | None) -> str | None:
    """Computed pattern: SATCAT's ORBIT_TYPE is not LEO/GEO, so derive it from altitudes."""
    if apogee is None or perigee is None:
        return None
    if apogee - perigee > 10_000:
        return "HEO"
    mean = (apogee + perigee) / 2
    if mean < 2_000:
        return "LEO"
    if mean < 35_000:
        return "MEO"
    if mean <= 36_500:
        return "GEO"
    return "HEO"


# ---------------------------------------------------------------- mapping
def map_satcat(rec: dict, group: str) -> dict:
    norad = int(rec["NORAD_CAT_ID"])
    apogee, perigee = _float(rec.get("APOGEE")), _float(rec.get("PERIGEE"))
    return {
        "_id": f"sat_{norad}",
        "norad_id": norad,
        "intl_designator": rec.get("OBJECT_ID"),
        "launch_designator": launch_part(rec.get("OBJECT_ID")),
        "name": rec.get("OBJECT_NAME"),
        "object_type": rec.get("OBJECT_TYPE"),
        "owner": rec.get("OWNER"),
        "status": STATUS.get(
            (rec.get("OPS_STATUS_CODE") or "?").strip() or "?", "unknown"
        ),
        "launch_date": _date(rec.get("LAUNCH_DATE")),
        "decay_date": _date(rec.get("DECAY_DATE")),
        "orbit": {
            # no orbit figures means no class
            "class": orbit_class(apogee, perigee),
            "inclination_deg": _float(rec.get("INCLINATION")),
            "period_min": _float(rec.get("PERIOD")),
            "apogee_km": apogee,
            "perigee_km": perigee,
        },
        "constellation": CONSTELLATIONS.get(group),
        "source_groups": [group],
        "tracked": True,
    }


def map_elements(rec: dict) -> dict:
    """Summary of the latest element set (7.1.1). The full history belongs in Cassandra."""
    mean_motion = _float(rec.get("MEAN_MOTION"))
    return {
        "epoch": parse_epoch(rec.get("EPOCH")),
        "mean_motion_rev_per_day": mean_motion,
        "mean_altitude_km": mean_altitude_km(mean_motion),
        "eccentricity": _float(rec.get("ECCENTRICITY")),
        "inclination_deg": _float(rec.get("INCLINATION")),
        "ra_of_asc_node_deg": _float(rec.get("RA_OF_ASC_NODE")),
        "arg_of_pericenter_deg": _float(rec.get("ARG_OF_PERICENTER")),
        "rev_at_epoch": _float(rec.get("REV_AT_EPOCH")),
        # the rest of what SGP4 needs; the full set also lives in Cassandra's omm column
        "mean_anomaly_deg": _float(rec.get("MEAN_ANOMALY")),
        "bstar": _float(rec.get("BSTAR")),
        "mean_motion_dot": _float(rec.get("MEAN_MOTION_DOT")),
        "mean_motion_ddot": _float(rec.get("MEAN_MOTION_DDOT")),
    }


def downloaded_at(snapshot: Path) -> datetime:
    """When the snapshot was downloaded: its mtime, truncated to the millisecond."""
    ms = int(snapshot.stat().st_mtime * 1000)
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


# map_elements keys that are not Cassandra columns (kept on the MongoDB summary only)
_MONGO_ONLY_ELEMENT_FIELDS = ("rev_at_epoch",)


def element_row(rec: dict, fetched_at: datetime) -> dict | None:
    """One GP record -> one current_orbital_by_satellite row (FR-04).

    Built from map_elements, the same mapping that fills satellites.latest_elements
    in MongoDB, so every shared field has the same name, unit and value in both stores.
    None when the record has no NORAD number or no epoch: neither key can be invented.
    """
    elements = map_elements(rec)
    if not rec.get("NORAD_CAT_ID") or elements["epoch"] is None:
        return None
    for field in _MONGO_ONLY_ELEMENT_FIELDS:
        elements.pop(field)
    return {
        "norad_id": int(rec["NORAD_CAT_ID"]),
        **elements,
        # exactly as received, so the SGP4 input can always be rebuilt
        "omm": json.dumps(rec, separators=(",", ":"), sort_keys=True),
        "fetched_at": fetched_at,
    }
