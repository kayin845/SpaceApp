"""CelesTrak"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from ..config import Settings
from .http_cache import fetch_json

# readable status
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


def fetch_satcat(settings: Settings, group: str, offline: bool) -> list[dict]:
    url = f"{settings.celestrak_base}/satcat/records.php?GROUP={group}&FORMAT=json"
    return fetch_json(
        url,
        settings.snapshot_dir / "celestrak" / f"satcat_{group}.json",
        settings.celestrak_cache_seconds,
        offline,
        settings.user_agent,
    )


def fetch_gp(settings: Settings, group: str, offline: bool) -> list[dict]:
    url = f"{settings.celestrak_base}/NORAD/elements/gp.php?GROUP={group}&FORMAT=json"
    return fetch_json(
        url,
        settings.snapshot_dir / "celestrak" / f"gp_{group}.json",
        settings.celestrak_cache_seconds,
        offline,
        settings.user_agent,
    )


# This is completely neccessary!! I found a lot of weird bugs without this
def _date(s: str | None) -> datetime | None:
    if not s:
        return None
    return datetime.fromisoformat(s[:10]).replace(tzinfo=timezone.utc)


def parse_epoch(s: str | None) -> datetime | None:
    if not s:
        return None
    dt = datetime.fromisoformat(s.replace("Z", ""))
    return dt.replace(tzinfo=timezone.utc)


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


def map_satcat(rec: dict, group: str) -> dict:
    norad = int(rec["NORAD_CAT_ID"])
    apogee, perigee = _float(rec.get("APOGEE")), _float(rec.get("PERIGEE"))
    return {
        "_id": f"sat_{norad}",
        "norad_id": norad,
        "intl_designator": rec.get("OBJECT_ID"),
        "name": rec.get("OBJECT_NAME"),
        "object_type": rec.get("OBJECT_TYPE"),
        "owner": rec.get("OWNER"),
        "status": STATUS.get(
            (rec.get("OPS_STATUS_CODE") or "?").strip() or "?", "unknown"
        ),
        "launch_date": _date(rec.get("LAUNCH_DATE")),
        "decay_date": _date(rec.get("DECAY_DATE")),
        "orbit": {
            "class": orbit_class(apogee, perigee),
            "inclination_deg": _float(rec.get("INCLINATION")),
            "period_min": _float(rec.get("PERIOD")),
            "apogee_km": apogee,
            "perigee_km": perigee,
        },
        "constellation": CONSTELLATIONS.get(group),
        "tracked": True,
    }
