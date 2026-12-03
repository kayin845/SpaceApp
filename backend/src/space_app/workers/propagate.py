"""Propagation job: minute positions and observer passes into Cassandra (UC-17, UC-24).

    python -m space_app.workers.propagate                    # scheduled refresh: next 24 h
    python -m space_app.workers.propagate --initial          # also the last 24 h (as the seed)
    python -m space_app.workers.propagate --norad 25544 -v   # just the ISS
    python -m space_app.workers.propagate --limit 50         # first 50, for development

Workflow:
  1. Read the tracked set from MongoDB (satellites with tracked = true, not decayed).
  2. For each satellite, read its newest element set from Cassandra
     (orbital_elements_by_satellite_month, month taken from MongoDB's
     latest_elements_epoch).
  3. SGP4 (through skyfield) for every minute from now - hours_back to
     now + TRACK_HOURS_AHEAD; write the rows to positions_by_satellite_day (14-day
     TTL), with the source epoch and generated_at.
  4. Passes above MIN_ELEVATION_DEG over each observer (users.observer_id and
     users.settings.observer in MongoDB; the .env observer if none) for the next
     TRACK_HOURS_AHEAD hours: rise, highest point and set, into
     observations_by_observer_day; superseded predictions of the same satellites
     are deleted.

The seed (and --initial) also computes the past TRACK_HOURS_BACK hours of positions
and passes, so the "last 24 h" of the ground track and today's passes exist right
after a fresh seed (FR-07, FR-24, UC-17 step 4).
A scheduled refresh computes only the next 24 hours; retained rows give the past. A satellite without an element set, or whose
elements SGP4 rejects, is skipped and logged (UC-17 3a, 4a).
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Iterable, Sequence

from ..config import Settings

log = logging.getLogger("propagate")

RISE, CULMINATE, SET = 0, 1, 2  # skyfield find_events codes


# ---------------------------------------------------------------- pure helpers (no skyfield)
def floor_minute(t: datetime) -> datetime:
    return t.astimezone(timezone.utc).replace(second=0, microsecond=0)


def time_grid(now: datetime, hours_back: int, hours_ahead: int) -> list[datetime]:
    """Whole UTC minutes from now - hours_back to now + hours_ahead, both included."""
    start = floor_minute(now) - timedelta(hours=hours_back)
    n = 60 * (hours_back + hours_ahead) + 1
    return [start + timedelta(minutes=i) for i in range(n)]


@dataclass
class PassEvents:
    rise: datetime
    culminations: list[datetime]
    set: datetime


def group_events(times: Sequence[datetime], codes: Sequence[int]) -> list[PassEvents]:
    """Turn skyfield's flat event list into complete passes.

    A pass is rise, one or more culminations, set. Events before the first rise
    (a pass already in progress at the window start) and a rise without its set
    (cut off by the window end) are dropped: a row needs all three times.
    """
    passes, rise, culms = [], None, []
    for t, code in zip(times, codes):
        if code == RISE:
            rise, culms = t, []
        elif code == CULMINATE and rise is not None:
            culms.append(t)
        elif code == SET and rise is not None:
            if culms:
                passes.append(PassEvents(rise, culms, t))
            rise, culms = None, []
    return passes


# ---------------------------------------------------------------- MongoDB side
def load_tracked(db, norad_ids: Iterable[int] | None = None, limit: int | None = None) -> list[dict]:
    """The tracked set: tracked and not decayed (decay_date is absent when None)."""
    query: dict = {"tracked": True, "decay_date": None}
    if norad_ids:
        query["norad_id"] = {"$in": list(norad_ids)}
    cursor = db.satellites.find(
        query, {"norad_id": 1, "name": 1, "latest_elements_epoch": 1}
    ).sort("norad_id", 1)
    if limit:
        cursor = cursor.limit(limit)
    return list(cursor)


def load_observers(db, settings: Settings) -> list[dict]:
    """One entry per distinct users.observer_id, located by users.settings.observer.

    The observer location therefore lives only in MongoDB; Cassandra's observer_id
    is the same string. Falls back to the .env observer when no user has one.
    """
    observers: dict[str, dict] = {}
    for u in db.users.find(
        {"observer_id": {"$type": "string"}}, {"observer_id": 1, "settings.observer": 1}
    ):
        obs = (u.get("settings") or {}).get("observer") or {}
        coords = (obs.get("location") or {}).get("coordinates")
        if not coords:
            log.warning("user %s: observer_id without a location, ignored", u["_id"])
            continue
        lon, lat = coords  # GeoJSON order
        observers.setdefault(
            u["observer_id"],
            {"observer_id": u["observer_id"], "lat": lat, "lon": lon,
             "alt_m": obs.get("altitude_m") or 0},
        )
    if not observers:
        log.info("no MongoDB user has an observer_id; using the .env observer")
        return [{"observer_id": settings.observer_id, "lat": settings.observer_lat,
                 "lon": settings.observer_lon, "alt_m": settings.observer_alt_m}]
    return list(observers.values())


# ---------------------------------------------------------------- skyfield side
def build_satellite(element_row: dict, ts):
    """SGP4 model from the raw GP record kept in the omm column."""
    from sgp4 import omm
    from sgp4.api import Satrec
    from skyfield.api import EarthSatellite

    fields = {k: str(v) for k, v in json.loads(element_row["omm"]).items()}
    satrec = Satrec()
    omm.initialize(satrec, fields)
    return EarthSatellite.from_satrec(satrec, ts)


def propagate_positions(sat, ts, grid: list[datetime]) -> dict | None:
    """Sub-satellite point, altitude and speed for every minute; None if SGP4 fails."""
    import numpy as np
    from skyfield.api import wgs84

    t = ts.from_datetimes(grid)
    geocentric = sat.at(t)
    sub = wgs84.subpoint_of(geocentric)
    lat = sub.latitude.degrees
    lon = sub.longitude.degrees
    alt = wgs84.height_of(geocentric).km
    speed = np.linalg.norm(geocentric.velocity.km_per_s, axis=0)
    if not (np.isfinite(lat).all() and np.isfinite(alt).all() and np.isfinite(speed).all()):
        return None
    return {"lat": lat, "lon": lon, "alt": alt, "speed": speed}


def compute_passes(sat, observer, ts, start: datetime, end: datetime, min_elev: float) -> list[dict]:
    t_events, codes = sat.find_events(
        observer, ts.from_datetime(start), ts.from_datetime(end), altitude_degrees=min_elev
    )
    # whole seconds: the same instant is then the same primary key on every run
    times = [t.utc_datetime().replace(microsecond=0) for t in t_events]
    passes = []
    for p in group_events(times, list(codes)):
        # several culminations are possible on a long pass; keep the highest
        best_t, best_elev = None, -math.inf
        for c in p.culminations:
            elev = float((sat - observer).at(ts.from_datetime(c)).altaz()[0].degrees)
            if elev > best_elev:
                best_t, best_elev = c, elev
        passes.append(
            {"rise_ts": p.rise, "culminate_ts": best_t, "set_ts": p.set,
             "max_elev_deg": round(float(best_elev), 2)}
        )
    return passes


# ---------------------------------------------------------------- the job
def run(
    settings: Settings,
    db,
    session,
    now: datetime | None = None,
    norad_ids: Iterable[int] | None = None,
    limit: int | None = None,
    hours_back: int | None = None,
    hours_ahead: int | None = None,
    passes: bool = True,
) -> dict:
    from skyfield.api import load, wgs84

    from ..stores import cassandra

    now = floor_minute(now or datetime.now(timezone.utc))
    # when this computation ran (millisecond precision, as Cassandra stores it)
    wall = datetime.now(timezone.utc)
    generated_at = wall.replace(microsecond=wall.microsecond // 1000 * 1000)
    hours_back = settings.track_hours_back if hours_back is None else hours_back
    hours_ahead = settings.track_hours_ahead if hours_ahead is None else hours_ahead
    grid = time_grid(now, hours_back, hours_ahead)
    # Passes cover the same window as the positions: on the seed the past hours too,
    # so today's partition has rise/culminate/set rows whatever the seed time (FR-24);
    # the home page shows only those still to come.
    pass_start = now - timedelta(hours=hours_back)
    pass_end = now + timedelta(hours=hours_ahead)
    concurrency = settings.cassandra_write_concurrency

    ts = load.timescale()  # built-in leap-second and Delta T tables, no download
    observers = [
        (o["observer_id"], wgs84.latlon(o["lat"], o["lon"], elevation_m=o["alt_m"]))
        for o in (load_observers(db, settings) if passes else [])
    ]

    summary = {
        "satellites_propagated": 0,
        "skipped_no_elements": 0,
        "skipped_errors": 0,
        "positions_written": 0,
        "passes_written": 0,
        "passes_replaced": 0,
    }
    pass_rows: dict[str, list[dict]] = {oid: [] for oid, _ in observers}
    pass_ids = []
    tracked = load_tracked(db, norad_ids, limit)
    log.info(
        "propagating %d satellites, %d minutes each (%s to %s)",
        len(tracked), len(grid), grid[0].isoformat(), grid[-1].isoformat(),
    )
    started = time.monotonic()

    for i, s in enumerate(tracked, 1):
        norad = s["norad_id"]
        element = cassandra.latest_element_set(session, norad, s.get("latest_elements_epoch"))
        if element is None:
            summary["skipped_no_elements"] += 1
            log.info("NORAD %s: no element set in Cassandra, skipped", norad)
            continue
        try:
            sat = build_satellite(element, ts)
            pos = propagate_positions(sat, ts, grid)
        except Exception as exc:  # malformed OMM, SGP4 init errors
            pos, err = None, exc
        else:
            err = None
        if pos is None:
            summary["skipped_errors"] += 1
            log.warning("NORAD %s: propagation failed (%s), skipped", norad, err or "SGP4 error")
            continue

        rows = [
            {
                "norad_id": norad,
                "day": t.date(),
                "ts": t,
                "lat_deg": round(float(pos["lat"][k]), 5),
                "lon_deg": round(float(pos["lon"][k]), 5),
                "alt_km": round(float(pos["alt"][k]), 3),
                "speed_kms": round(float(pos["speed"][k]), 4),
                "elements_epoch": element["epoch"],
                "generated_at": generated_at,
            }
            for k, t in enumerate(grid)
        ]
        summary["positions_written"] += cassandra.insert_positions(session, rows, concurrency)
        summary["satellites_propagated"] += 1

        for observer_id, observer in observers:
            for p in compute_passes(sat, observer, ts, pass_start, pass_end, settings.min_elevation_deg):
                pass_rows[observer_id].append(
                    {
                        "observer_id": observer_id,
                        "day": p["rise_ts"].date(),
                        "norad_id": norad,
                        "sat_name": s.get("name"),  # copy of satellites.name
                        "generated_at": generated_at,
                        **p,
                    }
                )
        if observers:
            pass_ids.append(norad)

        if i % 50 == 0:
            log.info("%d/%d satellites, %.0f s", i, len(tracked), time.monotonic() - started)

    for observer_id, _ in observers:
        if not pass_ids:
            break
        result = cassandra.replace_passes(
            session, observer_id, pass_start, pass_end, pass_ids, pass_rows[observer_id], concurrency
        )
        summary["passes_written"] += result["written"]
        summary["passes_replaced"] += result["deleted"]
    summary["observers"] = [oid for oid, _ in observers]

    summary["seconds"] = round(time.monotonic() - started, 1)
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Compute minute positions and passes into Cassandra.")
    ap.add_argument("--norad", type=int, action="append", help="only this NORAD number (repeatable)")
    ap.add_argument("--limit", type=int, help="only the first N tracked satellites")
    ap.add_argument(
        "--initial", action="store_true",
        help="also compute the past TRACK_HOURS_BACK hours, as the seed does",
    )
    ap.add_argument("--hours-back", type=int, help="override the past window (default 0, or TRACK_HOURS_BACK with --initial)")
    ap.add_argument("--hours-ahead", type=int, help="default TRACK_HOURS_AHEAD (24)")
    ap.add_argument("--no-passes", action="store_true", help="positions only")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(name)s: %(message)s",
    )

    from ..stores import cassandra
    from ..stores.mongo import get_db

    settings = Settings()
    try:
        db = get_db(settings)
    except Exception as exc:
        log.error("MongoDB is not reachable: %s", str(exc).split(" (configured")[0])
        return 1
    try:
        session = cassandra.get_session(settings, keyspace=False)
        cassandra.ensure_schema(session, settings)
    except Exception as exc:
        log.error(
            "Cassandra is not reachable at %s:%s: %s",
            settings.cassandra_host, settings.cassandra_port, exc,
        )
        return 1
    try:
        summary = run(
            settings, db, session,
            norad_ids=args.norad, limit=args.limit,
            hours_back=(
                args.hours_back if args.hours_back is not None
                else (settings.track_hours_back if args.initial else 0)
            ),
            hours_ahead=args.hours_ahead,
            passes=not args.no_passes,
        )
    finally:
        session.cluster.shutdown()
    for k, v in summary.items():
        log.info("%-22s %s", k, v)
    return 0 if summary["satellites_propagated"] or not summary["skipped_errors"] else 3


if __name__ == "__main__":
    sys.exit(main())
