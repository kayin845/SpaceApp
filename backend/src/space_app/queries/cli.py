
from __future__ import annotations

import argparse
import sys
from datetime import datetime

from pymongo.errors import PyMongoError

from ..config import Settings
from ..stores.mongo import get_db
from ..workers.ingest import quality_report
from . import catalog


def _dt(value: datetime | None) -> str:
    return value.strftime("%Y-%m-%d %H:%M") if isinstance(value, datetime) else "TBD"


# ---------------------------------------------------------------- launch list
def cmd_launches(db, args) -> None:
    page = catalog.upcoming_launches(
        db,
        provider_id=args.provider,
        orbit=args.orbit,
        page=args.page,
        page_size=args.page_size,
        upcoming=not args.past,
    )
    if not page["items"]:
        print("No launches match the current filters.")
        return
    label = "past" if args.past else "upcoming"
    print(
        f"{page['total']} {label} launches  -  page {page['page']} of {page['pages']}\n"
    )
    print(f"{'date (UTC)':<17} {'launch':<42} {'provider':<22} {'rocket':<24} orbit")
    for l in page["items"]:
        print(
            f"{_dt(l.get('net')):<17} {(l.get('name') or '')[:41]:<42} "
            f"{((l.get('provider') or {}).get('name') or '')[:21]:<22} "
            f"{((l.get('rocket') or {}).get('name') or '')[:23]:<24} "
            f"{(l.get('mission') or {}).get('orbit') or '-'}"
        )
    print(f"\nids: {', '.join(l['_id'] for l in page['items'][:5])} ...")


# ---------------------------------------------------------------- launch page
def cmd_launch(db, args) -> None:
    launch = catalog.launch_detail(db, args.launch_id)
    if launch is None:
        print(f"Launch not found: {args.launch_id}")
        return
    mission = launch.get("mission") or {}
    provider, rocket, pad = (
        launch.get("provider") or {},
        launch.get("rocket") or {},
        launch.get("pad") or {},
    )
    print(f"{launch.get('name')}\n{'=' * len(str(launch.get('name')))}")
    print(f"  date      {_dt(launch.get('net'))}   status: {launch.get('status')}")
    print(f"  provider  {provider.get('name') or '-'}  ({provider.get('_id') or '-'})")
    print(f"  rocket    {rocket.get('name') or '-'}  ({rocket.get('_id') or '-'})")
    print(f"  pad       {pad.get('name') or '-'}  ({pad.get('_id') or '-'})")
    print(f"  orbit     {mission.get('orbit') or '-'}")
    print(f"\n  {mission.get('description') or 'No mission description'}\n")
    satellites = launch.get("satellites") or []
    print(f"  deployed satellites ({len(satellites)}):")
    for s in satellites:
        print(
            f"      {s.get('norad_id'):<8} {(s.get('name') or '')[:38]:<40} "
            f"{(s.get('orbit') or {}).get('class') or '-':<5} {s.get('status') or ''}"
        )
    if not satellites:
        print("      none linked")


# ---------------------------------------------------------------- satellite search
def cmd_satellites(db, args) -> None:
    rows = catalog.search_satellites(
        db, text=args.name, constellation=args.constellation, limit=args.page_size
    )
    if not rows:
        print("No satellites found")
        return
    print(f"{'norad':<8} {'name':<34} {'constellation':<16} {'class':<6} status")
    for s in rows:
        print(
            f"{s.get('norad_id'):<8} {(s.get('name') or '')[:33]:<34} "
            f"{(s.get('constellation') or '-')[:15]:<16} "
            f"{(s.get('orbit') or {}).get('class') or '-':<6} {s.get('status') or ''}"
        )


# ---------------------------------------------------------------- satellite page
def cmd_satellite(db, args) -> None:
    sat = catalog.satellite_detail(db, satellite_id=args.sat_id, norad_id=args.norad)
    if sat is None:
        print("Satellite not found")
        return
    orbit = sat.get("orbit") or {}
    elements = sat.get("latest_elements") or {}
    print(f"{sat.get('name')}  (NORAD {sat.get('norad_id')})")
    print(f"  intl designator  {sat.get('intl_designator') or '-'}")
    print(f"  owner            {sat.get('owner') or '-'}")
    print(f"  status           {sat.get('status') or '-'}")
    print(f"  object type      {sat.get('object_type') or '-'}")
    print(f"  constellation    {sat.get('constellation') or '-'}")
    print(f"  launch date      {_dt(sat.get('launch_date'))}")
    print(
        f"  orbit            {orbit.get('class') or '-'}  "
        f"apogee {orbit.get('apogee_km')} km, perigee {orbit.get('perigee_km')} km, "
        f"inclination {orbit.get('inclination_deg')} deg, period {orbit.get('period_min')} min"
    )
    if elements:
        print(
            f"  latest elements  epoch {_dt(elements.get('epoch'))}, "
            f"mean altitude {elements.get('mean_altitude_km')} km"
        )
    launch = sat.get("launch")
    if launch:
        print(f"  launch           {launch.get('name')}  ({launch['_id']})")
    else:
        print("  launch           Launch not identified")


# ---------------------------------------------------------------- agency page
def cmd_agency(db, args) -> None:
    agency = catalog.agency_detail(db, args.agency_id)
    if agency is None:
        print(f"Agency not found: {args.agency_id}")
        return
    stats = agency.get("stats") or {}
    print(f"{agency.get('name')}  ({agency.get('abbrev') or '-'})")
    print(f"  type     {agency.get('type') or '-'}")
    print(f"  country  {agency.get('country_code') or '-'}")
    print(f"  roles    {', '.join(agency.get('roles') or []) or '-'}")
    print(f"\n  {(agency.get('description') or 'No description')[:600]}\n")
    if stats:
        print(
            f"  launches {stats.get('total_launches')}  successes {stats.get('successes')}  "
            f"first {_dt(stats.get('first_launch'))}  last {_dt(stats.get('last_launch'))}"
        )
        print("\n  five most recent launches:")
        for l in agency.get("recent_launches") or []:
            print(f"      {_dt(l.get('net')):<17} {l.get('name')}")
    else:
        print("  no launch statistics; this agency builds rockets:")
        for r in agency.get("rockets_built") or []:
            print(f"      {r.get('name')}  (family {r.get('family') or '-'})")


# ---------------------------------------------------------------- pads near a point
def cmd_pads(db, args) -> None:
    rows = catalog.pads_near(db, lon=args.lon, lat=args.lat, radius_km=args.radius)
    if not rows:
        print(f"No launch pads within {args.radius} km of that point.")
        return
    print(f"{len(rows)} pads within {args.radius} km, nearest first\n")
    print(f"{'km':>8}  {'pad':<46} {'place':<34} past launches")
    for p in rows:
        print(
            f"{p['distance_km']:>8}  {(p.get('name') or '')[:45]:<46} "
            f"{(p.get('location_name') or '')[:33]:<34} {p['past_launches']}"
        )


# ---------------------------------------------------------------- lists and reports
def cmd_filters(db, args) -> None:
    options = catalog.launch_filter_options(db)
    print("providers with upcoming launches:")
    for p in options["providers"]:
        print(f"    {p['_id']:<16} {p['launches']:>4}  {p.get('name')}")
    print("\ntarget orbits with upcoming launches:")
    for o in options["orbits"]:
        print(f"    {o['_id']:<16} {o['launches']:>4}")


def cmd_constellations(db, args) -> None:
    for c in catalog.constellations(db):
        print(f"    {c}")


def cmd_summary(db, args) -> None:
    print(f"{'constellation':<20} {'sats':>5} {'oper':>5} {'avg incl':>9} {'classes':<14} newest launch")
    for c in catalog.constellation_summary(db):
        incl = c.get("avg_inclination_deg")
        print(
            f"{(c['_id'] or '-')[:19]:<20} {c['satellites']:>5} {c['operational']:>5} "
            f"{(f'{incl:.1f}' if incl is not None else '-'):>9} "
            f"{','.join(sorted(x for x in c['orbit_classes'] if x))[:13]:<14} "
            f"{_dt(c.get('newest_launch'))}"
        )


def cmd_users(db, args) -> None:
    for u in catalog.demo_users(db):
        observer = ((u.get("settings") or {}).get("observer") or {}).get("name", "-")
        print(f"    {u['username']:<10} {u.get('display_name'):<20} observer: {observer}")


def cmd_report(db, args) -> None:
    report = quality_report(db)
    for key, value in report.items():
        print(f"  {key:<20} {value}")


# ---------------------------------------------------------------- tracking (Cassandra)
def _sat_for_tracking(db, norad: int) -> dict:
    sat = catalog.satellite_detail(db, norad_id=norad) or {}
    return {"name": sat.get("name") or f"NORAD {norad}",
            "latest_epoch": sat.get("latest_elements_epoch")}


def _f(v, fmt: str = ".3f") -> str:
    return format(v, fmt) if isinstance(v, (int, float)) else "-"


def cmd_position(db, args) -> None:
    from . import tracking

    sat = _sat_for_tracking(db, args.norad)
    row = tracking.current_position(args.session, args.norad)
    if row is None:
        print(f"{sat['name']}: Position not available")
        return
    print(f"{sat['name']}  (NORAD {args.norad})  at {_dt(row['ts'])} UTC")
    print(f"  latitude   {_f(row['lat_deg'])} deg")
    print(f"  longitude  {_f(row['lon_deg'])} deg")
    print(f"  altitude   {_f(row['alt_km'], '.1f')} km")
    print(f"  speed      {_f(row['speed_kms'])} km/s")
    print(f"  from elements epoch {_dt(row.get('elements_epoch'))}, computed {_dt(row.get('generated_at'))}")


def cmd_track(db, args) -> None:
    from . import tracking

    result = tracking.track_window(
        args.session, args.norad, hours_back=args.hours_back, hours_ahead=args.hours_ahead
    )
    points = result["past"] + result["future"][1:]
    if not points:
        print("Track not available")
        return
    print(f"{len(result['past'])} past and {len(result['future'])} future minutes "
          f"(now {_dt(result['now'])} UTC); every {args.every} min:")
    print(f"{'ts (UTC)':<17} {'lat':>9} {'lon':>10} {'alt km':>8}")
    for p in points[:: args.every]:
        print(f"{_dt(p['ts']):<17} {_f(p['lat_deg']):>9} {_f(p['lon_deg']):>10} {_f(p['alt_km'], '.1f'):>8}")


def cmd_elements(db, args) -> None:
    from . import tracking

    sat = _sat_for_tracking(db, args.norad)
    row = tracking.latest_elements(args.session, args.norad, sat["latest_epoch"])
    if row is None:
        print(f"{sat['name']}: no element set in Cassandra")
        return
    print(f"{sat['name']}  (NORAD {args.norad})")
    for key in ("month", "epoch", "fetched_at", "mean_motion", "eccentricity", "inclination",
                "raan", "arg_pericenter", "mean_anomaly", "bstar", "mean_motion_dot",
                "mean_motion_ddot", "mean_altitude_km"):
        value = row.get(key)
        print(f"  {key:<18} {_dt(value) if isinstance(value, datetime) else value}")


def cmd_history(db, args) -> None:
    from . import tracking

    sat = _sat_for_tracking(db, args.norad)
    rows = tracking.element_history(args.session, args.norad, sat["latest_epoch"], months=args.months)
    if not rows:
        print(f"{sat['name']}: no element sets stored")
        return
    print(f"{sat['name']}: {len(rows)} epochs")
    print(f"{'epoch (UTC)':<17} {'fetched (UTC)':<17} {'mean alt km':>11} {'incl deg':>9}")
    for r in rows:
        print(f"{_dt(r['epoch']):<17} {_dt(r['fetched_at']):<17} "
              f"{_f(r['mean_altitude_km'], '.2f'):>11} {_f(r['inclination'], '.4f'):>9}")
    if len(rows) == 1:
        print("History builds up as data is collected.")


def cmd_passes(db, args) -> None:
    from . import tracking

    if args.day:
        rows = tracking.passes_on_day(args.session, args.observer, tracking.parse_day(args.day))
    else:
        rows = tracking.upcoming_passes(args.session, args.observer, hours=args.hours)
    if not rows:
        print("No passes found.")
        return
    print(f"{'rise (UTC)':<17} {'culminate':<17} {'set':<17} {'max el':>6}  satellite")
    for p in rows:
        print(f"{_dt(p['rise_ts']):<17} {_dt(p['culminate_ts']):<17} {_dt(p['set_ts']):<17} "
              f"{_f(p['max_elev_deg'], '.1f'):>6}  {p['norad_id']} {p.get('sat_name') or ''}")


CASSANDRA_COMMANDS = {"position", "track", "elements", "history", "passes"}


# ---------------------------------------------------------------- entry point
def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Query the Space App catalog (MongoDB) and tracking data (Cassandra).")
    sub = ap.add_subparsers(dest="command", required=True)

    p = sub.add_parser("launches", help="list launches")
    p.add_argument("--provider", help="provider _id, e.g. agency_121")
    p.add_argument("--orbit", help="target orbit, e.g. SSO")
    p.add_argument("--page", type=int, default=1)
    p.add_argument("--page-size", type=int, default=20)
    p.add_argument("--past", action="store_true", help="past launches instead")
    p.set_defaults(func=cmd_launches)

    p = sub.add_parser("launch", help="launch page")
    p.add_argument("launch_id")
    p.set_defaults(func=cmd_launch)

    p = sub.add_parser("satellites", help="search satellites")
    p.add_argument("--name", help="at least 2 characters")
    p.add_argument("--constellation")
    p.add_argument("--page-size", type=int, default=20)
    p.set_defaults(func=cmd_satellites)

    p = sub.add_parser("satellite", help="satellite page")
    p.add_argument("sat_id", nargs="?")
    p.add_argument("--norad", type=int)
    p.set_defaults(func=cmd_satellite)

    p = sub.add_parser("agency", help="agency page")
    p.add_argument("agency_id")
    p.set_defaults(func=cmd_agency)

    p = sub.add_parser("pads", help="pads near a point")
    p.add_argument("--lat", type=float, required=True)
    p.add_argument("--lon", type=float, required=True)
    p.add_argument("--radius", type=float, default=catalog.DEFAULT_RADIUS_KM)
    p.set_defaults(func=cmd_pads)

    for name, func, help_text in (
        ("filters", cmd_filters, "provider and orbit filter options"),
        ("constellations", cmd_constellations, "constellation filter options"),
        ("summary", cmd_summary, "P5: constellation summary"),
        ("users", cmd_users, "the seeded demo users"),
        ("report", cmd_report, "P6: ingestion quality report"),
    ):
        sub.add_parser(name, help=help_text).set_defaults(func=func)

    # Cassandra tracking queries (Q1-Q5 in docs/cassandra.md)
    p = sub.add_parser("position", help="Q2: current-minute position")
    p.add_argument("norad", type=int)
    p.set_defaults(func=cmd_position)

    p = sub.add_parser("track", help="Q1: ground track around now")
    p.add_argument("norad", type=int)
    p.add_argument("--hours-back", type=int, default=24)
    p.add_argument("--hours-ahead", type=int, default=24)
    p.add_argument("--every", type=int, default=30, help="print every Nth minute (default 30)")
    p.set_defaults(func=cmd_track)

    p = sub.add_parser("elements", help="Q3: newest element set")
    p.add_argument("norad", type=int)
    p.set_defaults(func=cmd_elements)

    p = sub.add_parser("history", help="Q4: element-set history (mean altitude)")
    p.add_argument("norad", type=int)
    p.add_argument("--months", type=int, default=24)
    p.set_defaults(func=cmd_history)

    p = sub.add_parser("passes", help="Q5: passes over an observer")
    p.add_argument("--observer", default=Settings().observer_id)
    p.add_argument("--day", help="YYYY-MM-DD (UTC); default: the next --hours hours")
    p.add_argument("--hours", type=int, default=24)
    p.set_defaults(func=cmd_passes)
    return ap


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = Settings()
    try:
        db = get_db(settings)
    except PyMongoError as exc:
        print(f"MongoDB is not reachable: {str(exc).split(' (configured')[0]}")
        print("start it with: docker compose up -d mongodb")
        return 1
    args.session = None
    if args.command in CASSANDRA_COMMANDS:
        from ..stores import cassandra

        try:
            args.session = cassandra.get_session(settings)
        except Exception as exc:
            print(f"Cassandra is not reachable at {settings.cassandra_host}:{settings.cassandra_port}: {exc}")
            print("start it with: docker compose up -d cassandra, then run the seed")
            return 1
    try:
        args.func(db, args)
    except catalog.ValidationError as exc:
        print(f"{exc}")
        return 2
    finally:
        if args.session is not None:
            args.session.cluster.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
