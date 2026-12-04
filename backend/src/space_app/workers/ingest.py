"""Ingestion worker


    Basically, Launch the API ingestion from  Library 2 and  CelesTrak to  MongoDB and other DBs.


    CLI use:
    python -m space_app.workers.ingest              # use the APIs
    python -m space_app.workers.ingest --offline    # snapshots only, no network
    python -m space_app.workers.ingest --no-cassandra   # MongoDB only

Workflow:
  1. Launches, and the agencies, rockets and pads they reference.
  2. Satellites from SATCAT, with a summary of their latest element set;
     every element set also becomes a Cassandra row (FR-04).
  3. Link satellites to launches by international designator.
  4.stats and recent_launches on agencies and rockets.
  5.  ingestion quality report, logged.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import defaultdict
from datetime import datetime, timezone

from cassandra.cluster import Session
from pymongo import UpdateOne
from pymongo.database import Database

from ..config import Settings
from ..sources import celestrak, ll2
from ..sources.http_cache import SourceError
from ..stores import cassandra, pipelines
from ..stores.mongo import ensure_indexes, get_db, upsert_many

log = logging.getLogger("ingest")


# ---------------------------------------------------------------- 1. Launch Library 2
def ingest_ll2(settings: Settings, db: Database, offline: bool) -> dict:
    """Launches plus every agency, rocket and pad they point at."""
    launches, rockets, pads, agencies = {}, {}, {}, {}
    roles: dict[str, set] = defaultdict(set)
    raw_launches = {
        raw["id"]: raw
        for kind in ll2.KINDS
        for raw in ll2.fetch_launches(settings, kind, offline)
    }
    for raw in ll2.fetch_historical_launches(settings, offline):
        raw_launches.setdefault(raw["id"], raw)
    for raw in raw_launches.values():
        m = ll2.map_launch(raw)
        launches[m["launch"]["_id"]] = m["launch"]
        if m["rocket"]:
            rockets[m["rocket"]["_id"]] = m["rocket"]
        if m["pad"]:
            pads[m["pad"]["_id"]] = m["pad"]
        for doc, role in m["agencies"]:
            prev = agencies.get(doc["_id"], {})
            agencies[doc["_id"]] = {
                **prev,
                **{k: v for k, v in doc.items() if v is not None},
            }
            roles[doc["_id"]].add(role)
    return {
        "agencies": upsert_many(db, "agencies", agencies.values(), add_to_set=roles),
        "rockets": upsert_many(db, "rockets", rockets.values()),
        "pads": upsert_many(db, "pads", pads.values()),
        "launches": upsert_many(db, "launches", launches.values()),
    }


# ---------------------------------------------------------------- 2. CelesTrak
def ingest_celestrak(
    settings: Settings, db: Database, offline: bool, session: Session | None = None
) -> dict:
    """One SATCAT record per satellite, upserted by _id.

    With a Cassandra session, every downloaded element set of a tracked satellite
    is also written as a row of orbital_elements_by_satellite_month (FR-04, UC-04).
    """
    satellites: dict[str, dict] = {}
    # A replay shares a key; a separate download of the same epoch gets its own row.
    element_rows: dict[tuple[int, datetime, datetime], dict] = {}
    for group in settings.celestrak_groups:
        try:
            records = celestrak.fetch_satcat(settings, group, offline)
            gp_records = celestrak.fetch_gp(settings, group, offline)
        except SourceError as exc:
            log.warning("group %s skipped: %s", group, exc)
            continue
        elements = {
            int(r["NORAD_CAT_ID"]): celestrak.map_elements(r)
            for r in gp_records
            if r.get("NORAD_CAT_ID")
        }
        if session is not None:
            fetched_at = celestrak.downloaded_at(celestrak.gp_snapshot_path(settings, group))
            satcat_ids = {int(r["NORAD_CAT_ID"]) for r in records if r.get("NORAD_CAT_ID")}
            for r in gp_records:
                row = celestrak.element_row(r, fetched_at)
                # only the tracked set: SATCAT records of the same group
                if row and row["norad_id"] in satcat_ids:
                    key = (row["norad_id"], row["epoch"], row["fetched_at"])
                    element_rows.setdefault(key, row)
        for rec in records:
            doc = celestrak.map_satcat(rec, group)
            latest = elements.get(doc["norad_id"])
            if latest:
                doc["latest_elements"] = latest
                doc["latest_elements_epoch"] = latest["epoch"]
            prev = satellites.get(doc["_id"])
            if prev:
                # the same object can appear in two groups
                prev_epoch = prev.get("latest_elements_epoch")
                epoch = doc.get("latest_elements_epoch")
                if prev_epoch is not None and (epoch is None or prev_epoch > epoch):
                    doc["latest_elements"] = prev["latest_elements"]
                    doc["latest_elements_epoch"] = prev_epoch
                if prev.get("constellation") and not doc.get("constellation"):
                    doc["constellation"] = prev["constellation"]
                doc["source_groups"] = sorted(
                    set(prev.get("source_groups", [])) | set(doc["source_groups"])
                )
            satellites[doc["_id"]] = doc
        log.info(
            "group %s: %d satellites, %d element sets",
            group,
            len(records),
            len(elements),
        )
    if not satellites:
        log.warning("no satellites ingested: every CelesTrak group failed or was empty")

    # The element summary is applied after the upsert, only where it is not older
    # than what MongoDB already holds (docs/cassandra.md: keep the maximum epoch).
    latest = {
        doc["_id"]: (doc.pop("latest_elements"), doc.pop("latest_elements_epoch"))
        for doc in satellites.values()
        if doc.get("latest_elements")
    }

    summary: dict = {}
    failed: set[int] = set()
    if session is not None:
        # Cassandra first: MongoDB's latest_elements_epoch must only point at an
        # element set that Cassandra really holds.
        rows = list(element_rows.values())
        failed = cassandra.insert_element_sets(
            session, rows, settings.cassandra_write_concurrency
        )
        summary["element_sets"] = len(rows) - sum(1 for r in rows if r["norad_id"] in failed)
        summary["element_sets_failed"] = len(failed)
        log.info(
            "cassandra: %d element sets written to %s, %d satellites failed",
            summary["element_sets"], cassandra.ELEMENTS, len(failed),
        )
    else:
        log.warning("no Cassandra session: element sets not stored as history (FR-04)")

    # derived from the group each run, so leaving the tracked groups must clear it
    summary["satellites"] = upsert_many(
        db, "satellites", satellites.values(), unset_none=["constellation"]
    )
    summary["latest_elements_updated"] = set_latest_elements(
        db,
        {
            _id: value
            for _id, value in latest.items()
            if satellites[_id]["norad_id"] not in failed
        },
    )
    return summary


def set_latest_elements(db: Database, latest: dict[str, tuple[dict, object]]) -> int:
    """$set latest_elements and latest_elements_epoch only when the epoch is not older
    than the stored one, so replaying an old snapshot never moves them back."""
    ops = [
        UpdateOne(
            {
                "_id": _id,
                "$or": [
                    {"latest_elements_epoch": {"$lte": epoch}},
                    {"latest_elements_epoch": None},  # also matches a missing field
                ],
            },
            {"$set": {"latest_elements": elements, "latest_elements_epoch": epoch}},
        )
        for _id, (elements, epoch) in latest.items()
        if epoch is not None
    ]
    if not ops:
        return 0
    return db.satellites.bulk_write(ops, ordered=False).modified_count


# ---------------------------------------------------------------- 3. satellites and launches
def link_satellites(db: Database) -> dict:
    """Match each satellite to the launch that put it in orbit."""
    by_designator, by_day = {}, defaultdict(list)
    for l in db.launches.find({}, {"name": 1, "net": 1, "launch_designator": 1}):
        if l.get("launch_designator"):
            by_designator[l["launch_designator"]] = l
        if l.get("net"):
            by_day[l["net"].date()].append(l)

    sat_ops, deployed = [], defaultdict(list)
    matched = 0
    for s in db.satellites.find(
        {},
        {"intl_designator": 1, "launch_designator": 1, "launch_date": 1, "norad_id": 1},
    ):
        launch = None
        designator = s.get("launch_designator") or celestrak.launch_part(
            s.get("intl_designator")
        )
        if designator and designator in by_designator:
            launch = by_designator[designator]
        elif s.get("launch_date") and len(by_day.get(s["launch_date"].date(), [])) == 1:
            launch = by_day[s["launch_date"].date()][
                0
            ]  # only when the day is unambiguous
        if launch:
            matched += 1
            deployed[launch["_id"]].append(s["norad_id"])
            sat_ops.append(
                UpdateOne(
                    {"_id": s["_id"]},
                    {
                        "$set": {
                            # Extended Reference
                            "launch": {
                                "_id": launch["_id"],
                                "name": launch.get("name"),
                                "net": launch.get("net"),
                            },
                            "match_status": "matched",
                        }
                    },
                )
            )
        else:
            # no match removes any previous link
            sat_ops.append(
                UpdateOne(
                    {"_id": s["_id"]},
                    {"$set": {"match_status": "unmatched"}, "$unset": {"launch": ""}},
                )
            )
    if sat_ops:
        db.satellites.bulk_write(sat_ops, ordered=False)

    # rebuilt on every launch, so a stale list becomes empty
    launch_ops = [
        UpdateOne(
            {"_id": l["_id"]},
            {"$set": {"deployed_norad_ids": sorted(deployed.get(l["_id"], []))}},
        )
        for l in db.launches.find({}, {"_id": 1})
    ]
    if launch_ops:
        db.launches.bulk_write(launch_ops, ordered=False)
    return {
        "satellites_matched": matched,
        "satellites_unmatched": len(sat_ops) - matched,
    }


# ---------------------------------------------------------------- 4. stats and  recent launches
def compute_stats(db: Database, now: datetime | None = None) -> None:
    """stats and the 5 newest launches merged into agencies and rockets."""
    now = now or datetime.now(timezone.utc)
    for name, pipeline in (
        ("agencies", pipelines.agency_stats(now)),
        ("rockets", pipelines.rocket_stats(now)),
    ):
        db.launches.aggregate(pipeline)  # $merge writes; the cursor returns nothing
        log.info("%s: stats and recent_launches merged", name)


# ---------------------------------------------------------------- 5. quality report
def quality_report(db: Database) -> dict:
    """match status, orbit classes and missing data."""
    result = next(iter(db.satellites.aggregate(pipelines.ingestion_report())), {})
    report = {
        "by_match_status": {
            (r["_id"] or "unknown"): r["n"] for r in result.get("by_match_status", [])
        },
        "by_orbit_class": {
            (r["_id"] or "unknown"): r["n"] for r in result.get("by_orbit_class", [])
        },
        "missing_elements": next(
            (r["n"] for r in result.get("missing_elements", [])), 0
        ),
    }
    log.info("quality: match status %s", report["by_match_status"])
    log.info("quality: orbit classes %s", report["by_orbit_class"])
    log.info("quality: satellites without element set %s", report["missing_elements"])
    return report


# ---------------------------------------------------------------- entry point
def run(
    settings: Settings,
    db: Database,
    offline: bool = False,
    skip_ll2: bool = False,
    skip_celestrak: bool = False,
    session: Session | None = None,
) -> dict:
    """session: an optional Cassandra session; without it only MongoDB is written."""
    ensure_indexes(db)
    summary = {}
    if not skip_ll2:
        summary.update(ingest_ll2(settings, db, offline))
    if not skip_celestrak:
        summary.update(ingest_celestrak(settings, db, offline, session))
    summary.update(link_satellites(db))
    compute_stats(db)
    summary["quality"] = quality_report(db)
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Ingest Launch Library 2 and CelesTrak data into MongoDB."
    )
    ap.add_argument(
        "--offline",
        action="store_true",
        help="read saved snapshots only; no network requests",
    )
    ap.add_argument(
        "--no-cassandra",
        action="store_true",
        help="write MongoDB only; skip the element-set history in Cassandra",
    )
    ap.add_argument("--skip-ll2", action="store_true", help="skip Launch Library 2")
    ap.add_argument("--skip-celestrak", action="store_true", help="skip CelesTrak")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(name)s: %(message)s",
    )

    settings = Settings()
    session = None
    if not args.no_cassandra:
        try:
            session = cassandra.get_session(settings, keyspace=False)
            cassandra.ensure_schema(session, settings)
        except Exception as exc:
            log.error(
                "Cassandra is not reachable at %s:%s: %s",
                settings.cassandra_host, settings.cassandra_port, exc,
            )
            log.error("start it with: docker compose up -d cassandra (or pass --no-cassandra)")
            return 1
    try:
        db = get_db(settings)
    except Exception as exc:
        log.error(
            "cannot connect to MongoDB at %s: %s",
            settings.mongo_uri.split("@")[-1],
            str(exc).split(" (configured")[0],
        )
        log.error("is it running? try: docker compose up -d mongodb")
        return 1
    try:
        summary = run(
            settings, db, offline=args.offline, skip_ll2=args.skip_ll2,
            skip_celestrak=args.skip_celestrak, session=session,
        )
    except SourceError as exc:
        log.error("%s", exc)
        return 2
    finally:
        if session is not None:
            session.cluster.shutdown()
    # documents written per collection
    for k, v in summary.items():
        log.info("%-22s %s", k, v)
    return 0


if __name__ == "__main__":
    sys.exit(main())
