"""Ingestion worker: Launch Library 2 + CelesTrak -> MongoDB.

    python -m space_app.workers.ingest              # use the APIs (or fresh snapshots)
    python -m space_app.workers.ingest --offline    # snapshots only, no network
    python -m space_app.workers.ingest --skip-ll2   # CelesTrak only

Steps
  1. Launches (+ agencies, rockets, pads) from Launch Library 2.
  2. Satellites from CelesTrak SATCAT, with the latest element-set epoch from GP.
  3. Link satellites to launches (Extended Reference on satellites, deployed_norad_ids on launches).
  4. Computed + Subset: stats and recent_launches on agencies and rockets.
Every step is an upsert, so re-running never creates duplicates.
"""

from __future__ import annotations

import argparse
import logging
import sys
from collections import defaultdict
from datetime import datetime, timezone

from pymongo import UpdateOne
from pymongo.database import Database

from ..config import Settings
from ..sources import celestrak, ll2
from ..sources.http_cache import SourceError
from ..stores.mongo import ensure_indexes, get_db, upsert_many

log = logging.getLogger("ingest")
RECENT_LIMIT = 5
SUCCESS_STATUSES = {"Success", "Launch Successful"}


# ---------------------------------------------------------------- 1. Launch Library 2
def ingest_ll2(settings: Settings, db: Database, offline: bool) -> dict:
    launches, rockets, pads, agencies = {}, {}, {}, {}
    roles: dict[str, set] = defaultdict(set)
    for kind in ll2.KINDS:
        for raw in ll2.fetch_launches(settings, kind, offline):
            m = ll2.map_launch(raw)
            launches[m["launch"]["_id"]] = m["launch"]
            if m["rocket"]:
                rockets[m["rocket"]["_id"]] = m["rocket"]
            if m["pad"]:
                pads[m["pad"]["_id"]] = m["pad"]
            for doc, role in m["agencies"]:
                # keep the most complete version of an agency seen in this run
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
def ingest_celestrak(settings: Settings, db: Database, offline: bool) -> dict:
    satellites: dict[str, dict] = {}
    for group in settings.celestrak_groups:
        records = celestrak.fetch_satcat(settings, group, offline)
        epochs = {
            int(r["NORAD_CAT_ID"]): celestrak.parse_epoch(r.get("EPOCH"))
            for r in celestrak.fetch_gp(settings, group, offline)
        }
        for rec in records:
            doc = celestrak.map_satcat(rec, group)
            doc["latest_elements_epoch"] = epochs.get(doc["norad_id"])
            prev = satellites.get(doc["_id"])
            if prev and prev.get("constellation") and not doc.get("constellation"):
                doc["constellation"] = prev[
                    "constellation"
                ]  # keep the constellation from an earlier group
            satellites[doc["_id"]] = doc
        log.info("group %s: %d satellites", group, len(records))
    return {"satellites": upsert_many(db, "satellites", satellites.values())}


# ---------------------------------------------------------------- 3. satellites <-> launches
def link_satellites(db: Database) -> dict:
    by_designator, by_day = {}, defaultdict(list)
    for l in db.launches.find({}, {"name": 1, "net": 1, "launch_designator": 1}):
        if l.get("launch_designator"):
            by_designator[l["launch_designator"]] = l
        if l.get("net"):
            by_day[l["net"].date()].append(l)

    sat_ops, deployed = [], defaultdict(list)
    matched = 0
    for s in db.satellites.find(
        {}, {"intl_designator": 1, "launch_date": 1, "norad_id": 1}
    ):
        launch = None
        designator = (s.get("intl_designator") or "")[:8]  # "1998-067A" -> "1998-067"
        if designator in by_designator:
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
            sat_ops.append(
                UpdateOne(
                    {"_id": s["_id"]},
                    {"$set": {"match_status": "unmatched"}, "$unset": {"launch": ""}},
                )
            )
    if sat_ops:
        db.satellites.bulk_write(sat_ops, ordered=False)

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


# ---------------------------------------------------------------- 4. stats + recent launches
def compute_stats(db: Database) -> None:
    now = datetime.now(timezone.utc)
    for coll, key, with_first in (
        ("agencies", "$provider._id", True),
        ("rockets", "$rocket._id", False),
    ):
        pipeline = [
            {"$match": {"net": {"$lte": now}, key[1:]: {"$ne": None}}},
            {"$sort": {"net": -1}},
            {
                "$group": {
                    "_id": key,
                    "total_launches": {"$sum": 1},
                    "successes": {
                        "$sum": {
                            "$cond": [
                                {"$in": ["$status", list(SUCCESS_STATUSES)]},
                                1,
                                0,
                            ]
                        }
                    },
                    "first_launch": {"$min": "$net"},
                    "last_launch": {"$max": "$net"},
                    "recent": {
                        "$push": {"_id": "$_id", "name": "$name", "net": "$net"}
                    },
                }
            },
        ]
        ops = []
        for g in db.launches.aggregate(pipeline):
            stats = {
                "total_launches": g["total_launches"],
                "successes": g["successes"],
                "last_launch": g["last_launch"],
            }
            if with_first:
                stats["first_launch"] = g["first_launch"]
            ops.append(
                UpdateOne(
                    {"_id": g["_id"]},
                    {
                        "$set": {
                            "stats": stats,  # Computed
                            "recent_launches": g["recent"][
                                :RECENT_LIMIT
                            ],  # Subset (already sorted newest first)
                        }
                    },
                )
            )
        if ops:
            db[coll].bulk_write(ops, ordered=False)
        log.info("%s: stats updated for %d documents", coll, len(ops))


# ---------------------------------------------------------------- entry point
def run(
    settings: Settings,
    db: Database,
    offline: bool = False,
    skip_ll2: bool = False,
    skip_celestrak: bool = False,
) -> dict:
    ensure_indexes(db)
    summary = {}
    if not skip_ll2:
        summary.update(ingest_ll2(settings, db, offline))
    if not skip_celestrak:
        summary.update(ingest_celestrak(settings, db, offline))
    summary.update(link_satellites(db))
    compute_stats(db)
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
        "--skip-ll2", action="store_true", help="do not ingest Launch Library 2"
    )
    ap.add_argument(
        "--skip-celestrak", action="store_true", help="do not ingest CelesTrak"
    )
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(name)s: %(message)s",
    )

    settings = Settings()
    try:
        db = get_db(settings)
    except Exception as exc:  # noqa: BLE001 - show a readable message instead of a traceback
        log.error(
            "cannot connect to MongoDB at %s: %s",
            settings.mongo_uri.split("@")[-1],
            str(exc).split(" (configured")[0],
        )
        log.error("is it running? try: docker compose up -d mongodb")
        return 1
    try:
        summary = run(settings, db, args.offline, args.skip_ll2, args.skip_celestrak)
    except SourceError as exc:
        log.error("%s", exc)
        return 2
    for k, v in summary.items():
        log.info("%-22s %s", k, v)
    return 0


if __name__ == "__main__":
    sys.exit(main())
