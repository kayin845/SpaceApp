"""Execution-plan and aggregation evidence for the MongoDB catalog (SCRUM-69, FR-13).

    python -m space_app.workers.mongo_evidence --out evidence/mongo_explain.json

Runs the principal catalog queries with explain("executionStats") on the seeded
dataset, compares the compound indexes with the single-field indexes they replaced
(temporarily recreated, then dropped), and records the real output of P1-P6.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pymongo import ASCENDING
from pymongo.database import Database

from ..config import Settings
from ..stores import mongo, pipelines
from .schema_evidence import git_commit

CAPE_CANAVERAL = (-80.6, 28.5)
# The single-field indexes the compound ones replaced, recreated only for the comparison.
COMPARISON_INDEXES = (
    ("launches", [("provider._id", ASCENDING)], {"name": "evidence_provider_single"}),
    ("launches", [("mission.orbit", ASCENDING)], {"name": "evidence_orbit_single"}),
)


def _walk(node: Any):
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from _walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from _walk(value)


def _stages(plan: Any) -> str:
    """Winning plan as 'LIMIT <- FETCH <- IXSCAN(name)'."""
    out = []
    node = plan
    while isinstance(node, dict):
        stage = node.get("stage")
        if stage:
            out.append(f"{stage}({node['indexName']})" if node.get("indexName") else stage)
        node = node.get("inputStage") or (node.get("inputStages") or [None])[0]
    return " <- ".join(out)


def summarize(explain: dict) -> dict:
    """Pull the winning plan and execution counters out of find or aggregate explain output."""
    winning = next((n["winningPlan"] for n in _walk(explain) if "winningPlan" in n), {})
    winning = winning.get("queryPlan", winning)  # SBE wraps the classic shape
    stats = next((n["executionStats"] for n in _walk(explain) if "executionStats" in n), {})
    indexes = sorted({n["indexName"] for n in _walk(winning) if "indexName" in n})
    return {
        "winning_plan": _stages(winning),
        "indexes_used": indexes,
        "collection_scan": any(n.get("stage") == "COLLSCAN" for n in _walk(winning)),
        "keys_examined": stats.get("totalKeysExamined"),
        "docs_examined": stats.get("totalDocsExamined"),
        "returned": stats.get("nReturned"),
        "time_ms": stats.get("executionTimeMillis"),
    }


def explain_find(db: Database, coll: str, query: dict, **options) -> dict:
    command = {"find": coll, "filter": query, **options}
    return summarize(db.command("explain", command, verbosity="executionStats"))


def explain_aggregate(db: Database, coll: str, pipeline: list[dict], hint: str | None = None) -> dict:
    command = {"aggregate": coll, "pipeline": pipeline, "cursor": {}}
    if hint:
        command["hint"] = hint
    return summarize(db.command("explain", command, verbosity="executionStats"))


def _launch_with_satellites(db: Database) -> str | None:
    row = db.satellites.find_one({"launch._id": {"$exists": True}}, {"launch._id": 1})
    return row["launch"]["_id"] if row else None


def _queries(db: Database, now: datetime) -> list[dict]:
    launch_id = _launch_with_satellites(db)
    list_fields = {"norad_id": 1, "name": 1, "constellation": 1}
    onweb_search = {"constellation": "OneWeb"}
    rows = [
        ("FR-08", "Upcoming launches, page 1 (P2)",
         "db.launches.aggregate(P2: $match net>=now, $sort net, $facet)",
         lambda: explain_aggregate(db, "launches", pipelines.launch_catalog(now))),
        ("FR-09", "Upcoming launches by provider SpaceX (P2)",
         "P2 with $match provider._id='agency_121'",
         lambda: explain_aggregate(db, "launches", pipelines.launch_catalog(now, provider_id="agency_121"))),
        ("FR-09", "  same, forced onto the old single-field provider index",
         "hint: {provider._id: 1}",
         lambda: explain_aggregate(db, "launches", pipelines.launch_catalog(now, provider_id="agency_121"),
                                   hint="evidence_provider_single")),
        ("FR-10", "Upcoming launches to SSO (P2)",
         "P2 with $match mission.orbit='SSO'",
         lambda: explain_aggregate(db, "launches", pipelines.launch_catalog(now, orbit="SSO"))),
        ("FR-10", "  same, forced onto the old single-field orbit index",
         "hint: {mission.orbit: 1}",
         lambda: explain_aggregate(db, "launches", pipelines.launch_catalog(now, orbit="SSO"),
                                   hint="evidence_orbit_single")),
        ("FR-13", "Satellites in constellation OneWeb, sorted by name, first 20",
         "db.satellites.find({constellation:'OneWeb'}).collation(en/2).sort({name:1}).limit(20)",
         lambda: explain_find(db, "satellites", onweb_search, projection=list_fields,
                              sort={"name": 1}, limit=20, collation=mongo.CI_COLLATION)),
        ("FR-13", "  same, forced onto the name_ci index (the plan before the compound index)",
         "hint: name_ci",
         lambda: explain_find(db, "satellites", onweb_search, projection=list_fields,
                              sort={"name": 1}, limit=20, collation=mongo.CI_COLLATION, hint="name_ci")),
        ("FR-13", "OneWeb satellites whose name contains '06' (name + constellation combined)",
         "find({name:/06/i, constellation:'OneWeb'}).collation(en/2).sort({name:1}).limit(20)",
         lambda: explain_find(db, "satellites", {"name": {"$regex": "06", "$options": "i"}, **onweb_search},
                              projection=list_fields, sort={"name": 1}, limit=20,
                              collation=mongo.CI_COLLATION)),
        ("FR-12", "Satellite name search 'ISS'",
         "find({name:/ISS/i}).collation(en/2).sort({name:1}).limit(20)",
         lambda: explain_find(db, "satellites", {"name": {"$regex": "ISS", "$options": "i"}},
                              projection=list_fields, sort={"name": 1}, limit=20,
                              collation=mongo.CI_COLLATION)),
        ("FR-14", "Satellite by NORAD id 25544",
         "db.satellites.find({norad_id: 25544})",
         lambda: explain_find(db, "satellites", {"norad_id": 25544})),
        ("FR-11", f"Satellites deployed by {launch_id} (P3 inner $lookup)",
         "db.satellites.find({'launch._id': <launch>})",
         lambda: explain_find(db, "satellites", {"launch._id": launch_id})),
        ("FR-16", "Pads within 500 km of Cape Canaveral (P4)",
         "db.pads.aggregate(P4: $geoNear 500 km, $lookup past launches)",
         lambda: explain_aggregate(db, "pads", pipelines.pads_near(*CAPE_CANAVERAL, 500, now))),
    ]
    return [{"fr": fr, "query": name, "text": text, **run()} for fr, name, text, run in rows]


def _pipeline_outputs(db: Database, now: datetime) -> dict:
    launch_id = _launch_with_satellites(db)
    p1 = [stage for stage in pipelines.agency_stats(now) if "$merge" not in stage]
    p2 = next(iter(db.launches.aggregate(pipelines.launch_catalog(now, limit=3))), {})
    p3 = next(iter(db.launches.aggregate(pipelines.launch_page(launch_id))), {}) if launch_id else {}
    return {
        "P1_agency_stats_top3 (without $merge)": [
            {"agency": row["_id"], **row.get("stats", {})}
            for row in sorted(db.launches.aggregate(p1),
                              key=lambda r: -r.get("stats", {}).get("total_launches", 0))[:3]
        ],
        "P2_upcoming_first3": {
            "total": next((t["n"] for t in p2.get("total", [])), 0),
            "items": [{"name": i["name"], "net": i.get("net")} for i in p2.get("items", [])],
        },
        "P3_launch_page": {
            "launch": p3.get("name"),
            "satellites": [s.get("name") for s in p3.get("satellites", [])],
        },
        "P4_pads_near_cape": [
            {"name": p["name"], "distance_km": p.get("distance_km"), "past_launches": p.get("past_launches")}
            for p in db.pads.aggregate(pipelines.pads_near(*CAPE_CANAVERAL, 500, now))
        ],
        "P5_constellation_summary": list(db.satellites.aggregate(pipelines.constellation_summary())),
        "P6_ingestion_report": next(iter(db.satellites.aggregate(pipelines.ingestion_report())), {}),
    }


def run(db: Database) -> dict:
    now = datetime.now(timezone.utc)
    mongo.ensure_indexes(db)
    for coll, keys, options in COMPARISON_INDEXES:
        db[coll].create_index(keys, **options)
    try:
        queries = _queries(db, now)
    finally:
        for coll, _, options in COMPARISON_INDEXES:
            db[coll].drop_index(options["name"])
    return {
        "generated_at": now.isoformat(),
        "commit": git_commit(),
        "mongodb_version": db.client.server_info()["version"],
        "dataset": {name: db[name].estimated_document_count()
                    for name in ("launches", "satellites", "agencies", "rockets", "pads", "users")},
        "indexes": {coll: sorted(db[coll].index_information())
                    for coll in ("launches", "satellites", "pads", "agencies", "rockets", "users")},
        "queries": queries,
        "pipeline_outputs": _pipeline_outputs(db, now),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, help="write the JSON report here")
    args = parser.parse_args()
    db = mongo.get_db(Settings())
    try:
        report = run(db)
    finally:
        db.client.close()
    text = json.dumps(report, indent=2, default=str)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8")
    for q in report["queries"]:
        print(f"{q['fr']:<6} {q['query'][:62]:<62} {q['winning_plan'][:58]:<58} "
              f"{q['keys_examined']}/{q['docs_examined']}/{q['returned']}")


if __name__ == "__main__":
    main()
