"""Record what the MongoDB validators and unique indexes enforce (SCRUM-65).

    python -m space_app.workers.schema_evidence --out evidence/mongo_schema.json

Applies the indexes and validators (idempotent), then tries a valid insert, invalid
inserts and duplicate identities with disposable ids, and removes them again.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from pymongo.database import Database
from pymongo.errors import DuplicateKeyError, WriteError

from ..config import REPO_ROOT, Settings
from ..stores import mongo

DEMO_SATELLITES = ("sat_999999001", "sat_999999002", "sat_999999003")
DEMO_PAD = "pad_999999001"
DEMO_USER = "user_demo_schema"


def git_commit() -> str | None:
    try:
        return subprocess.run(
            ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def _attempt(label: str, rule: str, action) -> dict:
    """Run one write and record whether MongoDB accepted it."""
    try:
        action()
        return {"case": label, "rule": rule, "accepted": True}
    except DuplicateKeyError as exc:
        return {"case": label, "rule": rule, "accepted": False, "code": exc.code,
                "error": str(exc.details.get("errmsg", exc))[:300]}
    except WriteError as exc:
        details = (exc.details or {}).get("errInfo", {}).get("details", {})
        return {"case": label, "rule": rule, "accepted": False, "code": exc.code,
                "error": "Document failed validation",
                "failed_rules": details.get("schemaRulesNotSatisfied", [])}


def _cleanup(db: Database) -> int:
    db.satellites.delete_many({"_id": {"$in": list(DEMO_SATELLITES)}})
    db.pads.delete_one({"_id": DEMO_PAD})
    db.users.delete_one({"_id": DEMO_USER})
    return (
        db.satellites.count_documents({"_id": {"$in": list(DEMO_SATELLITES)}})
        + db.pads.count_documents({"_id": DEMO_PAD})
        + db.users.count_documents({"_id": DEMO_USER})
    )


def run(db: Database) -> dict:
    indexes = mongo.ensure_indexes(db)
    validators = mongo.ensure_validators(db)
    _cleanup(db)

    valid_satellite = {
        "_id": DEMO_SATELLITES[0], "norad_id": 999999001, "name": "DEMO SCHEMA SAT",
        "tracked": False, "status": "unknown", "match_status": "unmatched",
        "orbit": {"class": "LEO"},
    }
    cases = [
        _attempt("valid satellite", "all satellite rules satisfied",
                 lambda: db.satellites.insert_one(dict(valid_satellite))),
        _attempt("invalid satellite", "norad_id >= 1, name non-empty, tracked is bool, status enum",
                 lambda: db.satellites.insert_one({
                     "_id": DEMO_SATELLITES[1], "norad_id": -5, "name": "",
                     "tracked": "yes", "status": "flying"})),
        _attempt("satellite without required fields", "required: _id, norad_id, name, tracked",
                 lambda: db.satellites.insert_one({"_id": DEMO_SATELLITES[2]})),
        _attempt("pad outside the globe", "GeoJSON Point, longitude -180..180",
                 lambda: db.pads.insert_one({
                     "_id": DEMO_PAD, "name": "Demo pad",
                     "location": {"type": "Point", "coordinates": [200.0, 20.0]}})),
        _attempt("launch without a real date", "net is a BSON date",
                 lambda: db.launches.insert_one({
                     "_id": "launch_demo_schema", "name": "Demo launch", "net": "soon"})),
        _attempt("duplicate norad_id", "unique index norad_unique",
                 lambda: db.satellites.insert_one({**valid_satellite, "_id": DEMO_SATELLITES[2],
                                                    "norad_id": 25544})),
        _attempt("duplicate username", "unique index username_unique",
                 lambda: db.users.insert_one({"_id": DEMO_USER, "username": "ana",
                                              "display_name": "Duplicate Ana"})),
    ]
    db.launches.delete_one({"_id": "launch_demo_schema"})
    leftovers = _cleanup(db)

    validator_names = sorted(
        info["name"] for info in db.list_collections()
        if (info.get("options") or {}).get("validator")
    )
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "commit": git_commit(),
        "mongodb_version": db.client.server_info()["version"],
        "indexes_ensured": indexes,
        "validators_ensured": validators,
        "collections_with_validators": validator_names,
        "existing_documents_failing_schema": mongo.check_validators(db),
        "cases": cases,
        "cleanup_leftovers": leftovers,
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
    print(text)


if __name__ == "__main__":
    main()
