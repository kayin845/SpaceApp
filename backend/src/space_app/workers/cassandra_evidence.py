"""Evidence that the Cassandra layer works (FR-04, FR-17, FR-18, FR-24).

    python -m space_app.workers.cassandra_evidence                    # ISS
    python -m space_app.workers.cassandra_evidence --norad 25544 --out evidence/cassandra.json

Read-only. For one satellite it records: the keyspace and the three tables of
docs/cassandra.md with their keys and column types, which MongoDB field holds the
same value as each element column, the element-set history, the newest element set, distinct
minutes in today's position partitions (1,440 expected once the whole UTC day is
inside the propagation window), the current-minute position, and today's passes
over the configured observer. Every query fixes a full partition key.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from ..config import Settings
from ..stores import cassandra


def _q(session, cql: str, params: tuple = ()) -> list[dict]:
    return list(session.execute(cql, params))


def mongo_alignment(tables: dict) -> dict:
    """The element columns, and the MongoDB satellites.latest_elements key holding the
    same value (both come from celestrak.map_elements)."""
    mapping = {
        "norad_id": "satellites.norad_id",
        "epoch": "latest_elements.epoch / latest_elements_epoch",
        "mean_motion": "latest_elements.mean_motion_rev_per_day",
        "eccentricity": "latest_elements.eccentricity",
        "inclination": "latest_elements.inclination_deg",
        "raan": "latest_elements.ra_of_asc_node_deg",
        "arg_pericenter": "latest_elements.arg_of_pericenter_deg",
        "mean_anomaly": "latest_elements.mean_anomaly_deg",
        "bstar": "latest_elements.bstar",
        "mean_motion_dot": "latest_elements.mean_motion_dot",
        "mean_motion_ddot": "latest_elements.mean_motion_ddot",
        "mean_altitude_km": "latest_elements.mean_altitude_km",
    }
    cols = set((tables.get(cassandra.ELEMENTS) or {}).get("columns", {}))
    return {
        "element columns -> MongoDB field": {c: mapping[c] for c in sorted(cols) if c in mapping},
        "Cassandra-only element columns": sorted(cols - set(mapping)),
    }


def collect(session, settings: Settings, norad_id: int, now: datetime,
            observer_ids: list[str] | None = None,
            latest_epoch: datetime | None = None) -> dict:
    from ..queries import tracking

    observer_ids = observer_ids or [settings.observer_id]
    ks = settings.cassandra_keyspace
    now_min = now.replace(second=0, microsecond=0)
    today = now_min.date()

    columns = _q(
        session,
        "SELECT table_name, column_name, kind, position, clustering_order, type "
        "FROM system_schema.columns WHERE keyspace_name = %s",
        (ks,),
    )
    tables: dict[str, dict] = {}
    for c in columns:
        t = tables.setdefault(c["table_name"], {"partition_key": [], "clustering": [], "columns": {}})
        t["columns"][c["column_name"]] = c["type"]
        if c["kind"] == "partition_key":
            t["partition_key"].append((c["position"], c["column_name"]))
        elif c["kind"] == "clustering":
            t["clustering"].append((c["position"], f'{c["column_name"]} {c["clustering_order"].upper()}'))
    for t in tables.values():
        t["partition_key"] = [n for _, n in sorted(t["partition_key"])]
        t["clustering"] = [n for _, n in sorted(t["clustering"])]

    history = tracking.element_history(session, norad_id, latest_epoch, now=now)
    latest = tracking.latest_elements(session, norad_id, latest_epoch)
    if latest:
        latest = {k: v for k, v in latest.items() if k != "omm"}  # the raw record is long

    def minutes(table: str) -> int:
        # partition (norad_id, day)
        return _q(session, f"SELECT COUNT(*) AS n FROM {table} WHERE norad_id = %s AND day = %s",
                  (norad_id, today))[0]["n"]

    current = tracking.current_position(session, norad_id, now)
    passes_by_observer = {
        oid: tracking.passes_on_day(session, oid, today) for oid in observer_ids
    }
    upcoming = {
        oid: tracking.upcoming_passes(session, oid, now) for oid in observer_ids
    }

    def iso(v):
        return cassandra.utc(v).isoformat() if isinstance(v, datetime) else v

    def clean(row: dict | None) -> dict | None:
        return {k: iso(v) for k, v in row.items()} if row else None

    return {
        "recorded_at": now.isoformat(),
        "keyspace": ks,
        "tables": {name: tables.get(name) for name in cassandra.TABLES},
        "names shared with MongoDB": mongo_alignment(tables),
        "satellite": norad_id,
        "FR-04 element sets stored (distinct epochs)": len(history),
        "FR-04 newest element set": clean(latest),
        "FR-20 altitude history (first and last)": [clean(h) for h in (history[:1] + history[-1:])],
        f"FR-17 minutes today, {cassandra.POSITIONS}": minutes(cassandra.POSITIONS),
        "FR-18 current-minute position": clean(current) or "Position not available",
        "FR-24 passes today (UTC), per observer": {
            oid: {"count": len(p), "first": [clean(r) for r in p[:5]]}
            for oid, p in passes_by_observer.items()
        },
        "FR-24 passes in the next 24 h, per observer": {
            oid: len(p) for oid, p in upcoming.items()
        },
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Record evidence that the Cassandra layer works.")
    ap.add_argument("--norad", type=int, default=25544)
    ap.add_argument("--out", type=Path, help="also write the JSON here")
    args = ap.parse_args(argv)

    settings = Settings()
    observer_ids, latest_epoch = None, None
    try:
        from ..stores.mongo import get_db

        mongo_db = get_db(settings)
        observer_ids = sorted(mongo_db.users.distinct("observer_id")) or None
        sat = mongo_db.satellites.find_one({"norad_id": args.norad}, {"latest_elements_epoch": 1})
        latest_epoch = (sat or {}).get("latest_elements_epoch")
    except Exception as exc:  # MongoDB is optional here; fall back to the .env observer
        print(f"MongoDB not reachable ({type(exc).__name__}); using OBSERVER_ID from .env")
    try:
        session = cassandra.get_session(settings)
    except Exception as exc:
        print(f"Cassandra is not reachable at {settings.cassandra_host}:{settings.cassandra_port}: {exc}")
        print("start it with: docker compose up -d cassandra, then run the ingest and propagate workers")
        return 1
    try:
        report = collect(
            session, settings, args.norad, datetime.now(timezone.utc), observer_ids, latest_epoch
        )
    finally:
        session.cluster.shutdown()

    text = json.dumps(report, indent=2, default=str)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
