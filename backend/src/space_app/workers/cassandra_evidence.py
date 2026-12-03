"""Evidence that the Cassandra layer works (FR-04, FR-17, FR-18, FR-24).

    python -m space_app.workers.cassandra_evidence                    # ISS
    python -m space_app.workers.cassandra_evidence --norad 25544 --out evidence/cassandra.json

Read-only. For one satellite it records: the keyspace and the four tables with their
keys and column types, a check that every column shared with MongoDB has the same
name there, the element-set history, the newest element set, distinct
minutes in today's position partitions (1,440 expected once the whole UTC day is
inside the propagation window), the current-minute position, and today's passes
over the configured observer. Every query fixes a full partition key.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from ..config import Settings
from ..stores import cassandra


def _q(session, cql: str, params: tuple = ()) -> list[dict]:
    return list(session.execute(cql, params))


def mongo_alignment(tables: dict) -> dict:
    """Every element column except Cassandra-only ones must be a latest_elements key."""
    from ..sources.celestrak import map_elements

    mongo_keys = set(map_elements({})) | {"norad_id"}
    cass_only = {"omm", "fetched_at"}
    cols = set((tables.get(cassandra.ELEMENTS) or {}).get("columns", {}))
    return {
        "element columns also in satellites.latest_elements": sorted(cols & mongo_keys),
        "element columns missing from MongoDB (should be empty)": sorted(cols - mongo_keys - cass_only),
    }


def collect(session, settings: Settings, norad_id: int, now: datetime,
            observer_ids: list[str] | None = None) -> dict:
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

    elements = _q(
        session,
        f"SELECT epoch, fetched_at, mean_altitude_km, inclination_deg FROM {cassandra.ELEMENTS} "
        "WHERE norad_id = %s",
        (norad_id,),
    )
    latest = elements[0] if elements else None

    day_start = now_min.replace(hour=0, minute=0)
    day_end = day_start + timedelta(days=1)

    def minutes(table: str) -> int:
        if table == cassandra.GROUND_TRACK:  # partition (norad_id, day)
            cql, params = (f"SELECT COUNT(*) AS n FROM {table} WHERE norad_id = %s AND day = %s",
                           (norad_id, today))
        else:  # partition norad_id, clustering ts: a range on ts
            cql, params = (f"SELECT COUNT(*) AS n FROM {table} "
                           "WHERE norad_id = %s AND ts >= %s AND ts < %s",
                           (norad_id, day_start, day_end))
        return _q(session, cql, params)[0]["n"]

    # future rows exist (propagation writes 24 h ahead), so bound by the current minute
    current = _q(
        session,
        f"SELECT ts, lat_deg, lon_deg, alt_km, speed_kms FROM {cassandra.CURRENT_POS} "
        "WHERE norad_id = %s AND ts <= %s LIMIT 1",
        (norad_id, now_min),
    )
    current_row = current[0] if current and cassandra.utc(current[0]["ts"]) == now_min else None

    passes_by_observer = {
        oid: _q(
            session,
            f"SELECT rise_ts, norad_id, sat_name, culminate_ts, set_ts, max_elev_deg "
            f"FROM {cassandra.PASSES} WHERE observer_id = %s AND day = %s",
            (oid, today),
        )
        for oid in observer_ids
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
        "FR-04 element sets stored": len(elements),
        "FR-04 newest element set": clean(latest),
        "FR-17 minutes today, ground_track_between_2_times": minutes(cassandra.GROUND_TRACK),
        "FR-17 minutes today, current_pos_by_satellite": minutes(cassandra.CURRENT_POS),
        "FR-18 current-minute position": clean(current_row) or "Position not available",
        "FR-24 passes today, per observer": {
            oid: {"count": len(p), "first": [clean(r) for r in p[:5]]}
            for oid, p in passes_by_observer.items()
        },
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Record evidence that the Cassandra layer works.")
    ap.add_argument("--norad", type=int, default=25544)
    ap.add_argument("--out", type=Path, help="also write the JSON here")
    args = ap.parse_args(argv)

    settings = Settings()
    observer_ids = None
    try:
        from ..stores.mongo import get_db

        observer_ids = sorted(get_db(settings).users.distinct("observer_id")) or None
    except Exception as exc:  # MongoDB is optional here; fall back to the .env observer
        print(f"MongoDB not reachable ({type(exc).__name__}); using OBSERVER_ID from .env")
    try:
        session = cassandra.get_session(settings)
    except Exception as exc:
        print(f"Cassandra is not reachable at {settings.cassandra_host}:{settings.cassandra_port}: {exc}")
        print("start it with: docker compose up -d cassandra, then run the ingest and propagate workers")
        return 1
    try:
        report = collect(session, settings, args.norad, datetime.now(timezone.utc), observer_ids)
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
