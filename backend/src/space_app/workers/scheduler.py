"""The Scheduler of the use cases: keeps the Cassandra data rolling after the seed.

    python -m space_app.workers.scheduler            # loop forever
    python -m space_app.workers.scheduler --once     # one cycle, then exit

Each cycle (every SCHEDULER_INTERVAL_MINUTES, default 60):
  1. CelesTrak ingestion (UC-04). A snapshot younger than 2 hours is reused, so a
     new download, and therefore new element-set rows, happens about every 2 hours.
     Without network access the saved snapshot is replayed, which is idempotent.
  2. Propagation and passes for the next 24 hours (UC-17, UC-24). The past half of
     the ground track comes from the rows written by earlier cycles and the seed.
  3. Fact sheets in ChromaDB (UC-32), so the Ask assistant sees the current altitude,
     trend and next pass. Skipped when the chroma extra or the cached embedding
     model is missing, or ChromaDB is down; tracking continues either way.

A failing cycle is logged and retried at the next interval; the loop never exits on
a store error, so a restart of one database does not stop tracking.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time

from ..config import Settings
from ..sources.http_cache import SourceError
from ..stores import cassandra
from ..stores.mongo import get_db
from . import ingest, propagate

log = logging.getLogger("scheduler")


def refresh_fact_sheets(settings: Settings, db, session) -> dict | str:
    try:
        from datetime import datetime, timezone

        from ..stores import chroma
        from . import fact_sheets
    except ImportError:
        return "skipped: chroma extra not installed"
    try:
        model = chroma.load_model(offline=True)
        collection = chroma.get_collections(chroma.get_client(settings))["fact_sheets"]
        return fact_sheets.run(
            db, collection, model, datetime.now(timezone.utc).date(),
            cassandra_session=session, settings=settings,
        )
    except Exception as exc:  # model not cached, ChromaDB down
        log.warning("fact sheets skipped: %s: %s", type(exc).__name__, exc)
        return f"skipped: {type(exc).__name__}"


def cycle(settings: Settings, online: bool, fact_sheets: bool = True) -> dict:
    db = get_db(settings)
    session = cassandra.get_session(settings, keyspace=False)
    try:
        cassandra.ensure_schema(session, settings)
        summary: dict = {}
        try:
            summary["ingest"] = ingest.run(
                settings, db, offline=not online, skip_ll2=True, session=session
            )
        except SourceError as exc:  # keep propagating from the stored elements
            log.warning("ingestion skipped: %s", exc)
        summary["propagate"] = propagate.run(settings, db, session, hours_back=0)
        if fact_sheets:
            summary["fact_sheets"] = refresh_fact_sheets(settings, db, session)
        return summary
    finally:
        session.cluster.shutdown()
        db.client.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Run ingestion and propagation on a schedule.")
    ap.add_argument("--once", action="store_true", help="run one cycle and exit")
    ap.add_argument(
        "--offline", action="store_true", help="replay snapshots only; no network requests"
    )
    ap.add_argument(
        "--interval", type=float,
        default=float(os.environ.get("SCHEDULER_INTERVAL_MINUTES", "60")),
        help="minutes between cycles (default SCHEDULER_INTERVAL_MINUTES or 60)",
    )
    ap.add_argument("--no-fact-sheets", action="store_true", help="skip the ChromaDB refresh")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = Settings()
    while True:
        started = time.monotonic()
        try:
            summary = cycle(settings, online=not args.offline, fact_sheets=not args.no_fact_sheets)
            p = summary["propagate"]
            log.info(
                "cycle done: %s element sets, %s satellites propagated, %s positions, %s passes; "
                "fact sheets: %s",
                (summary.get("ingest") or {}).get("element_sets", 0),
                p["satellites_propagated"], p["positions_written"], p["passes_written"],
                summary.get("fact_sheets", "off"),
            )
        except Exception as exc:  # noqa: BLE001 - keep the loop alive
            log.error("cycle failed: %s: %s", type(exc).__name__, exc)
            if args.once:
                return 1
        if args.once:
            return 0
        wait = max(0.0, args.interval * 60 - (time.monotonic() - started))
        log.info("next cycle in %.0f min", wait / 60)
        time.sleep(wait)


if __name__ == "__main__":
    sys.exit(main())
