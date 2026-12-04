"""The Scheduler of the use cases: keeps the Cassandra data rolling after the seed.

    python -m space_app.workers.scheduler            # loop forever
    python -m space_app.workers.scheduler --once     # one cycle now, then exit

The first cycle starts SCHEDULER_FIRST_DELAY_MINUTES after start-up (default: one
interval), because in Compose the scheduler starts right after the seed, which has
just done all of this. Each cycle (every SCHEDULER_INTERVAL_MINUTES, default 60):
  1. CelesTrak ingestion (UC-04). A snapshot younger than 2 hours is reused, so a
     new download, and therefore new element-set rows, happens about every 2 hours.
     Without network access the saved snapshot is replayed, which is idempotent.
  2. Propagation and passes for the next 24 hours (UC-17, UC-24), incremental: a
     satellite whose element set has not changed gets only the minutes after its
     last stored one (about 60 per hourly cycle); one with a new element set gets
     the full next 24 hours. The past half of the ground track comes from the rows
     written by earlier cycles and the seed.
  3. Every FACT_SHEETS_EVERY_CYCLES cycles (default 6), the fact sheets in ChromaDB
     (UC-32), so the Ask assistant sees the current altitude, trend and next pass;
     each sheet states the time of its figures. Skipped when the chroma extra or the
     cached embedding model is missing, or ChromaDB is down; tracking continues.

A failing cycle is logged and retried at the next interval; the loop never exits on
a store error, so a restart of one database does not stop tracking.
"""

from __future__ import annotations

import argparse
import logging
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
        summary["propagate"] = propagate.run(settings, db, session, hours_back=0, incremental=True)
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
    ap.add_argument("--interval", type=float, help="minutes between cycles (default SCHEDULER_INTERVAL_MINUTES, 60)")
    ap.add_argument("--first-delay", type=float, help="minutes before the first cycle (default SCHEDULER_FIRST_DELAY_MINUTES)")
    ap.add_argument("--no-fact-sheets", action="store_true", help="never refresh the ChromaDB fact sheets")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = Settings()
    interval = args.interval if args.interval is not None else settings.scheduler_interval_minutes
    first_delay = 0.0 if args.once else (
        args.first_delay if args.first_delay is not None else settings.scheduler_first_delay_minutes
    )
    every = 0 if args.no_fact_sheets else settings.fact_sheets_every_cycles
    if first_delay > 0:
        log.info("first cycle in %.0f min (the seed has just propagated)", first_delay)
        time.sleep(first_delay * 60)
    n = 0
    while True:
        started = time.monotonic()
        n += 1
        # cycle 1 after the delay, then every `every` cycles
        sheets = bool(every) and (args.once or (n - 1) % every == 0)
        try:
            summary = cycle(settings, online=not args.offline, fact_sheets=sheets)
            p = summary["propagate"]
            log.info(
                "cycle %d done: %s element sets, %s satellites, %s positions written "
                "(%s kept), %s passes written; fact sheets: %s",
                n, (summary.get("ingest") or {}).get("element_sets", 0),
                p["satellites_propagated"], p["positions_written"], p["positions_kept"],
                p["passes_written"], summary.get("fact_sheets", "not this cycle"),
            )
        except Exception as exc:  # noqa: BLE001 - keep the loop alive
            log.error("cycle failed: %s: %s", type(exc).__name__, exc)
            if args.once:
                return 1
        if args.once:
            return 0
        wait = max(0.0, interval * 60 - (time.monotonic() - started))
        log.info("next cycle in %.0f min", wait / 60)
        time.sleep(wait)


if __name__ == "__main__":
    sys.exit(main())
