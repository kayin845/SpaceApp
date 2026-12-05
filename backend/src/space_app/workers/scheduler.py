"""Loop that keeps tracking data fresh after the seed: CelesTrak refresh,
propagation, and the fact sheets every few cycles.

    python -m space_app.workers.scheduler [--once]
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
    except Exception as exc:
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
        except Exception as exc:  # noqa: BLE001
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
