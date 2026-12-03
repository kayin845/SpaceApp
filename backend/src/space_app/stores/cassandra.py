"""Cassandra: session, keyspace, the four query tables, and bulk writes.

Tables follow the proposal (section 5.2), with names and types aligned to MongoDB:

    ground_track_between_2_times  ((norad_id, day), ts ASC)            FR-17, FR-19
    current_pos_by_satellite      (norad_id, ts DESC)                  FR-18
    current_orbital_by_satellite  (norad_id, epoch DESC)               FR-04, FR-20
    passes_by_observer_day        ((observer_id, day), rise_ts ASC,    FR-24, FR-25
                                                       norad_id ASC)

Shared with MongoDB, same name and type on both sides:
    norad_id      int        satellites.norad_id (int32 in practice; unique index)
    observer_id   text       users.observer_id ("observer_<place>", like other prefixed ids)
    epoch, element columns   satellites.latest_elements.* (one mapping feeds both stores:
                             celestrak.map_elements)
    sat_name      text       copy of satellites.name, so the pass list needs no lookup

The passes table is not called "observations": MongoDB already has an
`observations` collection for community sightings.

All timestamps are UTC with millisecond precision, the same as BSON dates. The driver
returns naive datetimes; `utc()` makes them timezone-aware so they compare with
MongoDB's (tz-aware) values.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Sequence

from cassandra.cluster import Cluster, Session
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import dict_factory

from ..config import Settings

log = logging.getLogger(__name__)

TTL_14_DAYS = 14 * 24 * 3600  # UC-17: positions expire after 14 days

GROUND_TRACK = "ground_track_between_2_times"
CURRENT_POS = "current_pos_by_satellite"
ELEMENTS = "current_orbital_by_satellite"
PASSES = "passes_by_observer_day"
TABLES = (GROUND_TRACK, CURRENT_POS, ELEMENTS, PASSES)

SCHEMA = {
    GROUND_TRACK: f"""
CREATE TABLE IF NOT EXISTS {GROUND_TRACK} (
  norad_id int,
  day date,
  ts timestamp,
  lat_deg double,
  lon_deg double,
  alt_km double,
  speed_kms double,
  PRIMARY KEY ((norad_id, day), ts)
) WITH CLUSTERING ORDER BY (ts ASC)
  AND default_time_to_live = {TTL_14_DAYS}""",
    CURRENT_POS: f"""
CREATE TABLE IF NOT EXISTS {CURRENT_POS} (
  norad_id int,
  ts timestamp,
  day date,
  lat_deg double,
  lon_deg double,
  alt_km double,
  speed_kms double,
  PRIMARY KEY (norad_id, ts)
) WITH CLUSTERING ORDER BY (ts DESC)
  AND default_time_to_live = {TTL_14_DAYS}""",
    # column names = satellites.latest_elements keys in MongoDB
    ELEMENTS: f"""
CREATE TABLE IF NOT EXISTS {ELEMENTS} (
  norad_id int,
  epoch timestamp,
  mean_motion_rev_per_day double,
  eccentricity double,
  inclination_deg double,
  ra_of_asc_node_deg double,
  arg_of_pericenter_deg double,
  mean_anomaly_deg double,
  bstar double,
  mean_motion_dot double,
  mean_motion_ddot double,
  mean_altitude_km double,
  omm text,
  fetched_at timestamp,
  PRIMARY KEY (norad_id, epoch)
) WITH CLUSTERING ORDER BY (epoch DESC)""",
    PASSES: f"""
CREATE TABLE IF NOT EXISTS {PASSES} (
  observer_id text,
  day date,
  rise_ts timestamp,
  norad_id int,
  sat_name text,
  culminate_ts timestamp,
  set_ts timestamp,
  max_elev_deg double,
  PRIMARY KEY ((observer_id, day), rise_ts, norad_id)
) WITH CLUSTERING ORDER BY (rise_ts ASC, norad_id ASC)
  AND default_time_to_live = {TTL_14_DAYS}""",
}

ELEMENT_COLUMNS = (
    "norad_id", "epoch", "mean_motion_rev_per_day", "eccentricity", "inclination_deg",
    "ra_of_asc_node_deg", "arg_of_pericenter_deg", "mean_anomaly_deg", "bstar",
    "mean_motion_dot", "mean_motion_ddot", "mean_altitude_km", "omm", "fetched_at",
)
POSITION_COLUMNS = (
    "norad_id", "day", "ts", "lat_deg", "lon_deg", "alt_km", "speed_kms",
)
PASS_COLUMNS = (
    "observer_id", "day", "rise_ts", "norad_id", "sat_name", "culminate_ts",
    "set_ts", "max_elev_deg",
)


def _insert(table: str, columns: Sequence[str]) -> str:
    return (
        f"INSERT INTO {table} ({', '.join(columns)}) "
        f"VALUES ({', '.join('?' for _ in columns)})"
    )


STATEMENTS = {
    "insert_element": _insert(ELEMENTS, ELEMENT_COLUMNS),
    "insert_position": _insert(GROUND_TRACK, POSITION_COLUMNS),
    "insert_current_pos": _insert(CURRENT_POS, POSITION_COLUMNS),
    "insert_pass": _insert(PASSES, PASS_COLUMNS),
    "latest_element": f"SELECT * FROM {ELEMENTS} WHERE norad_id = ? LIMIT 1",
    "passes_in_window": (
        f"SELECT rise_ts, norad_id FROM {PASSES} "
        "WHERE observer_id = ? AND day = ? AND rise_ts >= ? AND rise_ts < ?"
    ),
    "delete_pass": (
        f"DELETE FROM {PASSES} WHERE observer_id = ? AND day = ? AND rise_ts = ? AND norad_id = ?"
    ),
}


# ---------------------------------------------------------------- small helpers
def utc(value: datetime | None) -> datetime | None:
    """Driver timestamps are naive UTC; make them aware."""
    if value is None:
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def as_date(value) -> date | None:
    """cassandra.util.Date (what the driver returns for `date`) -> datetime.date."""
    if value is None or isinstance(value, date):
        return value
    return value.date()


def days_between(start: datetime, end: datetime) -> list[date]:
    """Every UTC date the half-open window [start, end) touches."""
    days, d = [], start.astimezone(timezone.utc).date()
    last = (end - timedelta(microseconds=1)).astimezone(timezone.utc).date()
    while d <= last:
        days.append(d)
        d += timedelta(days=1)
    return days


# ---------------------------------------------------------------- session and schema
def get_cluster(settings: Settings) -> Cluster:
    return Cluster(
        [settings.cassandra_host],
        port=settings.cassandra_port,
        connect_timeout=settings.cassandra_connect_timeout,
    )


def get_session(settings: Settings, keyspace: bool = True) -> Session:
    """Connect and fail fast, like stores.mongo.get_db.

    With keyspace=True the session uses the app keyspace, which must exist
    (call ensure_schema first on a fresh node).
    """
    cluster = get_cluster(settings)
    session = cluster.connect()
    session.execute("SELECT release_version FROM system.local")
    session.row_factory = dict_factory
    if keyspace:
        session.set_keyspace(settings.cassandra_keyspace)
    return session


def ensure_schema(session: Session, settings: Settings) -> int:
    """Keyspace plus the four tables. Idempotent; returns the number of tables."""
    ks = settings.cassandra_keyspace
    # single-node classroom setting; a multi-node cluster needs NetworkTopologyStrategy
    session.execute(
        f"CREATE KEYSPACE IF NOT EXISTS {ks} WITH replication = "
        "{'class': 'SimpleStrategy', 'replication_factor': 1}"
    )
    session.set_keyspace(ks)
    for cql in SCHEMA.values():
        session.execute(cql)
    _PREPARED.pop(id(session), None)  # tables may have changed under old statements
    log.info("cassandra schema ensured: keyspace %s, %d tables", ks, len(SCHEMA))
    return len(SCHEMA)


def truncate_all(session: Session) -> None:
    for table in TABLES:
        session.execute(f"TRUNCATE {table}")
    log.warning("truncated %d Cassandra tables", len(TABLES))


_PREPARED: dict[int, dict] = {}


def prepared(session: Session, name: str):
    """Prepare each statement once per session."""
    cache = _PREPARED.setdefault(id(session), {})
    if name not in cache:
        cache[name] = session.prepare(STATEMENTS[name])
    return cache[name]


# ---------------------------------------------------------------- writes
def _write(
    session: Session, statement: str, params: list[tuple], concurrency: int
) -> list[int]:
    """Run one prepared statement for many parameter tuples; log failures, keep going.

    Returns the indexes of the parameter tuples that failed (empty when all succeeded).
    """
    if not params:
        return []
    results = execute_concurrent_with_args(
        session,
        prepared(session, statement),
        params,
        concurrency=concurrency,
        raise_on_first_error=False,
    )
    failed = [i for i, (ok, _) in enumerate(results) if not ok]
    if failed:
        first = results[failed[0]][1]
        log.warning(
            "%s: %d of %d writes failed, first error: %s",
            statement, len(failed), len(params), str(first)[:200],
        )
    return failed


def insert_element_sets(
    session: Session, rows: Sequence[dict], concurrency: int = 64
) -> set[int]:
    """One row per element set (FR-04). A newer epoch adds a row; a repeated epoch
    overwrites the same (norad_id, epoch) row, so no duplicate is created (UC-04 3a).

    Returns the NORAD numbers whose row was NOT written, so the caller can avoid
    pointing MongoDB's latest_elements_epoch at an element set Cassandra lacks.
    """
    params = [tuple(r[c] for c in ELEMENT_COLUMNS) for r in rows]
    failed = _write(session, "insert_element", params, concurrency)
    return {rows[i]["norad_id"] for i in failed}


def insert_positions(session: Session, rows: Sequence[dict], concurrency: int = 64) -> int:
    """The same minute rows into both position tables.
    Returns the number of minutes written to both."""
    params = [tuple(r[c] for c in POSITION_COLUMNS) for r in rows]
    failed = set(_write(session, "insert_position", params, concurrency))
    failed |= set(_write(session, "insert_current_pos", params, concurrency))
    return len(params) - len(failed)


def replace_passes(
    session: Session,
    observer_id: str,
    window_start: datetime,
    window_end: datetime,
    norad_ids: Iterable[int],
    rows: Iterable[dict],
    concurrency: int = 64,
) -> dict:
    """Write passes, first deleting the superseded predictions of the same satellites.

    A new orbit can move a rise time, which changes the primary key; TTL alone would
    leave the old prediction visible beside the new one.
    """
    recomputed = set(norad_ids)
    stale = []
    for day in days_between(window_start, window_end):
        for r in session.execute(
            prepared(session, "passes_in_window"),
            (observer_id, day, window_start, window_end),
        ):
            if r["norad_id"] in recomputed:
                stale.append((observer_id, day, r["rise_ts"], r["norad_id"]))
    deleted = len(stale) - len(_write(session, "delete_pass", stale, concurrency))
    params = [tuple(r[c] for c in PASS_COLUMNS) for r in rows]
    written = len(params) - len(_write(session, "insert_pass", params, concurrency))
    return {"deleted": deleted, "written": written}


# ---------------------------------------------------------------- reads used by the workers
def latest_element_set(session: Session, norad_id: int) -> dict | None:
    """The newest element set of a satellite (epoch DESC, so the first row)."""
    row = session.execute(prepared(session, "latest_element"), (norad_id,)).one()
    if row:
        row["epoch"] = utc(row["epoch"])
        row["fetched_at"] = utc(row["fetched_at"])
    return row
