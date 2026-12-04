"""Cassandra: session, keyspace, the three query tables of docs/cassandra.md, bulk writes.

    positions_by_satellite_day           ((norad_id, day), ts ASC)          FR-17, FR-18, FR-19
    orbital_elements_by_satellite_month  ((norad_id, month), epoch DESC,    FR-04, FR-20
                                                             fetched_at DESC)
    observations_by_observer_day         ((observer_id, day), rise_ts ASC,  FR-24, FR-25
                                                              norad_id ASC)

Links to MongoDB (kept by the workers and the gateway, not by constraints):
    norad_id     int    satellites.norad_id
    observer_id  text   users.observer_id ("observer_<place>")
    sat_name     text   copy of satellites.name, so the pass list needs no lookup
observations_by_observer_day holds *predicted passes*; MongoDB's `observations`
collection is the unrelated community sightings.

All dates and timestamps are UTC with millisecond precision, the same as BSON dates.
`day` is the UTC date of the event and `month` the first day of the epoch's month.
The driver returns naive datetimes; `utc()` makes them timezone-aware so they compare
with MongoDB's (tz-aware) values.
"""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Sequence

from cassandra.cluster import Cluster, Session
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import dict_factory

from ..config import Settings

log = logging.getLogger(__name__)

TTL_14_DAYS = 14 * 24 * 3600  # positions and passes expire 14 days after each write

# Rows per unlogged batch. Every batch holds rows of one (norad_id, day) partition,
# which Cassandra applies as a single mutation. 40 minute rows are about 4 KB, under
# the default batch_size_warn_threshold (5 KB) and far under the 50 KB failure limit.
POSITION_BATCH_ROWS = 40

POSITIONS = "positions_by_satellite_day"
ELEMENTS = "orbital_elements_by_satellite_month"
PASSES = "observations_by_observer_day"
TABLES = (POSITIONS, ELEMENTS, PASSES)
SCHEMA = {
    POSITIONS: f"""
CREATE TABLE IF NOT EXISTS {POSITIONS} (
  norad_id int,
  day date,
  ts timestamp,
  lat_deg double,
  lon_deg double,
  alt_km double,
  speed_kms double,
  elements_epoch timestamp,
  generated_at timestamp,
  PRIMARY KEY ((norad_id, day), ts)
) WITH CLUSTERING ORDER BY (ts ASC)
  AND default_time_to_live = {TTL_14_DAYS}""",
    ELEMENTS: f"""
CREATE TABLE IF NOT EXISTS {ELEMENTS} (
  norad_id int,
  month date,
  epoch timestamp,
  fetched_at timestamp,
  mean_motion double,
  eccentricity double,
  inclination double,
  raan double,
  arg_pericenter double,
  mean_anomaly double,
  bstar double,
  mean_motion_dot double,
  mean_motion_ddot double,
  mean_altitude_km double,
  omm text,
  PRIMARY KEY ((norad_id, month), epoch, fetched_at)
) WITH CLUSTERING ORDER BY (epoch DESC, fetched_at DESC)""",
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
  generated_at timestamp,
  PRIMARY KEY ((observer_id, day), rise_ts, norad_id)
) WITH CLUSTERING ORDER BY (rise_ts ASC, norad_id ASC)
  AND default_time_to_live = {TTL_14_DAYS}""",
}

# Expected key layout, used to detect a table left over with an older shape.
SHAPES = {
    POSITIONS: (("norad_id", "day"), ("ts asc",)),
    ELEMENTS: (("norad_id", "month"), ("epoch desc", "fetched_at desc")),
    PASSES: (("observer_id", "day"), ("rise_ts asc", "norad_id asc")),
}

ELEMENT_COLUMNS = (
    "norad_id", "month", "epoch", "fetched_at", "mean_motion", "eccentricity",
    "inclination", "raan", "arg_pericenter", "mean_anomaly", "bstar",
    "mean_motion_dot", "mean_motion_ddot", "mean_altitude_km", "omm",
)
ELEMENT_TYPES = {c: "double" for c in ELEMENT_COLUMNS} | {
    "norad_id": "int", "month": "date", "epoch": "timestamp",
    "fetched_at": "timestamp", "omm": "text",
}
POSITION_COLUMNS = (
    "norad_id", "day", "ts", "lat_deg", "lon_deg", "alt_km", "speed_kms",
    "elements_epoch", "generated_at",
)
PASS_COLUMNS = (
    "observer_id", "day", "rise_ts", "norad_id", "sat_name", "culminate_ts",
    "set_ts", "max_elev_deg", "generated_at",
)
COLUMNS = {
    POSITIONS: POSITION_COLUMNS,
    ELEMENTS: ELEMENT_COLUMNS,
    PASSES: PASS_COLUMNS,
}


def _insert(table: str, columns: Sequence[str]) -> str:
    return (
        f"INSERT INTO {table} ({', '.join(columns)}) "
        f"VALUES ({', '.join('?' for _ in columns)})"
    )


STATEMENTS = {
    # writes
    "insert_element": _insert(ELEMENTS, ELEMENT_COLUMNS),
    "insert_position": _insert(POSITIONS, POSITION_COLUMNS),
    "insert_pass": _insert(PASSES, PASS_COLUMNS),
    "delete_pass": (
        f"DELETE FROM {PASSES} WHERE observer_id = ? AND day = ? AND rise_ts = ? AND norad_id = ?"
    ),
    # Q1 ground track: one (norad_id, day) partition, a ts range
    "track": (
        f"SELECT ts, lat_deg, lon_deg, alt_km, speed_kms FROM {POSITIONS} "
        "WHERE norad_id = ? AND day = ? AND ts >= ? AND ts < ?"
    ),
    # last stored minute of a partition and the element set it came from (the
    # scheduler writes only what is missing after it)
    "last_position": (
        f"SELECT ts, elements_epoch FROM {POSITIONS} "
        "WHERE norad_id = ? AND day = ? ORDER BY ts DESC LIMIT 1"
    ),
    # Q2 current position: same partition, read backwards from the current minute.
    # The table clusters ts ASC, so without ORDER BY ts DESC, LIMIT 1 would return the
    # day's first minute; ts <= now keeps the future predictions out.
    "current_pos": (
        f"SELECT ts, lat_deg, lon_deg, alt_km, speed_kms, elements_epoch, generated_at "
        f"FROM {POSITIONS} WHERE norad_id = ? AND day = ? AND ts <= ? "
        "ORDER BY ts DESC LIMIT 1"
    ),
    # Q3 latest element set: first row of the epoch-month partition
    "latest_element": f"SELECT * FROM {ELEMENTS} WHERE norad_id = ? AND month = ? LIMIT 1",
    # Q4 element history: one epoch-month partition
    "element_history": (
        f"SELECT epoch, fetched_at, mean_altitude_km, inclination FROM {ELEMENTS} "
        "WHERE norad_id = ? AND month = ?"
    ),
    # Q5 passes: one observer-day partition, a rise_ts range
    "passes": (
        f"SELECT rise_ts, norad_id, sat_name, culminate_ts, set_ts, max_elev_deg, generated_at "
        f"FROM {PASSES} WHERE observer_id = ? AND day = ? AND rise_ts >= ? AND rise_ts < ?"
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


def month_of(t: datetime) -> date:
    """The `month` bucket: first day of the UTC month of an epoch."""
    t = t.astimezone(timezone.utc) if t.tzinfo else t
    return date(t.year, t.month, 1)


def previous_month(m: date) -> date:
    return date(m.year - 1, 12, 1) if m.month == 1 else date(m.year, m.month - 1, 1)


def days_between(start: datetime, end: datetime) -> list[date]:
    """Every UTC date the half-open window [start, end) touches."""
    days, d = [], start.astimezone(timezone.utc).date()
    last = (end - timedelta(microseconds=1)).astimezone(timezone.utc).date()
    while d <= last:
        days.append(d)
        d += timedelta(days=1)
    return days


def clean_row(row: dict | None) -> dict | None:
    """Timestamps aware, dates as datetime.date: values ready for templates and JSON."""
    if row is None:
        return None
    out = {}
    for k, v in row.items():
        if isinstance(v, datetime):
            out[k] = utc(v)
        elif v is not None and type(v).__name__ == "Date":  # cassandra.util.Date
            out[k] = as_date(v)
        else:
            out[k] = v
    return out


# ---------------------------------------------------------------- session and schema
def get_cluster(settings: Settings, connect_timeout: float | None = None) -> Cluster:
    return Cluster(
        [settings.cassandra_host],
        port=settings.cassandra_port,
        connect_timeout=connect_timeout or settings.cassandra_connect_timeout,
        control_connection_timeout=connect_timeout or settings.cassandra_connect_timeout,
    )


def get_session(
    settings: Settings, keyspace: bool = True, connect_timeout: float | None = None
) -> Session:
    """Connect and fail fast, like stores.mongo.get_db.

    With keyspace=True the session uses the app keyspace, which must exist
    (call ensure_schema first on a fresh node).
    """
    cluster = get_cluster(settings, connect_timeout)
    try:
        session = cluster.connect()
        session.execute("SELECT release_version FROM system.local")
        session.row_factory = dict_factory
        if keyspace:
            session.set_keyspace(settings.cassandra_keyspace)
    except Exception:
        cluster.shutdown()
        raise
    return session


def _table_layout(session: Session, ks: str) -> dict[str, dict]:
    """{table: {"partition": (...), "clustering": (...), "columns": {name: type}}}."""
    layout: dict[str, dict] = {}
    rows = session.execute(
        "SELECT table_name, column_name, kind, position, clustering_order, type "
        "FROM system_schema.columns WHERE keyspace_name = %s",
        (ks,),
    )
    raw: dict[str, dict] = {}
    for r in rows:
        t = raw.setdefault(r["table_name"], {"partition": [], "clustering": [], "columns": {}})
        t["columns"][r["column_name"]] = r["type"]
        if r["kind"] == "partition_key":
            t["partition"].append((r["position"], r["column_name"]))
        elif r["kind"] == "clustering":
            t["clustering"].append(
                (r["position"], f'{r["column_name"]} {(r["clustering_order"] or "asc").lower()}')
            )
    for name, t in raw.items():
        layout[name] = {
            "partition": tuple(n for _, n in sorted(t["partition"])),
            "clustering": tuple(n for _, n in sorted(t["clustering"])),
            "columns": t["columns"],
        }
    return layout


def ensure_schema(session: Session, settings: Settings) -> int:
    """Keyspace plus the three tables. Idempotent; returns the number of tables.

    Earlier development tables with different names are left in place. The seed
    loads the current tables from source snapshots.
    """
    ks = settings.cassandra_keyspace
    # single-node classroom setting; a multi-node cluster needs NetworkTopologyStrategy
    session.execute(
        f"CREATE KEYSPACE IF NOT EXISTS {ks} WITH replication = "
        "{'class': 'SimpleStrategy', 'replication_factor': 1}"
    )
    session.set_keyspace(ks)
    layout = _table_layout(session, ks)

    for table, (partition, clustering) in SHAPES.items():
        current = layout.get(table)
        if current is None:
            continue
        same_keys = current["partition"] == partition and current["clustering"] == clustering
        missing = [c for c in COLUMNS[table] if c not in current["columns"]]
        if not same_keys or (missing and table != ELEMENTS):
            raise RuntimeError(
                f"{ks}.{table} exists with keys {current['partition']} {current['clustering']}, "
                f"expected {partition} {clustering}; missing columns: {missing}. "
                "Use a fresh Cassandra keyspace or migrate the table explicitly."
            )
        elif table == ELEMENTS and missing:
            for c in missing:
                session.execute(f"ALTER TABLE {table} ADD {c} {ELEMENT_TYPES[c]}")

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
    """One row per downloaded element set (FR-04, UC-04).

    A new download of a known epoch carries a new fetched_at and adds a row; replaying
    the same saved response reuses fetched_at and overwrites the identical row.
    Returns the NORAD numbers whose row was NOT written, so the caller does not point
    MongoDB's latest_elements_epoch at an element set Cassandra lacks.
    """
    params = [tuple(r[c] for c in ELEMENT_COLUMNS) for r in rows]
    failed = _write(session, "insert_element", params, concurrency)
    return {rows[i]["norad_id"] for i in failed}


class AsyncWriter:
    """Sends statements with execute_async, at most `window` in flight at once.

    submit() returns at once unless the window is full, so the caller computes the
    next satellite while earlier batches are being written. A write that times out
    is retried once (every write here is idempotent: same key, same values); other
    failures are counted and the run continues. flush() waits for everything sent.
    Callbacks run on the driver's I/O thread, so they only update counters.
    """

    RETRYABLE = ("WriteTimeout", "OperationTimedOut", "Unavailable", "OverloadedErrorMessage")

    def __init__(self, session: Session, window: int = 64, retries: int = 1):
        self.session = session
        self.window = window
        self.retries = retries
        self._slots = threading.BoundedSemaphore(window)
        self._idle = threading.Condition()
        self._pending = 0
        self.rows_ok = 0
        self.rows_failed = 0
        self.statements = 0
        self.first_error: Exception | None = None

    def submit(self, statement, n_rows: int) -> None:
        self._slots.acquire()  # blocks only while `window` statements are in flight
        with self._idle:
            self._pending += 1
        self.statements += 1
        self._send(statement, n_rows, self.retries)

    def _send(self, statement, n_rows: int, retries_left: int) -> None:
        try:
            future = self.session.execute_async(statement)
        except Exception as exc:  # e.g. no host available
            self._finish(failed=n_rows, error=exc)
            return
        future.add_callbacks(
            self._done, self._failed,
            callback_args=(n_rows,), errback_args=(statement, n_rows, retries_left),
        )

    def _done(self, _result, n_rows: int) -> None:
        self._finish(ok=n_rows)

    def _failed(self, exc, statement, n_rows: int, retries_left: int) -> None:
        if retries_left and type(exc).__name__ in self.RETRYABLE:
            self._send(statement, n_rows, retries_left - 1)  # non-blocking, safe here
            return
        self._finish(failed=n_rows, error=exc)

    def _finish(self, ok: int = 0, failed: int = 0, error: Exception | None = None) -> None:
        with self._idle:
            self.rows_ok += ok
            self.rows_failed += failed
            if error is not None and self.first_error is None:
                self.first_error = error
            self._pending -= 1
            if not self._pending:
                self._idle.notify_all()
        self._slots.release()

    def flush(self) -> dict:
        with self._idle:
            while self._pending:
                self._idle.wait()
        if self.rows_failed:
            log.warning(
                "%d rows in failed writes, first error: %s",
                self.rows_failed, str(self.first_error)[:200],
            )
        return {"ok": self.rows_ok, "failed": self.rows_failed, "statements": self.statements}


def day_chunks(days: Sequence[date], size: int = POSITION_BATCH_ROWS) -> list[tuple[int, int]]:
    """(start, end) index ranges of at most `size` rows that never cross a UTC day,
    so each range is one partition of positions_by_satellite_day."""
    chunks, start = [], 0
    for i in range(1, len(days) + 1):
        if i == len(days) or days[i] != days[start] or i - start == size:
            chunks.append((start, i))
            start = i
    return chunks


def submit_positions(
    writer: AsyncWriter, params: Sequence[tuple], chunks: Sequence[tuple[int, int]]
) -> int:
    """Queue minute rows (tuples in POSITION_COLUMNS order) as per-partition unlogged
    batches. Returns the number of rows queued; the outcome is in writer.flush()."""
    insert = prepared(writer.session, "insert_position")
    queued = 0
    for start, end in chunks:
        if start >= end:
            continue
        batch = BatchStatement(batch_type=BatchType.UNLOGGED)
        for p in params[start:end]:
            batch.add(insert, p)
        writer.submit(batch, end - start)
        queued += end - start
    return queued


def insert_positions(session: Session, rows: Sequence[dict], concurrency: int = 64) -> int:
    """Minute rows into positions_by_satellite_day (UC-17 step 5), batched per
    partition. Retries are idempotent (same key, same values). Returns rows written."""
    params = [tuple(r[c] for c in POSITION_COLUMNS) for r in rows]
    order = sorted(range(len(params)), key=lambda i: (params[i][0], params[i][1]))
    params = [params[i] for i in order]
    # chunks must not mix satellites either
    keys = [(p[0], p[1]) for p in params]
    writer = AsyncWriter(session, window=concurrency)
    submit_positions(writer, params, day_chunks(keys))
    return writer.flush()["ok"]


def last_position(session: Session, norad_id: int, day: date) -> dict | None:
    """Newest stored minute of one (norad_id, day) partition, or None."""
    return clean_row(session.execute(prepared(session, "last_position"), (norad_id, day)).one())


def replace_passes(
    session: Session,
    observer_id: str,
    window_start: datetime,
    window_end: datetime,
    norad_ids: Iterable[int],
    rows: Iterable[dict],
    concurrency: int = 64,
) -> dict:
    """Write passes and delete the superseded predictions of the same satellites.

    A new orbit can move a rise time, which changes the primary key; TTL alone would
    leave the old prediction visible beside the new one (docs/cassandra.md, table 3).
    Keep the previous predictions for a satellite if any of its replacement
    writes fail. The next run can retry the replacements and remove stale keys.
    """
    rows = list(rows)
    recomputed = set(norad_ids)
    new_keys = set()
    for row in rows:
        rise = utc(row["rise_ts"])
        rise = rise.replace(microsecond=rise.microsecond // 1000 * 1000)
        new_keys.add((row["day"], rise, row["norad_id"]))
    stale = []
    for day in days_between(window_start, window_end):
        for r in session.execute(
            prepared(session, "passes"), (observer_id, day, window_start, window_end)
        ):
            key = (day, utc(r["rise_ts"]), r["norad_id"])
            new = new_by_key.get(key)
            if new is not None:
                if (utc(r["culminate_ts"]) == new["culminate_ts"] and utc(r["set_ts"]) == new["set_ts"]
                        and r["max_elev_deg"] == new["max_elev_deg"] and r["sat_name"] == new["sat_name"]):
                    unchanged.add(key)
            elif r["norad_id"] in recomputed:
                stale.append((observer_id, day, r["rise_ts"], r["norad_id"]))
    params = [tuple(r[c] for c in PASS_COLUMNS) for r in rows]
    failed = _write(session, "insert_pass", params, concurrency)
    failed_satellites = {rows[i]["norad_id"] for i in failed}
    superseded = [key for key in stale if key[3] not in failed_satellites]
    deleted = len(superseded) - len(_write(session, "delete_pass", superseded, concurrency))
    return {"deleted": deleted, "written": len(params) - len(failed)}


# ---------------------------------------------------------------- reads used by the workers
def latest_element_set(
    session: Session,
    norad_id: int,
    epoch_hint: datetime | None = None,
    search_months: int = 12,
) -> dict | None:
    """The newest element set of a satellite.

    The month partition comes from MongoDB's latest_elements_epoch (epoch_hint), as
    docs/cassandra.md describes. Without a hint, or if that partition is empty, the
    months back from the current one are tried, newest first.
    """
    months = []
    if epoch_hint is not None:
        months.append(month_of(utc(epoch_hint)))
    m = month_of(datetime.now(timezone.utc))
    for _ in range(search_months):
        if m not in months:
            months.append(m)
        m = previous_month(m)
    stmt = prepared(session, "latest_element")
    for month in months:
        row = session.execute(stmt, (norad_id, month)).one()
        if row:
            return clean_row(row)
    return None
