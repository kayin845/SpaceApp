"""Cassandra session, schema and bulk writes.

Tables: positions_by_satellite_day, orbital_elements_by_satellite_month and
observations_by_observer_day. Timestamps are UTC with millisecond precision.
"""

from __future__ import annotations

import logging
import threading
from datetime import date, datetime, timedelta, timezone
from typing import Iterable, Sequence

from cassandra.cluster import Cluster, Session
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.query import BatchStatement, BatchType, dict_factory

from ..config import Settings

log = logging.getLogger(__name__)

TTL_14_DAYS = 14 * 24 * 3600

# rows per unlogged batch (one partition each), stays under the 5 KB batch warning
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
    "insert_element": _insert(ELEMENTS, ELEMENT_COLUMNS),
    "insert_position": _insert(POSITIONS, POSITION_COLUMNS),
    "insert_pass": _insert(PASSES, PASS_COLUMNS),
    "delete_pass": (
        f"DELETE FROM {PASSES} WHERE observer_id = ? AND day = ? AND rise_ts = ? AND norad_id = ?"
    ),
    "track": (
        f"SELECT ts, lat_deg, lon_deg, alt_km, speed_kms FROM {POSITIONS} "
        "WHERE norad_id = ? AND day = ? AND ts >= ? AND ts < ?"
    ),
    "last_position": (
        f"SELECT ts, elements_epoch FROM {POSITIONS} "
        "WHERE norad_id = ? AND day = ? ORDER BY ts DESC LIMIT 1"
    ),
    # the table is ts ASC, so read backwards from now to get the current minute
    "current_pos": (
        f"SELECT ts, lat_deg, lon_deg, alt_km, speed_kms, elements_epoch, generated_at "
        f"FROM {POSITIONS} WHERE norad_id = ? AND day = ? AND ts <= ? "
        "ORDER BY ts DESC LIMIT 1"
    ),
    "latest_element": f"SELECT * FROM {ELEMENTS} WHERE norad_id = ? AND month = ? LIMIT 1",
    "element_history": (
        f"SELECT epoch, fetched_at, mean_altitude_km, inclination FROM {ELEMENTS} "
        "WHERE norad_id = ? AND month = ?"
    ),
    "passes": (
        f"SELECT rise_ts, norad_id, sat_name, culminate_ts, set_ts, max_elev_deg, generated_at "
        f"FROM {PASSES} WHERE observer_id = ? AND day = ? AND rise_ts >= ? AND rise_ts < ?"
    ),
}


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
    """Aware timestamps and plain dates, ready for templates and JSON."""
    if row is None:
        return None
    out = {}
    for k, v in row.items():
        if isinstance(v, datetime):
            out[k] = utc(v)
        elif v is not None and type(v).__name__ == "Date":
            out[k] = as_date(v)
        else:
            out[k] = v
    return out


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
    """Connect and fail fast."""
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
    """Create the keyspace and the three tables. Idempotent."""
    ks = settings.cassandra_keyspace
    # single node, so SimpleStrategy is enough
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

    _PREPARED.pop(id(session), None)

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


def _write(
    session: Session, statement: str, params: list[tuple], concurrency: int
) -> list[int]:
    """Run one prepared statement for many rows. Returns the indexes that failed."""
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
    """One row per downloaded element set. Returns the NORAD ids that failed."""
    params = [tuple(r[c] for c in ELEMENT_COLUMNS) for r in rows]
    failed = _write(session, "insert_element", params, concurrency)
    return {rows[i]["norad_id"] for i in failed}


class AsyncWriter:
    """execute_async with at most `window` statements in flight. Timeouts are retried once."""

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
        self._slots.acquire()
        with self._idle:
            self._pending += 1
        self.statements += 1
        self._send(statement, n_rows, self.retries)

    def _send(self, statement, n_rows: int, retries_left: int) -> None:
        try:
            future = self.session.execute_async(statement)
        except Exception as exc:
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
            self._send(statement, n_rows, retries_left - 1)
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
    """Index ranges of at most `size` rows that stay inside one UTC day."""
    chunks, start = [], 0
    for i in range(1, len(days) + 1):
        if i == len(days) or days[i] != days[start] or i - start == size:
            chunks.append((start, i))
            start = i
    return chunks


def submit_positions(
    writer: AsyncWriter, params: Sequence[tuple], chunks: Sequence[tuple[int, int]]
) -> int:
    """Queue minute rows as one unlogged batch per partition."""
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
    """Write minute rows batched per partition. Returns rows written."""
    params = [tuple(r[c] for c in POSITION_COLUMNS) for r in rows]
    order = sorted(range(len(params)), key=lambda i: (params[i][0], params[i][1]))
    params = [params[i] for i in order]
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
    """Write new passes and delete the ones they replace. A satellite keeps its old passes if its writes fail."""

    def ms(t: datetime) -> datetime:  # Cassandra keeps milliseconds only
        t = utc(t)
        return t.replace(microsecond=t.microsecond // 1000 * 1000)

    rows = list(rows)
    recomputed = set(norad_ids)
    new_by_key = {(r["day"], ms(r["rise_ts"]), r["norad_id"]): r for r in rows}
    stale, unchanged = [], set()
    for day in days_between(window_start, window_end):
        for r in session.execute(
            prepared(session, "passes"), (observer_id, day, window_start, window_end)
        ):
            key = (day, utc(r["rise_ts"]), r["norad_id"])
            new = new_by_key.get(key)
            if new is not None:
                if (utc(r["culminate_ts"]) == ms(new["culminate_ts"]) and utc(r["set_ts"]) == ms(new["set_ts"])
                        and r["max_elev_deg"] == new["max_elev_deg"] and r["sat_name"] == new["sat_name"]):
                    unchanged.add(key)
            elif r["norad_id"] in recomputed:
                stale.append((observer_id, day, r["rise_ts"], r["norad_id"]))
    to_write = [r for k, r in new_by_key.items() if k not in unchanged]
    params = [tuple(r[c] for c in PASS_COLUMNS) for r in to_write]
    failed = _write(session, "insert_pass", params, concurrency)
    failed_satellites = {to_write[i]["norad_id"] for i in failed}
    superseded = [key for key in stale if key[3] not in failed_satellites]
    deleted = len(superseded) - len(_write(session, "delete_pass", superseded, concurrency))
    return {"deleted": deleted, "written": len(params) - len(failed), "unchanged": len(unchanged)}


def latest_element_set(
    session: Session,
    norad_id: int,
    epoch_hint: datetime | None = None,
    search_months: int = 12,
) -> dict | None:
    """Newest element set. Tries the hinted month first, then earlier months."""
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
