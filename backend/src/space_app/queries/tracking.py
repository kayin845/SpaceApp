"""Tracking queries: the Cassandra module of the API gateway (docs/cassandra.md).

One function per query. Every read fixes a complete partition key and uses the
clustering columns for time order; a request covering several days or months is
split into bounded partition reads and merged here. No query needs ALLOW FILTERING.

    Q1 ground_track       positions_by_satellite_day           FR-19
    Q2 current_position   positions_by_satellite_day           FR-18
    Q3 latest_elements    orbital_elements_by_satellite_month  FR-04
    Q4 element_history    orbital_elements_by_satellite_month  FR-20
    Q5 passes_on_day      observations_by_observer_day         FR-24
       upcoming_passes    observations_by_observer_day         FR-25

Every function takes the Cassandra session and returns plain dicts with
timezone-aware UTC datetimes.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Iterable

from ..stores import cassandra
from .catalog import ValidationError

MAX_TRACK_WINDOW = timedelta(days=7)
MAX_PASS_HOURS = 72
DEFAULT_HISTORY_MONTHS = 24


def _now(now: datetime | None = None) -> datetime:
    now = now or datetime.now(timezone.utc)
    return now if now.tzinfo else now.replace(tzinfo=timezone.utc)


def floor_minute(t: datetime) -> datetime:
    return _now(t).astimezone(timezone.utc).replace(second=0, microsecond=0)


def parse_day(value: str | date | None) -> date:
    """YYYY-MM-DD from a query string; today (UTC) when empty."""
    if value is None or value == "":
        return _now().date()
    if isinstance(value, date):
        return value
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise ValidationError(f"Invalid date {value!r}; use YYYY-MM-DD.") from exc


# ---------------------------------------------------------------- Q1 ground track
def ground_track(session, norad_id: int, start: datetime, end: datetime) -> list[dict]:
    """Minute positions in [start, end), oldest first, across every UTC day touched."""
    start, end = _now(start), _now(end)
    if start >= end:
        raise ValidationError("The start of the window must be before its end.")
    if end - start > MAX_TRACK_WINDOW:
        raise ValidationError("A ground track window can cover at most 7 days.")
    stmt = cassandra.prepared(session, "track")
    points: list[dict] = []
    for day in cassandra.days_between(start, end):  # each day is one partition, in order
        for row in session.execute(stmt, (norad_id, day, start, end)):
            points.append(cassandra.clean_row(row))
    return points


def track_window(
    session, norad_id: int, now: datetime | None = None,
    hours_back: int = 24, hours_ahead: int = 24,
) -> dict:
    """UC-19: the last and next hours, split at the current minute for drawing."""
    if not (0 <= hours_back <= 72 and 0 <= hours_ahead <= 72) or hours_back + hours_ahead == 0:
        raise ValidationError("hours_back and hours_ahead must be between 0 and 72.")
    now = floor_minute(now)
    points = ground_track(
        session, norad_id,
        now - timedelta(hours=hours_back), now + timedelta(hours=hours_ahead, minutes=1),
    )
    return {
        "norad_id": norad_id,
        "now": now,
        "past": [p for p in points if p["ts"] <= now],
        "future": [p for p in points if p["ts"] >= now],
    }


# ---------------------------------------------------------------- Q2 current position
def current_position(session, norad_id: int, now: datetime | None = None) -> dict | None:
    """The prediction for the current UTC minute, or None (UC-18 1a).

    Reads the (norad_id, today) partition of positions_by_satellite_day backwards:
    ts <= now ORDER BY ts DESC LIMIT 1. Future rows exist (propagation writes 24 h
    ahead), hence the bound; a row from an earlier minute is not shown as current.
    """
    now = floor_minute(now)
    row = session.execute(
        cassandra.prepared(session, "current_pos"), (norad_id, now.date(), now)
    ).one()
    row = cassandra.clean_row(row)
    if row is None or row["ts"] != now:
        return None
    return row


# ---------------------------------------------------------------- Q3 latest elements
def latest_elements(session, norad_id: int, latest_epoch: datetime | None) -> dict | None:
    """Newest element set. The month partition comes from MongoDB's
    satellites.latest_elements_epoch; without it the recent months are searched."""
    return cassandra.latest_element_set(session, norad_id, latest_epoch)


# ---------------------------------------------------------------- Q4 element history
def element_history(
    session, norad_id: int, latest_epoch: datetime | None,
    months: int = DEFAULT_HISTORY_MONTHS, now: datetime | None = None,
) -> list[dict]:
    """UC-20: one point per epoch, oldest first, over the last `months` epoch months.

    Reads one partition per month back from the latest epoch's month (or the current
    month). Repeated downloads of an epoch keep the newest fetched_at.
    """
    if not 1 <= months <= 120:
        raise ValidationError("months must be between 1 and 120.")
    month = cassandra.month_of(cassandra.utc(latest_epoch) if latest_epoch else _now(now))
    stmt = cassandra.prepared(session, "element_history")
    by_epoch: dict[datetime, dict] = {}
    for _ in range(months):
        for row in session.execute(stmt, (norad_id, month)):
            row = cassandra.clean_row(row)
            kept = by_epoch.get(row["epoch"])
            if kept is None or row["fetched_at"] > kept["fetched_at"]:
                by_epoch[row["epoch"]] = row
        month = cassandra.previous_month(month)
    return [by_epoch[e] for e in sorted(by_epoch)]


# ---------------------------------------------------------------- Q5 passes
def passes_on_day(
    session, observer_id: str, day: date,
    start: datetime | None = None, end: datetime | None = None,
) -> list[dict]:
    """Passes rising on one UTC day over an observer, soonest first.
    start/end narrow the rise_ts range inside that partition."""
    if not observer_id:
        raise ValidationError("observer_id is required.")
    day_start = datetime(day.year, day.month, day.day, tzinfo=timezone.utc)
    lo = max(_now(start), day_start) if start else day_start
    hi = min(_now(end), day_start + timedelta(days=1)) if end else day_start + timedelta(days=1)
    if lo >= hi:
        return []
    rows = session.execute(cassandra.prepared(session, "passes"), (observer_id, day, lo, hi))
    return [cassandra.clean_row(r) for r in rows]


def upcoming_passes(
    session, observer_id: str, now: datetime | None = None, hours: int = 24,
    norad_ids: Iterable[int] | None = None,
) -> list[dict]:
    """UC-25 steps 3-5: future passes in the next `hours`, soonest first.

    Reads today's partition and the following days' as needed. With norad_ids
    (the followed satellites from Dgraph), only those satellites are kept.
    """
    if not 1 <= hours <= MAX_PASS_HOURS:
        raise ValidationError(f"hours must be between 1 and {MAX_PASS_HOURS}.")
    now = _now(now)
    end = now + timedelta(hours=hours)
    keep = set(norad_ids) if norad_ids is not None else None
    out = []
    for day in cassandra.days_between(now, end):
        for p in passes_on_day(session, observer_id, day, now, end):
            if keep is None or p["norad_id"] in keep:
                out.append(p)
    return out


def norad_from_xid(xid: str) -> int | None:
    """Dgraph/MongoDB satellite id "sat_25544" -> 25544."""
    head, _, tail = (xid or "").partition("_")
    return int(tail) if head == "sat" and tail.isdigit() else None
