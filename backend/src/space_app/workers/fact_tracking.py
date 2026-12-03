"""Cassandra lines for the satellite fact sheets (UC-32 step 2, SCRUM-43).

For each tracked satellite the fact-sheet worker asks for three figures:

  * current altitude     positions_by_satellite_day, the current UTC minute (Q2)
  * two-week trend       orbital_elements_by_satellite_month, mean altitude of the
                         element sets in the 14 days up to the newest epoch (Q4)
  * next pass            observations_by_observer_day, the first pass in the next
                         24 hours over each demo observer (Q5)

Each figure that Cassandra cannot supply is simply left out (UC-32 2a), and when
Cassandra is unreachable the sheets keep their MongoDB lines only. Kept free of the
Chroma imports so it can be used and tested without the `chroma` extra.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from ..config import Settings
from ..queries import tracking

log = logging.getLogger(__name__)

TREND_DAYS = 14
PASS_HOURS = 24


@dataclass
class Observer:
    observer_id: str
    name: str
    zone: object = timezone.utc


@dataclass
class TrackingContext:
    """What one fact-sheet run reads from Cassandra once, before the per-satellite reads."""

    session: object
    now: datetime
    observers: list[Observer] = field(default_factory=list)
    # observer_id -> norad_id -> first upcoming pass
    next_pass: dict[str, dict[int, dict]] = field(default_factory=dict)


def _zone(name: str | None):
    try:
        return ZoneInfo(name) if name else timezone.utc
    except (ZoneInfoNotFoundError, ValueError):
        return timezone.utc


def load_observers(mongo_db, settings: Settings) -> list[Observer]:
    """Distinct users.observer_id with the observer's name and time zone; the .env
    observer when no user has one (same rule as the propagation job)."""
    observers: dict[str, Observer] = {}
    for u in mongo_db.users.find(
        {"observer_id": {"$type": "string"}}, {"observer_id": 1, "settings.observer": 1}
    ):
        obs = (u.get("settings") or {}).get("observer") or {}
        observers.setdefault(
            u["observer_id"],
            Observer(u["observer_id"], obs.get("name") or u["observer_id"],
                     _zone(obs.get("timezone") or settings.observer_tz)),
        )
    if not observers:
        return [Observer(settings.observer_id, settings.observer_name, _zone(settings.observer_tz))]
    return list(observers.values())


def build_context(session, mongo_db, settings: Settings, now: datetime | None = None) -> TrackingContext | None:
    """Read the next-24-hour passes once per observer. None if Cassandra fails here."""
    if session is None:
        return None
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    ctx = TrackingContext(session=session, now=now, observers=load_observers(mongo_db, settings))
    try:
        for obs in ctx.observers:
            first: dict[int, dict] = {}
            for p in tracking.upcoming_passes(session, obs.observer_id, now, PASS_HOURS):
                first.setdefault(p["norad_id"], p)  # soonest first
            ctx.next_pass[obs.observer_id] = first
    except Exception as exc:  # the sheets still carry their MongoDB lines
        log.warning("fact sheets without Cassandra figures: %s: %s", type(exc).__name__, exc)
        return None
    return ctx


def _hm(t: datetime, zone=timezone.utc) -> str:
    return t.astimezone(zone).strftime("%H:%M")


def satellite_lines(ctx: TrackingContext | None, satellite: dict) -> tuple[list[str], dict]:
    """(sentences, Chroma metadata) for one satellite; empty when there is no data."""
    if ctx is None or not satellite.get("norad_id"):
        return [], {}
    norad = satellite["norad_id"]
    name = satellite.get("name") or f"NORAD {norad}"
    lines: list[str] = []
    fields: dict = {}
    try:
        # current altitude (Q2): only the prediction for the current minute
        pos = tracking.current_position(ctx.session, norad, ctx.now)
        if pos:
            # altitude only: latitude and longitude change every minute and would make
            # the sheet longer without helping retrieval (the model reads 256 wordpieces)
            lines.append(
                f"Current altitude {pos['alt_km']:.0f} km at {pos['ts']:%Y-%m-%d %H:%M} UTC."
            )
            fields["current_altitude_km"] = round(float(pos["alt_km"]), 1)

        # two-week altitude trend (Q4): the months touched by the 14-day window
        history = tracking.element_history(
            ctx.session, norad, satellite.get("latest_elements_epoch"), months=2, now=ctx.now
        )
        history = [h for h in history if h.get("mean_altitude_km") is not None]
        if history:
            newest = history[-1]
            window = [h for h in history if h["epoch"] >= newest["epoch"] - timedelta(days=TREND_DAYS)]
            first = window[0]
            if len(window) > 1:
                change = newest["mean_altitude_km"] - first["mean_altitude_km"]
                days = max(1, round((newest["epoch"] - first["epoch"]).total_seconds() / 86400))
                direction = "rose" if change > 0.05 else "fell" if change < -0.05 else "held steady"
                lines.append(
                    f"Altitude trend: over {days} days to {newest['epoch']:%Y-%m-%d}, the mean "
                    f"altitude {direction} from {first['mean_altitude_km']:.1f} km to "
                    f"{newest['mean_altitude_km']:.1f} km ({change:+.1f} km, "
                    f"{len(window)} element sets)."
                )
                fields["altitude_trend_km"] = round(change, 2)
            else:
                lines.append(
                    f"Mean altitude {newest['mean_altitude_km']:.1f} km from the element set of "
                    f"{newest['epoch']:%Y-%m-%d}; the two-week trend builds up as data is collected."
                )
            fields["mean_altitude_km"] = round(float(newest["mean_altitude_km"]), 1)

        # next pass (Q5) over each observer
        for obs in ctx.observers:
            p = ctx.next_pass.get(obs.observer_id, {}).get(norad)
            if p is None:
                continue
            parts = [
                f"Next pass of {name} over {obs.name}: rises {p['rise_ts']:%Y-%m-%d %H:%M} UTC "
                f"({_hm(p['rise_ts'], obs.zone)} local time)",
                f"highest at {p['max_elev_deg']:.0f} degrees"
                + (f" at {_hm(p['culminate_ts'], obs.zone)}" if p.get("culminate_ts") else ""),
            ]
            if p.get("set_ts"):
                parts.append(f"sets at {_hm(p['set_ts'], obs.zone)} local time")
            lines.append(", ".join(parts) + ".")
            fields.setdefault("next_pass_rise", p["rise_ts"].isoformat())
    except Exception as exc:  # one failing read leaves this sheet with what it has
        log.warning("NORAD %s: Cassandra figures incomplete: %s: %s", norad, type(exc).__name__, exc)
    if lines:
        lines.append(f"Tracking figures as of {ctx.now:%Y-%m-%d %H:%M} UTC.")
        fields["tracking_as_of"] = ctx.now.strftime("%Y-%m-%dT%H:%MZ")
    return lines, fields
