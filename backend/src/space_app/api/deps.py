"""Shared dependencies: the database handles and the signed-in demo user."""

from __future__ import annotations

import logging
import threading
import time
from functools import lru_cache

from fastapi import Depends, Request
from pymongo.database import Database

from ..config import Settings
from ..queries import catalog
from ..stores.mongo import get_db

USER_COOKIE = "demo_user"
log = logging.getLogger(__name__)

# A failed Cassandra connection is retried after this many seconds, so pages do not
# wait for the connect timeout on every request while Cassandra is down.
CASSANDRA_RETRY_SECONDS = 30
CASSANDRA_CONNECT_TIMEOUT = 3.0
_cassandra_lock = threading.Lock()
_cassandra_state: dict = {"session": None, "failed_at": None}


@lru_cache(maxsize=1)
def _database() -> Database:
    return get_db(Settings())


def get_database() -> Database:
    """A FastAPI dependency, so the handle can be swapped per app instance."""
    return _database()


def current_user(
    request: Request, db: Database = Depends(get_database)
) -> dict | None:
    """The demo user chosen from the sign-in menu, or None when anonymous."""
    username = request.cookies.get(USER_COOKIE)
    if not username:
        return None
    return catalog.get_user(db, username)


def get_cassandra():
    """The shared Cassandra session, or None when Cassandra is not reachable.

    Pages and endpoints that need tracking data show their "not available" message
    on None; the MongoDB catalog pages keep working.
    """
    state = _cassandra_state
    if state["session"] is not None:
        return state["session"]
    if state["failed_at"] and time.monotonic() - state["failed_at"] < CASSANDRA_RETRY_SECONDS:
        return None
    with _cassandra_lock:
        if state["session"] is not None:
            return state["session"]
        from ..stores import cassandra

        try:
            state["session"] = cassandra.get_session(
                Settings(), connect_timeout=CASSANDRA_CONNECT_TIMEOUT
            )
            state["failed_at"] = None
        except Exception as exc:  # NoHostAvailable, missing keyspace before the seed
            state["failed_at"] = time.monotonic()
            log.warning("Cassandra unavailable (%s: %s)", type(exc).__name__, str(exc)[:200])
            return None
    return state["session"]


def shutdown_cassandra() -> None:
    session = _cassandra_state["session"]
    _cassandra_state["session"] = None
    if session is not None:
        session.cluster.shutdown()
