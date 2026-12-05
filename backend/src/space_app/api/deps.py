"""Shared FastAPI dependencies."""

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

# retry Cassandra after this many seconds instead of waiting on every request
CASSANDRA_RETRY_SECONDS = 30
CASSANDRA_CONNECT_TIMEOUT = 3.0
_cassandra_lock = threading.Lock()
_cassandra_state: dict = {"session": None, "failed_at": None}


@lru_cache(maxsize=1)
def _database() -> Database:
    return get_db(Settings())


def get_database() -> Database:
    return _database()


def current_user(
    request: Request, db: Database = Depends(get_database)
) -> dict | None:
    """The demo user picked in the sign-in menu, or None."""
    username = request.cookies.get(USER_COOKIE)
    if not username:
        return None
    return catalog.get_user(db, username)


def get_cassandra():
    """Shared Cassandra session, or None if it can't connect."""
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
        except Exception as exc:
            state["failed_at"] = time.monotonic()
            log.warning("Cassandra unavailable (%s: %s)", type(exc).__name__, str(exc)[:200])
            return None
    return state["session"]


def shutdown_cassandra() -> None:
    session = _cassandra_state["session"]
    _cassandra_state["session"] = None
    if session is not None:
        session.cluster.shutdown()
