"""Shared dependencies: the database handle and the signed-in demo user."""

from __future__ import annotations

from functools import lru_cache

from fastapi import Depends, Request
from pymongo.database import Database

from ..config import Settings
from ..queries import catalog
from ..stores.mongo import get_db

USER_COOKIE = "demo_user"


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
