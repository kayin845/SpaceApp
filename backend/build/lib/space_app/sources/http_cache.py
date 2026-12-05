"""The only place that talks to external APIs.

Every response is saved to data/snapshots/<source>/<name>.json. A fresh enough snapshot is reused
"""

from __future__ import annotations

import json
import logging
import time
from pathlib import Path

import requests

log = logging.getLogger(__name__)


class SourceError(RuntimeError):
    """An external source could not provide data."""


def fetch_json(
    url: str, cache_file: Path, max_age_s: int, offline: bool, user_agent: str
):
    if offline:
        if not cache_file.exists():
            raise SourceError(f"offline mode: no snapshot at {cache_file}")
        log.info("offline: reading %s", cache_file)
        return _read(cache_file)

    if cache_file.exists() and time.time() - cache_file.stat().st_mtime < max_age_s:
        log.info("snapshot still fresh, not calling the API: %s", cache_file.name)
        return _read(cache_file)

    log.info("GET %s", url)
    try:
        resp = requests.get(
            url,
            headers={"User-Agent": user_agent, "Accept": "application/json"},
            timeout=60,
        )
    except requests.RequestException as exc:
        return _fallback(cache_file, f"GET {url} failed: {exc}")

    if resp.status_code != 200:
        hint = (
            " (Launch Library 2 free tier allows 15 requests/hour)"
            if resp.status_code == 429
            else ""
        )
        return _fallback(
            cache_file,
            f"GET {url} returned HTTP {resp.status_code}{hint}; not retrying",
        )

    try:
        data = resp.json()
    except ValueError:
        return _fallback(
            cache_file, f"GET {url} did not return JSON: {resp.text[:200]!r}"
        )

    cache_file.parent.mkdir(parents=True, exist_ok=True)
    tmp = cache_file.with_suffix(".tmp")
    tmp.write_text(resp.text, encoding="utf-8")
    tmp.replace(cache_file)
    return data


def _read(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def _fallback(cache_file: Path, message: str):
    if cache_file.exists():
        log.warning("%s; using the older snapshot %s", message, cache_file)
        return _read(cache_file)
    raise SourceError(message)
