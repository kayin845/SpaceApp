"""Settings"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(REPO_ROOT / ".env")


def _default_mongo_uri() -> str:
    user = quote_plus(os.environ.get("MONGO_ROOT_USER", "root"))
    password = quote_plus(os.environ.get("MONGO_ROOT_PASSWORD", "change-me"))
    host = os.environ.get("MONGO_HOST", "localhost")
    port = os.environ.get("MONGO_PORT", "27017")
    return f"mongodb://{user}:{password}@{host}:{port}/?authSource=admin"

def _default_dgraph_uri() -> str:
    user = quote_plus(os.environ.get("DGRAPH_ROOT_USER", "root"))
    password = quote_plus(os.environ.get("DGRAPH_ROOT_PASSWORD", "change-me"))
    host = os.environ.get("DGRAPH_HOST", "localhost")
    port = os.environ.get("DGRAPH_PORT", "9080")
    return f"dgraph://{host}:{port}"

@dataclass
class Settings:
    # Mongo
    mongo_uri: str = field(
        default_factory=lambda: os.environ.get("MONGO_URI") or _default_mongo_uri()
    )
    mongo_db: str = field(
        default_factory=lambda: os.environ.get("MONGO_DB", "space_app")
    )

    # Cassandra (docs/cassandra.md)
    cassandra_host: str = field(default_factory=lambda: os.environ.get("CASSANDRA_HOST", "localhost"))
    cassandra_port: int = field(default_factory=lambda: int(os.environ.get("CASSANDRA_PORT", "9042")))
    cassandra_keyspace: str = field(
        default_factory=lambda: os.environ.get("CASSANDRA_KEYSPACE", "space_app")
    )
    cassandra_connect_timeout: float = field(
        default_factory=lambda: float(os.environ.get("CASSANDRA_CONNECT_TIMEOUT", "10"))
    )
    # rows written per round trip; lower it if a 1 GB-heap node starts timing out
    cassandra_write_concurrency: int = field(
        default_factory=lambda: int(os.environ.get("CASSANDRA_WRITE_CONCURRENCY", "64"))
    )
    # Processes computing SGP4 positions and passes (1 = in the main process)
    propagate_workers: int = field(
        # an empty value (as Compose passes when unset) means the default
        default_factory=lambda: int(
            os.environ.get("PROPAGATE_WORKERS") or min(4, max(1, (os.cpu_count() or 2) - 1))
        )
    )
    # Scheduler: wait before the first cycle (the seed has just propagated), and
    # rebuild the Chroma fact sheets every N cycles (0 = never)
    scheduler_interval_minutes: float = field(
        default_factory=lambda: float(os.environ.get("SCHEDULER_INTERVAL_MINUTES", "60"))
    )
    scheduler_first_delay_minutes: float = field(
        default_factory=lambda: float(
            os.environ.get("SCHEDULER_FIRST_DELAY_MINUTES",
                           os.environ.get("SCHEDULER_INTERVAL_MINUTES", "60"))
        )
    )
    fact_sheets_every_cycles: int = field(
        default_factory=lambda: int(os.environ.get("FACT_SHEETS_EVERY_CYCLES", "6"))
    )

    # Propagation (UC-17) and passes (UC-24)
    track_hours_back: int = field(
        default_factory=lambda: int(os.environ.get("TRACK_HOURS_BACK", "24"))
    )
    track_hours_ahead: int = field(
        default_factory=lambda: int(os.environ.get("TRACK_HOURS_AHEAD", "24"))
    )
    min_elevation_deg: float = field(
        default_factory=lambda: float(os.environ.get("MIN_ELEVATION_DEG", "10"))
    )
    # Fallback observer, used only when no MongoDB user has an observer_id.
    # Normally propagation reads users.observer_id + users.settings.observer.
    observer_id: str = field(
        default_factory=lambda: os.environ.get("OBSERVER_ID", "observer_gdl")
    )
    observer_name: str = field(
        default_factory=lambda: os.environ.get("OBSERVER_NAME", "Guadalajara, MX")
    )
    observer_lat: float = field(
        default_factory=lambda: float(os.environ.get("OBSERVER_LAT", "20.6597"))
    )
    observer_lon: float = field(
        default_factory=lambda: float(os.environ.get("OBSERVER_LON", "-103.3496"))
    )
    observer_alt_m: float = field(
        default_factory=lambda: float(os.environ.get("OBSERVER_ALT_M", "1566"))
    )
    # Pass times are shown in the observer's local time (users.settings.observer.timezone)
    observer_tz: str = field(
        default_factory=lambda: os.environ.get("OBSERVER_TZ", "America/Mexico_City")
    )
    # Months of element-set history read for the altitude chart (FR-20)
    elements_history_months: int = field(
        default_factory=lambda: int(os.environ.get("ELEMENTS_HISTORY_MONTHS", "24"))
    )

    # Dgraph
    dgraph_uri: str = field(
        default_factory=lambda: os.environ.get("DGRAPH_URI") or _default_dgraph_uri()
    )

    chroma_host: str = field(default_factory=lambda: os.environ.get("CHROMA_HOST", "localhost"))
    chroma_port: int = field(default_factory=lambda: int(os.environ.get("CHROMA_PORT", "8000")))
    ollama_url: str = field(
        default_factory=lambda: os.environ.get("OLLAMA_URL", "http://localhost:11434")
    )
    ollama_model: str = field(
        default_factory=lambda: os.environ.get("OLLAMA_MODEL", "qwen2.5:1.5b")
    )

    # Launch Library 2
    ll2_base: str = field(
        default_factory=lambda: os.environ.get(
            "LL2_BASE", "https://ll.thespacedevs.com/2.3.0"
        )
    )
    ll2_limit: int = field(
        default_factory=lambda: int(os.environ.get("LL2_LIMIT", "100"))
    )
    ll2_cache_seconds: int = 3600

    # CelesTrak
    celestrak_base: str = field(
        default_factory=lambda: os.environ.get(
            "CELESTRAK_BASE", "https://celestrak.org"
        )
    )
    celestrak_groups: list[str] = field(
        default_factory=lambda: [
            g.strip()
            for g in os.environ.get(
                "CELESTRAK_GROUPS", "stations,gps-ops,weather,resource,oneweb"
            ).split(",")
            if g.strip()
        ]
    )
    celestrak_cache_seconds: int = 2 * 3600

    snapshot_dir: Path = field(
        default_factory=lambda: Path(
            os.environ.get("SNAPSHOT_DIR", REPO_ROOT / "data" / "snapshots")
        )
    )
    user_agent: str = "space-app"
