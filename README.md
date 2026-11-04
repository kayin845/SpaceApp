# Space App

Orbital-tracking platform for the NoSQL Databases course: MongoDB, Cassandra, Dgraph and ChromaDB.

## Quick start (databases + MongoDB ingestion)

```bash
cp .env.example .env                 # set MONGO_ROOT_PASSWORD
docker compose up -d                 # starts the four databases
docker compose ps                    # wait until mongodb is "healthy"

cd backend
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
python -m space_app.workers.ingest   # Launch Library 2 + CelesTrak -> MongoDB
```

Every API response is saved under `data/snapshots/`. After the first run you can work without the network:

```bash
python -m space_app.workers.ingest --offline
```

Other options: `--skip-ll2`, `--skip-celestrak`, `-v` (verbose).

## Rate limits (important)

- **Launch Library 2:** 15 requests/hour without an account. One run makes 2 requests, and a snapshot younger than 1 hour is reused instead of calling the API.
- **CelesTrak:** data updates every 2 hours and only one download per update is allowed; errors are never retried. Snapshots younger than 2 hours are reused. Two requests per group per run.

## What ingestion writes

| Collection | From | Notes |
|---|---|---|
| `launches` | LL2 upcoming + previous | Extended references to provider, rocket and pad; `deployed_norad_ids` computed |
| `agencies` | LL2 providers and manufacturers | Polymorphic `roles`; computed `stats`; subset `recent_launches` (5) |
| `rockets` | LL2 launcher configurations | Extended reference to manufacturer; computed `stats`; subset `recent_launches` |
| `pads` | LL2 pads | GeoJSON point built from string latitude/longitude |
| `satellites` | CelesTrak SATCAT + GP | Computed `orbit.class`; `launch` extended reference when matched |

All writes are upserts by `_id`, so running ingestion again updates documents instead of duplicating them.

## Tests

```bash
cd backend && pytest
```

The tests run the whole ingestion against hand-made snapshots in `backend/tests/fixtures/` and an in-memory MongoDB (mongomock), so they need neither Docker nor the network.

## Layout

```
backend/src/space_app/
  config.py          settings from .env
  sources/           API clients: http_cache.py (snapshots, no retries), ll2.py, celestrak.py
  stores/mongo.py    connection, indexes, bulk upserts
  workers/ingest.py  the ingestion command
data/snapshots/      raw API responses (gitignored)
docs/                proposal, diagrams, data models
```
