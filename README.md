# Space App

Orbital-tracking app

## How run it

```bash
cp .env.example .env     # set passwords
docker compose up        # MongoDB, then the seeder, then the API
```

Open **<http://127.0.0.1:8090>**

Compose waits for the DBs to be healthy, runs the seeder once, and only then starts the API,
so the first page already has data. The first run fetches from the APIs and takes about a
minute; later runs reuse the snapshots.

```bash
docker compose logs -f seeder   # watch the ingestion summary
docker compose down             # stop; add -v to also drop the data
```

### Working on the code

Databases in Compose, app on your machine, so `--reload` picks up edits:

```bash
docker compose up -d mongodb

cd backend
python -m venv .venv && source .venv/bin/activate
pip install -e .

python -m space_app.workers.seed          # load the data
uvicorn space_app.api.main:app --reload   # http://127.0.0.1:8000
```


## Architecture

```
  Launch Library 2 ─┐
                    ├─► ingestion workers ─┬─► MongoDB       catalog of record
  CelesTrak ────────┘   (saves snapshots)  │                     launches, satellites, agencies,
                                           │                     rockets, pads, users
                                           │
                                           └─► Cassandra     one row per element set
                                                   ▲
                  propagation job   TODO ──────────┘             per-minute positions, passes
                  reads the tracked set from MongoDB
                  and the latest elements from Cassandra

                  graph and index sync  TODO ──┬─► Dgraph       follows, neighbourhoods,
                  rebuilt from MongoDB         │                    shortest paths
                  and Cassandra                └─► ChromaDB     catalog_text, fact_sheets
                                                                  for the Ask assistant

  browser ◄── API gateway         the only component that reads the databases.
  Jinja2       FastAPI             Reads MongoDB today; the other three plug in beside it.
  + HTMX
```



### Pages

| | |
| --- | --- |
| `/` | Counts, demo sign-in, next launches |
| `/launches`, `/launches/{id}` | List with provider and orbit filters; detail with deployed satellites |
| `/satellites`, `/satellites/{id}` | Search by name and constellation; detail with orbit figures |
| `/agencies/{id}` | Details, statistics, five most recent launches |
| `/pads` | Pads within a radius, on a map |
| `/overview` | Launches per provider, constellations, ingestion quality |
| `/docs` | Interactive API documentation |

The ground track, altitude history and graph explorer render a "not wired up yet" note instead
of placeholder data — they need Cassandra and Dgraph.

## Important files

```
docker-compose.yml                  databases + seeder + api
.env.example                        copy to .env; passwords and tracked CelesTrak groups

backend/src/space_app/
  config.py                         settings, read from .env
  sources/http_cache.py             the only code that calls an external API
  sources/ll2.py, celestrak.py      map API records to documents
  stores/mongo.py                   connection, the 21 indexes, bulk upserts
  stores/pipelines.py               the six aggregation pipelines
  queries/catalog.py                every catalog read, one function per page
  queries/cli.py                    the same queries from the terminal
  workers/ingest.py                 the ingestion run
  workers/seed.py                   rebuild everything from the snapshots
  api/main.py                       the gateway: pages, JSON, error handling
  api/pages.py, json_api.py         the routes
  api/templates/                    Jinja2 pages (files starting with _ are HTMX fragments)
  api/static/                       stylesheet, Leaflet map, Chart.js chart

backend/Dockerfile                  image shared by the API and the workers
data/snapshots/                     raw API responses (gitignored)
```


### 1. Cassandra  orbital time series

| | |
| --- | --- |
| Create | `stores/cassandra.py` — session, keyspace, the four tables |
| Create | `workers/propagate.py` — SGP4 from the latest elements, writes positions and passes |
| Create | `queries/tracking.py` — ground track, current position, element history, passes |
| Modify | `workers/ingest.py` → `ingest_celestrak`, insert a row per element set |
| Modify | `workers/seed.py` → step 4, replace the placeholder |
| Modify | `api/pages.py` and `templates/satellite.html`, fill the two pending panels |
| Add deps | `cassandra-driver`, `sgp4` |

A good part is already done: `celestrak.map_elements` parses 8 of the 14 `satellite_orbits`
columns, `mean_altitude_km` included, and today only summarises them on the satellite
document. Extend it with the 6 the SGP4 propagator needs — `mean_anomaly`, `bstar`,
`mean_motion_dot`, `mean_motion_ddot`, the raw `omm` record and `fetched_at` — then write the
row to Cassandra instead of discarding it.

### 2. Dgraph  relationships


| Create | `stores/dgraph.py` — client and the schema  |
| Create | `workers/graph_sync.py` — upsert nodes and edges from MongoDB, keyed by `xid` |
| Create | `queries/graph.py` — neighbourhood, shortest path, satellites carried by a rocket |
| Create | `templates/graph.html` and a Cytoscape.js file in `static/` |
| Run on demand | `workers/graph_fixture.py` — load the illustrative graph into a test instance |
| Modify | `templates/satellite.html`, add the follow button |

Every edge already exists in MongoDB: `launches.provider` gives `conducts`, `launches.rocket`
gives `uses_rocket`, `launches.deployed_norad_ids` gives `deploys`, `satellites.constellation`
gives `member_of`. The sync job reads documents and writes edges; it invents nothing. Set each
node's `xid` to the MongoDB `_id`.

Run the proposal fixture against a disposable Dgraph instance and pass its gRPC address.

```bash
python -m space_app.workers.graph_fixture --uri dgraph://127.0.0.1:19080
```

The fixture has seven nodes and seven edges. Rerunning it reuses the fixture IDs.

### 3. ChromaDB  the Ask assistant

| | |
| --- | --- |
| Create | `stores/chroma.py` — client and the three collections|
| Create | `workers/index_sync.py` — chunk descriptions, generate fact sheets, embed |
| Create | `queries/ask.py` — similarity search, prompt the model, answers with citations |
| Create | an `/ask` route and template |
| Modify | `workers/seed.py` → step 5 |
| Add deps | `chromadb`, an embedding model, Ollama for the answer |

`catalog_text` comes from `launches.mission.description` plus the agency and rocket
descriptions, all already ingested. `fact_sheets` needs prose written from numbers — pipeline
P5 in `stores/pipelines.py` already produces the per-constellation counts and averages for
exactly that. Keep `mongo_id` in every chunk's metadata: that is what turns an answer into a
link back to a catalog page.

