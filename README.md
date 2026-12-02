# Space App

Orbital-tracking app

## How run it

```bash
cp .env.example .env     # set passwords
docker compose up        # four databases, the seeder, and the API
```

Open **<http://127.0.0.1:8090>**

Compose runs the seeder once MongoDB and Dgraph are healthy, then starts the API.
The first run fetches data from the source APIs. Later runs can reuse the snapshots.
Online seeding also saves the two historical ISRO OneWeb launches alongside
the recent launch snapshots so an offline seed can reproduce the graph path.
It also needs access to Docker Hub and PyPI to pull images and build the backend.
The Compose backend runs Python 3.12 with pinned dependencies.

The four-store stack was tested with about 7.4 GiB of memory available to Docker.
The backend and four database images used about 3.1 GiB combined on that machine.
Allow extra disk space for build layers, snapshots, and database volumes.

Open <http://127.0.0.1:8090/api/health> to check all four database connections.
The endpoint returns HTTP 200 when all four respond and HTTP 503 with the name of
each unavailable store while a service is starting or unreachable.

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

Open **Graph** in the app and search for `Falcon 9 Block 5`. Select the rocket to
see its manufacturer and launches. Select **Explore connections** on a row to
focus on that entity, or open its catalog page for details.

The JSON endpoint `GET /api/graph/path` accepts `from_xid` and `to_xid` for two
distinct catalog entities. A connected response lists the nodes and directed
relationships in traversal order. A disconnected response has empty lists.

In **Graph**, choose **Find a shortest path**, search for two entity names, and
select a starting entity and destination before choosing **Find path**.

Sign in as a demo user on the home page, then open a satellite page to use
**Follow** or **Unfollow**. Catalog sync preserves existing follows.

### 3. ChromaDB  the Ask assistant

| | |
| --- | --- |
| Available | `stores/chroma.py` — client, pinned model and two cosine collections |
| Available | `workers/index_sync.py` — incrementally embed and index catalog descriptions |
| Available | `workers/fact_sheets.py` — generate satellite and constellation sheets from MongoDB |
| Available | `queries/ask.py` — retrieve evidence and ask Ollama for a cited answer |
| Available | `/ask` page and `POST /api/ask` |
| Modify | `workers/seed.py` → step 5 |
| Runtime | Ollama for answer generation |

`catalog_text` comes from `launches.mission.description` plus the agency and rocket
descriptions, all already ingested. `fact_sheets` needs prose written from numbers — pipeline
P5 in `stores/pipelines.py` already produces the per-constellation counts and averages for
exactly that. Keep `mongo_id` in every chunk's metadata: that is what turns an answer into a
link back to a catalog page.

From the repo root, install the Chroma worker dependencies in a Python 3.12
environment and start the Chroma service. Initialize the catalog collections
and download the pinned embedding model to the local Hugging Face cache.

```bash
python -m pip install -e "./backend[chroma]"
docker compose up -d chromadb
python -m space_app.stores.chroma
```

Add `--offline` on later runs to use the cached model. The client defaults to
`localhost:8000`. Override it with `CHROMA_HOST` and `CHROMA_PORT` as needed.

After ingesting the MongoDB catalog, run the catalog text worker. Replay source
snapshots with the updated ingestion code to populate rocket descriptions in
an existing MongoDB catalog.

```bash
python -m space_app.workers.index_sync --offline
```

Run one indexing worker per catalog. Its summary reports changed, unchanged and
deleted chunks.

Run the MongoDB fact-sheet worker after ingesting the tracked satellite catalog.

```bash
python -m space_app.workers.fact_sheets --offline
```

Use `--as-of YYYY-MM-DD` for a reproducible snapshot date during testing. The
worker omits current altitude, altitude trends and passes until Cassandra
supplies those figures.

Test Ask retrieval against the indexed data with the cached model.

```bash
python -m space_app.queries.retrieval --offline --entity-type rocket "Falcon 9 Block 5"
```

The command returns up to five distinct passages with distances and catalog IDs.
Use `--orbit`, `--provider` or `--launch-year` to restrict the search. A question
without qualifying passages returns the catalog-search message.

The default maximum cosine distance is `0.44`, calibrated on the saved launch
catalog. Retest it after loading real fact sheets.

### Ask the catalog

With the catalog indexed and the embedding model cached, start the optional
Compose service and pull the configured model. Run the API from the Python
environment that has the `chroma` extra installed.

```bash
docker compose --profile ask up -d ollama
docker compose exec ollama ollama pull qwen2.5:1.5b
python -m uvicorn space_app.api.main:app --host 127.0.0.1 --port 8091
```

The model pull shows progress in your terminal. Docker stores the model in the
`ollama_models` volume, which survives `docker compose down`.
The verified demo used `qwen2.5:1.5b` and CPU embeddings. Allow extra RAM for
both models, disk space for the model downloads and Hugging Face cache, and
about 8 GiB for the Ollama image used in the test.

Open `http://127.0.0.1:8091/ask` and ask about the objective of Artemis III. The
JSON endpoint is `POST /api/ask` with a `question` field. Use `OLLAMA_URL` if
Ollama is listening somewhere other than `http://localhost:11434`, or
`OLLAMA_MODEL` to select another locally installed model. For the demo, run a
question ahead of time to warm the Chroma connection and both models.

Ask uses available catalog passages today. The ISS acceptance question requires
the real fact-sheet index for a direct answer.

