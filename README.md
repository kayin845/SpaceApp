# Space App

Browse launches and satellites, explore catalog relationships and ask questions with citations. See the [implementation status](docs/status.md) for working features and gaps, and the [contributor guide](AGENTS.md) for requirements, use cases and database designs.

## Run locally

```bash
cp .env.example .env     # set passwords
docker compose up        # four databases, the seeder, and the API
```

Open **<http://127.0.0.1:8090>**

Compose runs the seeder once MongoDB and Dgraph are healthy and ChromaDB has started,
then starts the API. The seeder loads MongoDB, syncs Dgraph and indexes the catalog
text and fact sheets in ChromaDB. The first run fetches data from the source APIs and
downloads the embedding model into the `hf_models` volume. Later runs can reuse the snapshots.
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
docker compose up -d --wait mongodb dgraph-alpha cassandra chromadb
python -m venv .venv
source .venv/bin/activate       # PowerShell: .\.venv\Scripts\Activate.ps1
python -m pip install -e ./backend
python -m space_app.workers.seed --online
python -m uvicorn space_app.api.main:app --reload --port 8091
```

Run these commands from the repository root after creating `.env`. Open <http://127.0.0.1:8091>. Omit `--online` to replay a complete set of saved snapshots. For Ask, install the optional dependencies and index the catalog as described below.

## Architecture

Launch Library 2 and CelesTrak feed the MongoDB catalog. During seed, the Dgraph worker projects catalog records and relationships using the MongoDB IDs. Separate Chroma workers index descriptions and fact sheets. The FastAPI gateway serves JSON and Jinja2 pages, with HTMX for partial page updates. Cassandra participates in the health check. Orbital history and propagation are planned.

### Pages

| | |
| --- | --- |
| `/` | Counts, demo sign-in, next launches, the satellites you follow |
| `/launches`, `/launches/{id}` | List with provider and orbit filters; detail with deployed satellites |
| `/satellites`, `/satellites/{id}` | Search by name and constellation; detail with orbit figures and Follow |
| `/agencies/{id}` | Details, statistics, five most recent launches |
| `/pads` | Pads within a radius, on a map |
| `/overview` | Launches per provider, constellations, ingestion quality |
| `/graph`, `/graph/path` | Neighbours and shortest paths, as a list or a diagram (`?view=diagram`) |
| `/rockets/{id}/satellites` | Every satellite a rocket carried |
| `/ask` | Questions answered from the catalog with cited sources |
| `/docs` | Interactive API documentation |

### Client operations and their effect on each store

| Client operation | MongoDB | Dgraph | ChromaDB | Cassandra |
| --- | --- | --- | --- | --- |
| `python -m space_app.workers.seed` | create/update all collections, indexes, validators | upsert nodes, reconcile edges | upsert/delete changed chunks | not yet |
| Catalog pages and `GET /api/...` | read | — | — | — |
| Follow / Unfollow (`POST /satellites/{id}/follow`) | read the satellite | create/delete a `follows` edge | — | — |
| Home page, `GET /api/users/{username}/follows` | read the user | read `follows` | — | — |
| `/graph`, `/graph/path`, `/api/graph/*` | — | read | — | — |
| `/ask`, `POST /api/ask` | read cited records | — | read by similarity | — |
| `python -m space_app.workers.crud_demo` | create, read, update, delete a fixture | create, read, update, delete a node and edges | create, read, update, delete a chunk | not run |

Evidence commands (each writes a JSON file with `--out`, run from the repo root):

```bash
python -m space_app.workers.schema_evidence --out evidence/mongo_schema.json   # validators + unique keys
python -m space_app.workers.mongo_evidence  --out evidence/mongo_explain.json  # explain() + P1-P6 output
python -m space_app.workers.crud_demo       --out evidence/crud_demo.json      # four-store CRUD
```

## Orbital tracking

Satellite detail displays the latest available orbital summary from MongoDB. The proposed Cassandra tables cover element history, minute positions and observer passes. The corresponding writers, tracking queries and page panels are pending. See the [Cassandra design](docs/cassandra.md).

## Dgraph relationships

The regular seed applies the schema and syncs catalog entities, relationships and demo users. The graph explorer reads neighbours in both directions. The [Dgraph design](docs/dgraph.md) describes the intended model and sample queries.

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

## ChromaDB and the Ask assistant

| | |
| --- | --- |
| Available | `stores/chroma.py` — client, pinned model and two cosine collections |
| Available | `workers/index_sync.py` — incrementally embed and index catalog descriptions |
| Available | `workers/fact_sheets.py` — generate satellite and constellation sheets from MongoDB |
| Available | `queries/ask.py` — retrieve evidence and ask Ollama for a cited answer |
| Available | `/ask` page and `POST /api/ask` |
| Available | `workers/seed.py` → step 5 runs both indexing workers |
| Runtime | Ollama for answer generation |

`catalog_text` comes from `launches.mission.description` plus the agency and rocket
descriptions. The fact-sheet worker builds satellite and constellation text from MongoDB. Stored metadata connects retrieved evidence to catalog pages for citations.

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
catalog. The recorded ISS check also exercised real fact sheets. Broader calibration across those sheets remains open.

### Ask the catalog

The Compose image includes the `chroma` extra (CPU-only PyTorch), and the seeder
indexes ChromaDB, so Ask only needs an Ollama model. By default the Compose API
talks to Ollama running on your machine (`http://host.docker.internal:11434`):

```bash
ollama pull qwen2.5:1.5b
```

Or use the bundled Ollama container and point the API at it:

```bash
docker compose --profile ask up -d ollama
docker compose exec ollama ollama pull qwen2.5:1.5b
# in .env: OLLAMA_URL=http://ollama:11434, then: docker compose up -d api
```

Open `http://127.0.0.1:8090/ask` and ask about the objective of Artemis III. The
JSON endpoint is `POST /api/ask` with a `question` field. `OLLAMA_MODEL` selects
another installed model. When the API starts it loads the embedding model, opens
the Chroma collections and loads the Ollama model in the background, so the first
question meets the 10-second deadline; set `ASK_WARM_UP=0` to skip that. Ollama
keeps the model loaded for 30 minutes after each question.

The backend image is about 2.4 GB because of PyTorch. The verified demo used
`qwen2.5:1.5b`; allow extra RAM for both models and disk space for the downloads.
To run the API outside Docker, install the extra in a Python 3.12 environment
(`pip install -e "./backend[chroma]"`) and start `uvicorn space_app.api.main:app`.

Ask uses available catalog passages today. The ISS acceptance question requires
the real fact-sheet index for a direct answer.
