# SpaceApp setup guide (Fedora, Docker Engine)

This guide takes you from an empty machine to a working SpaceApp with all four databases, live satellite tracking and the Ask assistant. It is written for Fedora 44 with Docker Engine (`docker-ce`), and works the same on other Linux distributions with Docker Engine.

Run every command from the project folder (the one with `docker-compose.yml`) unless a step says otherwise.

| | |
| --- | --- |
| Memory | 8 GB RAM or more. The whole stack, including the local language model, uses about 4–5 GB. |
| Disk | About 15 GB free for images, the embedding model, the language model and database volumes. |
| Network | Needed for the first build and the first seed (Docker Hub, PyPI, Launch Library 2, CelesTrak, Hugging Face). Later runs can work from saved snapshots. |
| Time | First build: several minutes. First seed: a few minutes for the catalog, plus the propagation step (watch its progress in the log). |

## 1. Install Docker Engine

Skip this section if `docker version` already shows a `Server` section with `Docker Engine`.

```bash
sudo dnf -y install dnf-plugins-core
sudo dnf config-manager addrepo --from-repofile=https://download.docker.com/linux/fedora/docker-ce.repo
sudo dnf -y install docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker "$USER"     # run docker without sudo
```

Log out and back in (or reboot) so the group change applies, then check:

```bash
docker version --format '{{.Server.Version}}'   # prints a version, no permission error
docker compose version
```

Docker Engine runs containers directly on your machine. There is no VM and no resource limit to configure: containers can use all your CPU cores and memory.

## 2. Get the code

Unzip the project into a **new, empty folder**. Do not unzip over an older copy: leftover files from earlier versions caused the old "Not yet" seed summary.

```bash
mkdir -p ~/projects && cd ~/projects
unzip ~/Downloads/SpaceApp-cassandra.zip      # creates ./SpaceApp
cd SpaceApp
grep -n '"cassandra"' backend/src/space_app/workers/seed.py
```

The last command must print `"cassandra": cassandra_summary,`. If it prints `"Not yet"`, you are in an old copy.

If you work from Git instead, clone the repository and check out the branch with these changes.

## 3. Create `.env`

```bash
cp .env.example .env
nano .env        # or any editor
```

Set at least:

```
MONGO_ROOT_PASSWORD=pick-a-password
```

This is the password of the local MongoDB admin user. It is only used between the project's containers and your own `mongosh` sessions; MongoDB listens only on `127.0.0.1`.

Optional settings (leave them commented to use the defaults):

| Setting | Default | What it does |
| --- | --- | --- |
| `CELESTRAK_GROUPS` | `stations,gps-ops,weather,resource,oneweb` | Satellite groups to track. OneWeb is 651 of the 943 satellites; removing it makes propagation about three times smaller but drops the OneWeb constellation from the catalog. Check with your team first. |
| `PROPAGATE_WORKERS` | CPU cores − 1, at most 4 | Processes computing orbits and passes. |
| `CASSANDRA_WRITE_CONCURRENCY` | 64 | Batches in flight to Cassandra at once. |
| `SCHEDULER_INTERVAL_MINUTES` | 60 | Minutes between scheduler cycles. |
| `SCHEDULER_FIRST_DELAY_MINUTES` | 60 | Minutes the scheduler waits after start-up before its first cycle. |
| `FACT_SHEETS_EVERY_CYCLES` | 6 | Rebuild the Ask fact sheets every N scheduler cycles (0 = never). |
| `OLLAMA_URL` | the Ollama on your machine | Set to `http://ollama:11434` if you use the bundled Ollama container (section 7). |

## 4. Start from a clean state

**First install:** skip to section 5.

**You ran an earlier version before:** remove the old containers and the old backend image so nothing stale is reused:

```bash
docker compose down
docker image rm space-app-backend 2>/dev/null
docker builder prune -f
```

That keeps your data. The new seed migrates Cassandra on its own: it creates the three tables and drops old ones (`current_pos_by_satellite`, `current_orbital_by_satellite`, …), copying old element sets first.

For a completely fresh start, delete the data volumes too:

```bash
docker compose down -v
```

This deletes all four databases, the downloaded embedding model and any Ollama models, so the next seed and the Ask set-up download them again.

## 5. Build and start everything

```bash
docker compose build --no-cache
docker compose up -d
docker compose logs -f seeder
```

Compose starts the four databases first. Cassandra is the slowest: it usually needs 40–90 seconds before it accepts connections, and the seeder waits for it. Then the seeder runs these steps, which you can follow in the log:

| Step | Log lines to look for |
| --- | --- |
| Cassandra tables | `cassandra schema ensured: keyspace space_app, 3 tables` |
| Catalog ingestion | Launch Library 2 and CelesTrak downloads, then `cassandra: N element sets written to orbital_elements_by_satellite_month, 0 satellites failed` (N ≈ 940) |
| Propagation | `propagating 943 satellites, 2881 minutes each (…), 4 worker process(es)`, then `100/942 satellites, … s` every 100 satellites, then `propagation finished in … s` |
| Graph | Dgraph schema and sync counts |
| ChromaDB | Catalog chunks and fact sheets indexed (the first run downloads the embedding model) |
| Summary | A JSON summary; its `"cassandra"` entry lists `tables`, `element_sets`, `positions_written`, `passes_written` and `skipped` |

The seeder exits when it is done; that is expected (`docker compose ps` shows it as `Exited (0)`). The API and the scheduler start after it.

One satellite is usually skipped with `no element set in Cassandra, skipped` (for example NORAD 25994, TERRA). CelesTrak lists it in its group but publishes no orbit for it, so there is nothing to propagate. The summary shows `"skipped": 1`.

## 6. Check that it works

**Health:**

```bash
curl -s http://127.0.0.1:8090/api/health
```

All four stores should report `ok`.

**Cassandra data:**

```bash
docker compose exec cassandra cqlsh -k space_app -e "DESCRIBE TABLES"
docker compose exec cassandra cqlsh -k space_app -e \
  "SELECT ts, lat_deg, lon_deg, alt_km FROM positions_by_satellite_day WHERE norad_id=25544 AND day='$(date -u +%F)' LIMIT 3;"
```

The first command lists `orbital_elements_by_satellite_month`, `positions_by_satellite_day` and `observations_by_observer_day`. The second returns ISS positions for today.

**Web app:** open <http://127.0.0.1:8090> and check:

| Check | Requirement |
| --- | --- |
| Sign in as a demo user (Ana Rivera, Ben Osei or Mei Tanaka); the header shows the name | FR-21 |
| Launches: list, provider and orbit filters, a launch page | FR-08 – FR-11 |
| Satellites: search "ISS", open **ISS (ZARYA)** (<http://127.0.0.1:8090/satellites/sat_25544>) | FR-12, FR-14 |
| On the ISS page: latitude, longitude, altitude and speed; wait a minute and they change | FR-18 |
| On the ISS page: the ground track map, solid for the last 24 h and dashed for the next 24 h | FR-19 |
| On the ISS page: the altitude chart (one point after a fresh seed, with "History builds up as data is collected") | FR-20 |
| Click **Follow** on the ISS page, go home: the ISS is listed, with its passes over Guadalajara in local time | FR-22, FR-23, FR-25 |
| Graph: neighbours of Falcon 9 Block 5; path from ISRO to OneWeb | FR-27, FR-28, FR-30 |
| Pads near Cape Canaveral | FR-16 |

**Terminal queries** (the same data the pages use):

```bash
docker compose run --rm seeder python -m space_app.queries.cli position 25544
docker compose run --rm seeder python -m space_app.queries.cli passes --observer observer_gdl
```

## 7. Set up Ask (Ollama)

Ask needs a local language model served by Ollama. The bundled container is the simplest option on Fedora.

```bash
docker compose --profile ask up -d ollama
docker compose exec ollama ollama pull qwen2.5:1.5b     # about 1 GB, once
```

Point the API at it: in `.env`, set

```
OLLAMA_URL=http://ollama:11434
```

and recreate the API so it reads the new value and warms up the model:

```bash
docker compose up -d --force-recreate api
```

Wait about 30 seconds (the API loads the embedding model and the language model in the background), then test:

```bash
curl -s -X POST http://127.0.0.1:8090/api/ask -H 'Content-Type: application/json' \
  -d '{"question":"What is the ISS?"}'
```

The answer should include a link to the ISS page. Also try "When is the next pass of the ISS?" (answered from the fact sheets, which include the Cassandra figures) and an unrelated question such as a recipe (FR-35: it should say it has no information).

From now on, start the stack with the profile so Ollama starts too:

```bash
docker compose --profile ask up -d
```

**Ollama installed on Fedora instead of in Docker:** install it (`curl -fsSL https://ollama.com/install.sh | sh`), pull the model, and make it listen beyond `127.0.0.1` so containers can reach it: `sudo systemctl edit ollama`, add `[Service]` and `Environment="OLLAMA_HOST=0.0.0.0"`, then `sudo systemctl restart ollama`. Leave `OLLAMA_URL` unset in `.env`. If Fedora's firewall blocks the connection, use the container instead.

## 8. Everyday use

```bash
docker compose --profile ask up -d     # start (no rebuild, no new seed if the seeder already ran)
docker compose stop                    # stop before shutting down your computer
docker compose logs -f scheduler       # hourly cycles
```

- **The scheduler keeps tracking current.** It waits an hour after start-up, then every hour downloads new CelesTrak element sets (at most once every 2 hours) and writes the missing minutes of the next 24 hours. Satellites with a new element set get their whole next 24 hours recomputed. Every 6 cycles it rebuilds the Ask fact sheets. The altitude chart gains a point each time CelesTrak publishes a new element set.
- **Positions exist 24 hours ahead.** If the stack is stopped for more than a day, positions show "Position not available" until the scheduler's next cycle. To refresh immediately: `docker compose run --rm scheduler python -m space_app.workers.scheduler --once`.
- **Use `docker compose stop` before shutting down.** Cassandra then has time to save its memory to disk and starts faster next time.
- **Re-running the seed** is safe at any time: `docker compose run --rm seeder`. Add `--drop` to its command for a full reset of the data (keeps the downloaded models): `docker compose run --rm seeder python -m space_app.workers.seed --online --drop`.

## 9. Working on the code

Run the databases in Docker and the app on your machine, so code edits reload automatically:

```bash
docker compose up -d --wait mongodb dgraph-alpha cassandra chromadb
docker compose stop api scheduler           # avoid two apps writing at once
sudo dnf -y install python3.12              # the Compose image uses 3.12; newer Pythons may lack driver wheels
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e "./backend[chroma]"
python -m space_app.workers.seed --online
python -m uvicorn space_app.api.main:app --reload --port 8091
```

Open <http://127.0.0.1:8091>. The local app reads `.env` and defaults to `localhost` for every database. For Ask from the local app, `OLLAMA_URL` must be `http://localhost:11434` (the name `ollama` only exists inside Docker).

Keep track of which app you are using: the Compose API is on port **8090**, your local one on **8091**.

## 10. Evidence for the report

After a seed, record the Cassandra checks (table definitions, today's 1,440 minutes, current position, history, passes):

```bash
docker compose run --rm -v "$PWD/backend/evidence:/out" seeder \
  python -m space_app.workers.cassandra_evidence --out /out/cassandra.json
```

Time the propagation on its own:

```bash
time docker compose run --rm seeder python -m space_app.workers.propagate --limit 100
```

## 11. Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Seed summary says `"cassandra": "Not yet"` | An old backend image or an old copy of the project. Check section 2's `grep`, then section 4's clean-up and rebuild. |
| Seeder exits with `Cassandra is not reachable at cassandra:9042` | Cassandra had not started yet, or ran out of memory. `docker compose logs cassandra`, then `docker compose up -d seeder` to retry. |
| `permission denied … docker.sock` | Your user is not in the `docker` group yet: section 1, then log out and in. |
| Port already in use (8090, 27017, 9042, …) | Another service or an older stack uses it: `sudo ss -ltnp \| grep 8090`. Stop it, or change the port on the left side of `127.0.0.1:8090:8000` in `docker-compose.yml`. |
| ISS page: "Position not available" | No position for the current minute: the stack was stopped more than a day, or the seed's propagation failed. Run one scheduler cycle (section 8) and check its log. |
| ISS page: "Tracking data is temporarily unavailable" | The API cannot reach Cassandra. `docker compose ps cassandra`; the API retries every 30 seconds. |
| Home page: no passes | Follow a satellite first. If it says none passes in the next 24 hours, try the ISS or CSS, which pass over Guadalajara several times a day. |
| Ask: HTTP 504 "took too long" | The 10-second limit ran out: usually the language model was not loaded yet, or the CPU is busy (a scheduler cycle or the seed). Recreate the API after Ollama is up (section 7), wait 30 s, try again. If it persists, use `qwen2.5:0.5b` (`ollama pull`, then `OLLAMA_MODEL=qwen2.5:0.5b`). |
| Ask: HTTP 503 "unavailable" | The API cannot reach Ollama (wrong `OLLAMA_URL`, Ollama not started) or ChromaDB. Check `curl -s localhost:11434/api/tags` and `docker compose ps chromadb`. |
| Cassandra log shows "Batch … is of size …, exceeding specified threshold" | Harmless warning about batch size. To silence it, lower `POSITION_BATCH_ROWS` in `backend/src/space_app/stores/cassandra.py` to 25. |
| Seed or scheduler slow | Watch `docker stats` during propagation. Raise `PROPAGATE_WORKERS` if CPU cores are idle; if Cassandra is near 100% of a core and the workers are waiting, lower it. |
| MongoDB password changed in `.env` but MongoDB rejects it | MongoDB creates the admin user only on the first start with an empty volume. Either keep the old password or reset with `docker compose down -v` (deletes all data). |
