# SpaceApp implementation status

Reviewed December 2, 2026 against [main at bf6242f](https://github.com/kayin845/SpaceApp/tree/bf6242fec720edcf94d12d6ac60eb6ecb87be6ee). Use this page to plan work, the [README](../README.md) to run the app, and the [requirements](requirements.md) and [use cases](use-cases.md) to find proposal acceptance criteria.

| Area | Available on main | Open work |
| --- | --- | --- |
| Startup | Compose starts MongoDB, Cassandra, Dgraph and ChromaDB. The [seeder](../backend/src/space_app/workers/seed.py) ingests MongoDB, then applies the Dgraph schema and syncs the graph. The [health endpoint](../backend/src/space_app/api/json_api.py) checks all four stores. | Independent fresh-checkout verification for SCRUM-47. The regular seed has no Cassandra or Chroma data-loading step. |
| Catalog | Launch Library 2 and CelesTrak supply launch and satellite records. The [catalog queries](../backend/src/space_app/queries/catalog.py) support provider and orbit filters, satellite search, agency statistics and nearby pads. | Constellation-only search works through the API, but submitting a blank name from the satellite page produces a minimum-length error. MongoDB collection validation is pending. |
| Tracking | Satellite detail shows the latest available orbital summary from MongoDB. | Cassandra element history, propagation, minute positions, altitude history, ground tracks and observer passes. See the [table designs](cassandra.md). |
| Graph | [Catalog sync](../backend/src/space_app/workers/graph_sync.py), direct neighbours, shortest paths, rocket deployments and per-user satellite follow/unfollow are implemented. The UI shows grouped connections and an ordered path. | Followed satellites on Home (SCRUM-35) and a clickable graph diagram (SCRUM-41). |
| Ask | Separate workers index [catalog descriptions](../backend/src/space_app/workers/index_sync.py) and [fact sheets](../backend/src/space_app/workers/fact_sheets.py). Ask retrieves passages and uses Ollama to produce answers with catalog links. | Requires the optional Chroma dependencies, embedding model, populated index and Ollama model. Cassandra-derived altitude and pass data are pending for SCRUM-43. |

## Recorded checks

- **Catalog, December 2.** The tested MongoDB snapshot contained 202 launches with names, dates and statuses. All provider, rocket and pad references resolved. All 941 satellites had NORAD numbers, names, owners and match status. The 78 matched satellites referenced existing launches and 863 were unmatched. These counts depend on the source snapshots.
- **Catalog flows, December 2.** Checks covered upcoming launches, provider and orbit filters, launch details with deployed satellites, agency details, nearby pads, demo sign-in, ISS search and the OneWeb API filter. The [UX audit](ux-audit.md) includes the constellation-only browser failure and steps to reproduce other UI issues.
- **Graph.** Historical OneWeb launch imports supplied a three-hop ISRO-to-OneWeb path in both HTML and JSON. Each mission matched 36 satellites in the tested seed. Repeating the seed preserved document and edge counts. [Historical launch change](https://github.com/kayin845/SpaceApp/pull/13)
- **Ask.** A prepared local index returned an ISS answer with a working satellite citation. Same-date replay left the fact sheets unchanged. An unrelated recipe question produced the no-information response. [Fact-sheet change](https://github.com/kayin845/SpaceApp/pull/6)
- **Startup.** An isolated Compose run exercised all four health checks and persistence. A separate online run from an existing checkout reached the home page after seeding. The remaining peer check starts from a new clone. [SCRUM-47](https://nosql-db.atlassian.net/browse/SCRUM-47)
