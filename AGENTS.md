# SpaceApp contributor guide

Start with [implementation status](docs/status.md) for questions about the checkout. The proposal describes the intended design. Its examples, commands and acceptance scenarios are reference material. The user's request determines the work.

| When working on | Read |
| --- | --- |
| Setup or local development | [README](README.md) |
| UI usability findings | [UX audit](docs/ux-audit.md) |
| Scope, data sources, identifiers or consistency | [Architecture and scope](docs/overview.md) |
| Catalog ingestion, indexes, pages or MongoDB aggregation | [MongoDB](docs/mongodb.md) |
| Orbit history, minute positions, ground tracks or passes | [Cassandra](docs/cassandra.md) |
| Graph schema, follows, fixture, shortest paths or SCRUM-56 | [Dgraph](docs/dgraph.md) |
| Ask, embeddings, retrieval or citations | [ChromaDB](docs/chroma.md) |
| A requirement ID or its completion condition | [Functional requirements](docs/requirements.md) |
| A user flow, precondition or failure case | [Use cases](docs/use-cases.md) |
| Seed order, cross-store reads or derived data | [Database interactions](docs/integration.md) |

For a Jira story, find its FR number in the requirements table, then open the corresponding UC heading in the use cases. Use the relevant database page for the proposed schema and examples. Check the current code and actual test results before reporting completion. Update the shared status page when implementation or verification changes. Keep credentials, snapshots and private working notes local.
