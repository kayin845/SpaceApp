# Space App

> November 7 proposal. See [implementation status](status.md) for progress in the checkout.

Team: Victor Emiliano, Joshua David, and Oswaldo

Course: NoSQL Database

Date: November 7, 2026.

# 1. Project Overview

Space App is an orbital-tracking community platform. It lets space enthusiasts follow current data on satellites and launches, explore how agencies, rockets, launches and constellations are connected, and ask questions about any mission in plain language.

# 2. Project Scope

## 2.1 Final goal

By the end of the term we will deliver a working, demo-able web application in which a user can:

Browse a catalog of upcoming and past launches, rockets, launch pads, agencies and tracked satellites, ingested from public APIs.

Inspect a satellite over time: its ground track for the last and next 24 hours and how its orbital elements have changed since we started collecting them.

Follow satellites and see their upcoming passes over a demo observer location.

Explore the space ecosystem as a graph, for example every satellite carried by a given rocket, or the shortest chain of relationships connecting an agency to a constellation.

Ask questions in natural language and get answers that link back to the catalog pages they used.

## 2.2 Features in the November 7 proposal

| Feature | What the user sees | Database exercised |
| --- | --- | --- |
| Catalog | Filterable lists and detail pages for launches, rockets, agencies, pads and satellites | MongoDB |
| Object detail | Ground track （last 24 h and next 24 h） and an element-history chart, e.g. altitude and inclination over time | Cassandra |
| My passes | Upcoming passes of followed satellites over one fixed observer location | Cassandra and Dgraph |
| Graph explorer | Neighbourhood of any entity; shortest path between two entities | Dgraph |
| Ask | Question box with cited answers | ChromaDB, fed by MongoDB and Cassandra through fact sheets |

# 3. Data Sources

| Source | What we take from it | Role in the app |
| --- | --- | --- |
| The Space Devs Launch Library 2 API<br>(thespacedevs.com) | Launches (upcoming and past), mission descriptions and target orbits, rocket configurations, launch service providers and agencies, pads, programs, astronauts | Primary catalog of launches and organizations; main source of text for ChromaDB |
| CelesTrak SATCAT<br>(celestrak.org) | NORAD catalog number, international designator, name, owner/country, launch date, operational status, object type, orbit summary | Satellite records in MongoDB; links satellites to launches through the international designator |
| CelesTrak GP orbital elements<br>(celestrak.org) | Current orbital elements (OMM JSON or TLE) for the selected groups | Input to propagation; every fetch is stored as a snapshot in Cassandra; group lists also define constellation membership |
| Derived by our pipeline | Positions, passes, graph edges, fact sheets, embeddings | Generated from the three sources above, never ingested |

# 4. System Architecture

Batch workers pull from the external sources and write to MongoDB and Cassandra. A sync job derives the Dgraph graph and the ChromaDB index from those two stores. A single API gateway is the only component that reads from the databases, and the web UI talks only to the gateway.  ![Proposal figure 1](figures/image1.png)

Figure 1. Space App architecture.

## 4.1 Components

| Component | Responsibility |
| --- | --- |
| Ingestion jobs | Scheduled Python workers. Fetch Launch Library 2 and CelesTrak into MongoDB, and append element-set snapshots to Cassandra. |
| Propagation job | Reads the tracked set from MongoDB and the latest elements from Cassandra; computes one-minute positions and passes for the observer location; writes both to Cassandra. |
| Graph and index sync | After each ingestion cycle, upserts nodes and edges into Dgraph, and regenerates data. |
| API gateway | One API service with one module per database. All reads go through it. |
| Web UI | Web application for browsing the catalog, viewing tracks and passes, exploring relationships and asking catalog questions. |
| Deployment | Docker Compose: one container per database, plus the API and the workers. |

## 4.2 Shared identifiers

The UID created in MongoDB is the main and unique ID in the project, and every other store refers to it.

## 4.3 Consistency model

MongoDB (catalog) and Cassandra (time series) are the sources of truth. Dgraph and ChromaDB are derived and can be rebuilt from them at any time by re-running the sync job.
