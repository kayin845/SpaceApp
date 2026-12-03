# Functional requirements

> November 7 proposal. See [implementation status](status.md) for progress in the checkout.

| ID | Requirement | Done when | Database |
| --- | --- | --- | --- |
| 1. Data ingestión |  |  |  |
| FR-01 | The system shall import upcoming and past launches from Launch Library 2. | The launches collection has at least 100 documents, each with name, date and status. | Mongo |
| FR-02 | The system shall import the agencies, rocket configurations, and pads referenced by the imported launches. | Every provider_id, rocket_id and pad_id in launches points to an existing document. | Mongo |
| FR-03 | The system shall import SATCAT records for the satellites in the selected CelesTrak groups. | The satellites collection has at least 300 documents with NORAD number, name and owner. | Mongo |
| FR-04 | The system shall store every downloaded orbital element set as a new row. | orbital_elements_by_satellite_month has at least one row per tracked satellite, and a second ingestion run adds rows instead of replacing them. | Cass |
| FR-05 | The system shall save each raw API response to disk and be able to run ingestion from those saved files only. | Running ingestion in offline mode fills the databases without any network request. |  |
| FR-06 | The system shall link each satellite to its launch using the international designator. | Every satellite has match_status set to matched or unmatched, and matched ones have a launch_id. | Mongo |
| FR-07 | The system shall provide a seed command that rebuilds all four databases from the saved files. | On a fresh docker compose up, one command loads all data and the demo works. | All |
| 2. Catalog |  |  |  |
| FR-08 | The user shall see a list of upcoming launches sorted by date. | The list shows the next 20 launches, soonest first, with name, date, provider and rocket. | Mongo |
| FR-09 | The user shall filter launches by launch provider. | Selecting "SpaceX" shows only SpaceX launches. | Mongo |
| FR-10 | The user shall filter launches by target orbit. | Selecting "SSO" shows only launches whose mission orbit is SSO. | Mongo |
| FR-11 | The user shall open a launch page showing its mission description, rocket, pad and provider. | Clicking a launch in the list opens a page with those four items. | Mongo |
| FR-12 | The user shall search satellites by name. | Typing "ISS" lists ISS (ZARYA) among the results. | Mongo |
| FR-13 | The user shall filter satellites by constellation. | Selecting "OneWeb" lists only OneWeb satellites. | Mongo |
| FR-14 | The user shall open a satellite page showing its catalog data and a link to its launch. | The page shows NORAD number, owner, launch date and orbit figures; the launch link opens the launch page when matched. | Mongo |
| FR-15 | The user shall open an agency page showing its details and its five most recent launches. | The SpaceX page shows its description and five launches, newest first. | Mongo |
| FR-16 | The user shall list launch pads within a given distance of a point. | Asking for pads within 500 km of Cape Canaveral returns the Florida pads only. | Mongo |
| 3. Satellite tracking |  |  |  |
| FR-17 | The system shall compute the position of every tracked satellite once per minute for the next 24 hours. | positions_by_satellite_day contains 1,440 distinct minute rows per tracked satellite for a complete seeded UTC day. | Cass |
| FR-18 | The user shall see a satellite's current position (latitude, longitude, altitude). | The satellite page shows the three values, and they change when the page is refreshed a minute later. | Cass |
| FR-19 | The user shall see a satellite's ground track for the last and next 24 hours on a world map. | The ISS page draws its track as a line on a 2D map. | Cass |
| FR-20 | The user shall see how a satellite's altitude has changed since data collection started. | The satellite page shows a line chart of altitude over time built from stored element sets. | Cass |
| 4. Users, follows and passes |  |  |  |
| FR-21 | The user shall sign in by choosing one of the seeded demo users (no password). | After choosing a user, the header shows that user's name. | Mongo |
| FR-22 | The user shall follow and unfollow a satellite. | Clicking "Follow" on a satellite page creates a follows edge; clicking again removes it. | Dgraph |
| FR-23 | The user shall see the list of satellites they follow. | The home page lists the followed satellites, and it updates after follow or unfollow. | Dgraph |
| FR-24 | The system shall compute passes of tracked satellites over the configured observer location for the next 24 hours. | observations_by_observer_day has rows with rise, highest-point and set times for today. | Cass |
| FR-25 | The user shall see the upcoming passes of the satellites they follow. | The home page lists the next passes of followed satellites with rise time and maximum elevation. | Cass + Dgraph |
| 5. Graph explorer |  |  |  |
| FR-26 | The system shall create graph nodes and edges for agencies, rockets, launches, pads, satellites and constellations. | Dgraph contains nodes of all six types, and each node's xid matches a MongoDB _id. | Dgraph |
| FR-27 | The user shall see everything directly connected to a chosen entity. | Choosing "Falcon 9 Block 5" shows its manufacturer and its launches. | Dgraph |
| FR-28 | The user shall find the shortest path between two chosen entities. | Choosing ISRO and OneWeb returns an ordered chain of connected entities. | Dgraph |
| FR-29 | The user shall list every satellite carried by a chosen rocket. | Choosing a rocket returns the satellites deployed by its launches. | Dgraph |
| FR-30 | The user shall see graph results drawn as nodes and connecting lines. | Results appear as a diagram, with clickable nodes that open the catalog page. | Dgraph |
| 6. Ask assistant |  |  |  |
| FR-31 | The system shall index the mission, agency and rocket descriptions in ChromaDB. | The catalog_text collection has one or more entries per launch that has a description. | Chroma |
| FR-32 | The system shall generate and index a fact sheet for every tracked satellite and constellation. | The fact_sheets collection has one entry per tracked satellite and constellation, each with an "as of" date. | Chroma (+ Mongo, Cass) |
| FR-33 | The user shall ask a question in plain language and receive an answer. | Asking "What is the ISS?" returns a short answer in under 10 seconds. | Chroma |
| FR-34 | Each answer shall include links to the catalog records it used. | The answer shows at least one link, and the link opens the matching catalog page. | Chroma |
| FR-35 | The assistant shall say it does not know when no relevant information is found. | Asking an unrelated question, such as a cooking recipe, returns a "no information" message instead of an invented answer. | Chroma |
