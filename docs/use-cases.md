# User Stories

> November 7 proposal. See [implementation status](status.md) for progress in the checkout.

1. Data ingestion

### UC-01

| Requirement | The system shall import upcoming and past launches from Launch Library 2. |
| --- | --- |
| Actors | Primary: Scheduler<br>Secondary: Launch Library 2 API |
| Preconditions | • MongoDB is running.<br>• The Launch Library 2 API is reachable, or a launch snapshot exists. |
| Main flow | 1. The Scheduler starts an ingestion run.<br>2. The system checks for launch snapshots younger than 1 hour; if there are none, it requests 100 upcoming and 100 previous launches in detailed mode.<br>3. The system saves each response as a snapshot.<br>4. The system maps each launch to a launches document, as well as its provider, rocket and pad reference.<br>5. The system imports the referenced agencies, rockets and pads |
| Alternative flows | 2a. The API answers with an error (for example HTTP 429, rate limit): the system does not retry; it uses the latest snapshot if one exists, otherwise it stops and logs the error.<br>4a. A field is missing in the API record: the document is stored without that field. |
| Postconditions | • launches holds at least 100 documents with name, date and status.<br>• Running the use case again updates documents instead of duplicating them. |
| Databases | MongoDB |
| Acceptance check | The launches collection has at least 100 documents, each with name, date and status. |

### UC-02

| Requirement | The system shall import the agencies, rocket configurations and pads referenced by the imported launches. |
| --- | --- |
| Actors | Primary: Scheduler<br>Secondary: Launch Library 2 API |
| Preconditions | The scheduler has fetched the launch records. |
| Main flow | 1. For each launch, the system extracts the launch provider, the rocket configuration with its manufacturer, and the pad.<br>2. The system removes duplicates within the run.<br>3. The system upserts agencies and adds role provider or manufacturer to roles.<br>4. The system upserts rockets to the manufacturer.<br>5. The system upserts pads as well as their geo location |
| Alternative flows | 5a. A pad has no coordinates: it is stored without location and is left out of the nearby-pads search. |
| Postconditions | • Every ID in launches points to an existing document. |
| Databases | MongoDB |
| Acceptance check | Every provider._id, rocket._id and pad._id in launches points to an existing document. |

### UC-03

| Requirement | The system shall import SATCAT records for the satellites in the selected CelesTrak groups. |
| --- | --- |
| Actors | Primary: Scheduler<br>Secondary: CelesTrak API |
| Preconditions | • MongoDB is running.<br>• The CelesTrak groups to track are configured. |
| Main flow | 1. The Scheduler starts an ingestion run.<br>2. For each group, the system requests the SATCAT records unless a snapshot younger than 2 hours exists.<br>3. The system saves each response as a snapshot.<br>4. The system maps each record: NORAD number, international designator, name, owner, status, launch and decay dates, and orbit figures; it computes the orbit class and any other field that is needed.<br>5. The system sets the constellation from the group and marks the satellite as tracked.<br>6. The system upserts every satellite by _id. |
| Alternative flows | 2a. CelesTrak answers with an error: the system does not retry (CelesTrak blocks clients that do); it uses the snapshot if one exists, otherwise it stops.<br>4a. The object has re-entered and has no orbit figures: the orbit class is left empty. |
| Postconditions | • satellites holds at least 300 documents with NORAD number, name and owner. |
| Databases | MongoDB |
| Acceptance check | The satellites collection has at least 300 documents with NORAD number, name and owner. |
| clarification | A constellation is a family of satellites run together for one service, such as Starlink, OneWeb or GPS. This is useful for map relationships in Dgraph.<br><br>An orbit figure is classified as follows:<br><br> |

### UC-04

| Requirement | The system shall store every downloaded orbital element set as a new row. |
| --- | --- |
| Actors | Primary: Scheduler<br>Secondary: CelesTrak API |
| Preconditions | • Cassandra and MongoDB are running.<br>• The tracked groups are configured. |
| Main Flow | 1. For each group, the system requests the orbital elements unless a snapshot younger than 2 hours exists.<br>2. For each record, the system computes the mean altitude from the mean motion.<br>3. The system inserts each downloaded record into orbital_elements_by_satellite_month using its epoch month and original fetched_at timestamp.<br>4. The system updates satellites.latest_elements_epoch in MongoDB. |
| Alternative flows | 1a. CelesTrak answers with an error: the group is skipped for this run, without retrying.<br>3a. A new download has the same epoch as an existing row: its new fetched_at preserves a separate snapshot. Replaying the same saved response reuses fetched_at and overwrites only that identical row. |
| Postconditions | •Cassandra has at least one row per tracked satellite.<br>• A later run with newer epochs adds rows instead of replacing them. |
| Databases | Cassandra, MongoDB |
| Acceptance check | Cassandra  has at least one row per tracked satellite, and a second ingestion run adds rows instead of replacing them. |
| Clarification | A group is one of CelesTrak’s ready-made lists of satellites, organized by purpose or by constellation. You choose a list with the GROUP= parameter in the URL, and one request returns every object in it. |

### UC-05

| Requirement | The system shall save each raw API response to disk and be able to run ingestion from those saved files only. |
| --- | --- |
| Actors | Primary: Developer |
| Preconditions | • Check for any snapshot already stored. |
| Main Flow | 1. The Developer runs ingestion.<br>2. The system reads each source's snapshot instead of calling the API.<br>3. The system runs the same mapping and upserts the DBs.<br>4. The system prints the number of documents written per collection. |
| Alternative flows | 2a. A snapshot is missing: the system stops with a message naming the missing file and makes no network request. |
| Postconditions | • The databases are filled without any network request. |
| Databases | MongoDB, Cassandra |
| Acceptance check | Running ingestion in offline mode fills the databases without any network request. |

### UC-06

| Requirement | The system shall link each satellite to its launch using the international designator. |
| --- | --- |
| Actors | Primary: Scheduler |
| Preconditions | • Launches and satellites have been imported. |
| Main Flow | 1. The system indexes the launches by launch designator and by launch day.<br>2. For each satellite, the system takes the launch part of its international designator (Example: 1998-067A transforms to 1998-067).<br>3. If a launch has that designator, the system links them.<br>4. Otherwise, if exactly one launch happened on the satellite's launch date, the system links them.<br>5.For each linked satellite, the system copies the launch’s identifier, name and date into the satellite document.<br>6.For each launch, the system rebuilds the list of NORAD numbers of all satellites now linked to it. A launch with no linked satellites gets an empty list.<br> |
| Alternative flows | 4a. No launch matches, or several launches happened that day: any previous link is removed. |
| Postconditions | • Every satellite has match_status set to matched or unmatched, and matched ones have a launch. |
| Databases | MongoDB |
| Acceptance check | Every satellite has match_status set to matched or unmatched ones, and matched ones have a launch reference. |
| Clarification | match_status is a field on every satellite document that records the result of trying to link it to a launch. So if it matched, then ingestion found the laujnch that put the satellite in orbit. Otherwise, is unmatched. |

### UC-07

| Requirement | The system shall provide a seed command that rebuilds all four databases from the saved files. |
| --- | --- |
| Actors | Primary: Developer |
| Preconditions | • The four databases are running<br>• Snapshots are available. |
| Main flow | 1. The Developer runs the seed command.<br>2. The system creates indexes, keyspace, tables, graph schema and collections in each store.<br>3. The system runs ingestion.<br>4. The system runs propagation and pass computation.<br>5. The system runs the graph sync and builds the ChromaDB collections.<br>6. The system prints a summary per store. |
| Alternative flows | 2a. A database is not reachable: the system stops and names it. |
| Postconditions | • On a fresh environment, the full demo works after one command. |
| Databases | MongoDB, Cassandra, Dgraph, ChromaDB |
| Acceptance check | On a fresh session, one command loads all data and the demo data. |

2. Catalog: MongoDB

### UC-08

| Requirement | FR-08. The user shall see a list of upcoming launches sorted by date. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • Launches have been imported. |
| Main Flow | 1. The User opens the Catalog page.<br>2. The system queries launch with a date from now onward, sorted by date.<br>3. The system shows the first 20 launches with name, date, provider and rocket.<br>4. The User can move to the next page of 20. |
| Alternative flows | 2a. There are no upcoming launches: the system shows an empty-list message. |
| Relationships | filter by provider and ilter by target orbit |
| Databases | MongoDB |
| Acceptance check | The list shows the next 20 launches, soonest first, with name, date, provider and rocket. |

### UC-09

| Requirement | The user shall filter launches by launch provider. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is viewing the launch list. |
| Main flow | 1. The User selects a provider from the filter.<br>2. The system adds the condition on provider._id to the query.<br>3. The system shows only that provider's launch.<br>4. The User can clear the filter to return to the full list. |
| Alternative flows | 3a. The provider has no upcoming launches: the system shows an empty-list message. |
| Databases | MongoDB |
| Acceptance check | Selecting a provider must show only that one launches. Try to search “SpaceX", that must show only SpaceX launches. |

### UC-10

| Requirement | The user shall filter launches by target orbit. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is viewing the launch list. |
| Main flow | 1. The User selects a target orbit (for example SSO).<br>2. The system adds the condition on mission.orbit to the query.<br>3. The system shows only launches to that orbit. |
| Alternative flows | 3a. No launches match: the system shows an empty-list message. |
| Postconditions | • None. |
| Databases | MongoDB |
| Acceptance check | Selecting "SSO" shows only launches whose mission orbit is SSO. |

### UC-11

| Requirement | The user shall open a launch page showing its mission description, rocket, pad and provider. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The launch exists in the catalog. |
| Main flow | 1. The User selects a launch from the list.<br>2. The system loads the launch document and the satellites it deployed.<br><br>3. The system shows the mission description, rocket, pad, provider and the deployed satellites, each with a link to its page. |
| Alternative flows | 2a. The launch has no mission data: the page shows "No mission description".<br>2b. The launch id does not exist: the system shows a not-found page. |
| Postconditions | • None. |
| Databases | MongoDB |
| Acceptance check | Clicking a launch in the list opens a page with those four items. |

### UC-12

| Requirement | The user shall search satellites by name. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • Satellites have been imported. |
| Main flow | 1. The User types at least 2 characters in the satellite search box.<br>2. The system runs a case-insensitive search on name.<br>3. The system shows up to 20 results with NORAD number, name and status.<br>4. The User selects a result to open its page. |
| Alternative flows | 3a. No satellite matches: the system shows "No satellites found". |
| Postconditions | • None. |
| Databases | MongoDB |
| Acceptance check | Typing "ISS" lists ISS (ZARYA) among the results. |

### UC-13

| Requirement | The user shall filter satellites by constellation. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is on the satellite search |
| Main flow | 1. The User selects a constellation (for example OneWeb).<br>2. The system adds the condition on constellation to the search.<br>3. The system shows only satellites of that constellation. |
| Alternative flows | 3a. No satellites match the text within that constellation: the system shows an empty-list message. |
| Postconditions | • None |
| Databases | MongoDB |
| Acceptance check | Selecting "OneWeb" lists only OneWeb satellites. |

### UC-14

| Requirement | The user shall open a satellite page showing its catalog data and a link to its launch. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The satellite exists in the catalog. |
| Main flow | 1. The User opens a satellite page.<br>2. The system loads satellite documents.<br>3. The system shows NORAD number, owner, status, launch date, orbit figures and orbit class.<br>4. If the satellite is matched, the system shows a link to its launch. |
| Alternative flows | 4a. The satellite is unmatched: the system shows "Launch not identified" instead of the link. |
| Relationships | The same page hosts UC-18, UC-19, UC-20 and the Follow button (UC-22). |
| Databases | MongoDB |
| Acceptance check | The page shows NORAD number, owner, launch date and orbit figures; the launch link opens the launch page when matched. |

### UC-15

| Requirement | The user shall open an agency page showing its details and its five most recent launches. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The agency exists in the catalog. |
| Main flow | 1. The User opens an agency page, for example from a launch page.<br>2. The system loads the agency document.<br>3. The system shows description, type, country, roles, launch statistics and the five most recent launches.<br>4. The User can follow "All launches" to the launch list filtered by this provider (UC-09). |
| Alternative flows | 3a. The agency is only a manufacturer: there are no launch statistics; the system lists the rockets it builds instead. |
| Postconditions | • None (read-only). |
| Databases | MongoDB |
| Acceptance check | The SpaceX page shows its description and five launches, newest first. |

### UC-16

| Requirement | FR-16. The user shall list launch pads within a given distance of a point. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • Pads with coordinates have been imported. |
| Main flow | 1. The User enters coordinates or picks a known place, and a radius (default 500 km).<br>2. The system runs a geo query on the pads.<br>3. The system shows the pads sorted by distance, with distance and number of past launches. |
| Alternative flows | 1a. The coordinates are invalid: the system shows a validation message.<br>3a. No pads lie within the radius: the system shows an empty-list message. |
| Databases | MongoDB |
| Acceptance check | Asking for pads within 500 km of Cape Canaveral returns the Florida pads only. |

3. Satellite tracking

### UC-17

| Requirement | The system shall compute the position of every tracked satellite once per minute for the next 24 hours. |
| --- | --- |
| Actors | Primary: Scheduler |
| Preconditions | • Tracked satellites exist in MongoDB.<br>• Each has at least one element set in Cassandra. |
| Main Flow | 1. The Scheduler starts the propagation job.<br>2. The system reads the tracked satellites from MongoDB.<br>3. For each satellite, the system reads its latest element set from Cassandra.<br>4. On initial seed, the system computes the last and next 24 hours with SGP4. Each scheduled refresh computes the next 24 hours, including the current minute; retained rows provide the past track.<br>5. The system writes each minute prediction to positions_by_satellite_day and current_pos_by_satellite using (norad_id, UTC day), with a 14-day TTL from the write. |
| Alternative flows | 3a. The satellite has no element set: it is skipped and logged.<br>4a. Propagation fails (for example invalid or outdated elements): the satellite is skipped and logged. |
| Postconditions | • positions_by_satellite_day and current_pos_by_satellite hold matching minute predictions for the rolling next 24 hours. |
| Databases | MongoDB, Cassandra |
| Acceptance check | • Both position tables have 1,440 distinct ts values per tracked satellite for a complete seeded UTC day, with no future row shown as current. |

### UC-18

| Requirement | FR-18. The user shall see a satellite's current position (latitude, longitude, altitude). |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is on a satellite page.<br>• Positions have been computed. |
| Main flow | 1. The system queries current_pos_by_satellite for the satellite and current UTC day with ts <= the current minute and LIMIT 1, accepting the row only if ts equals that minute.<br>2. The system shows latitude, longitude and altitude.<br>3. When the User refreshes the page, the values update. |
| Alternative flows | 1a. There is no row (the satellite is not tracked or not yet propagated): the system shows "Position not available". |
| Databases | Cassandra |
| Acceptance check | The satellite page shows three values, and they change when the page is refreshed a minute later. |

### UC-19

| Requirement | FR-19. The user shall see a satellite's ground track for the last and next 24 hours on a world map. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is on a satellite page.<br>• Positions have been computed. |
| Main flow | 1. The system reads the positions from 24 hours ago to 24 hours ahead.<br>2. The system draws the track as a line on a 2D world map, with past and future in different styles and a marker at the current position. |
| Alternative flows | 1a. No positions exist: the system shows "Track not available". |
| Postconditions | • None. |
| Databases | Cassandra |
| Acceptance check | The ISS page draws its track as a line on a 2D map. |

### UC-20

| Requirement | The user shall see how a satellite's altitude has changed since data collection started. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is on a satellite page.<br>• Element sets have been stored. |
| Main flow | 1. The system reads orbital_elements_by_satellite_month for every epoch month since collection began, retaining the newest fetched_at per epoch for the chart.<br>2. The system plots mean altitude against epoch as a line chart. |
| Alternative flows | 1a. Only one element set exists: the chart shows a single point with the note "History builds up as data is collected". |
| Postconditions | • None. |
| Databases | Cassandra |
| Acceptance check | The satellite page shows a line chart of altitude over time built from stored element sets. |

4. Users, follows and passes

### UC-21

| Requirement | The user shall sign in by choosing one of the seeded demo users (no password). |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • Demo users have been seeded. |
| Main flow | 1. The User opens the sign-in menu.<br>2. The system lists the seeded users from MongoDB.<br>3. The User picks one.<br>4. The system stores the choice in the session and shows the user's name in the header. |
| Alternative flows | 4a. The User signs out: the session is cleared and the header returns to the anonymous state. |
| Postconditions | • The session holds the selected user. |
| Databases | MongoDB |
| Acceptance check | After choosing a user, the header shows that user's name. |

### UC-22

| Requirement | The user shall follow and unfollow a satellite. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is signed in and is on a satellite page. |
| Main flow | 1. The User clicks "Follow".<br>2. The system creates a follows edge from the user's node to the satellite's node in Dgraph.<br>3. The button changes to "Unfollow".<br>4. If the User clicks "Unfollow", the system deletes the edge and the button changes back. |
| Alternative flows | 1a. The User is not signed in: the system asks them to sign in.<br>2a. Dgraph is not reachable: the system shows an error and nothing changes. |
| Postconditions | • The follows edge exists after following and is gone after unfollowing. |
| Databases | Dgraph |
| Acceptance check | Clicking "Follow" on a satellite page creates a follows edge; clicking again removes it. |

### UC-23

| Requirement | The user shall see the list of satellites they follow. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is signed in. |
| Main flow | 1. The User opens the home page.<br>2. The system queries Dgraph for the satellites the user follows.<br>3. The system shows the list with each satellite's name and a link to its page. |
| Alternative flows | 2a. The user follows no satellites: the system shows a message with a link to the satellite search. |
| Postconditions | • None |
| Databases | Dgraph |
| Acceptance check | The home page lists the following satellites, and it updates after follow or unfollow. |

### UC-24

| Requirement | The system shall compute passes of tracked satellites over the configured observer location for the next 24 hours. |
| --- | --- |
| Actors | Primary: Scheduler |
| Preconditions | • Element sets are stored.<br>• The observer location is configured. |
| Main flow | 1. After propagation, the system loads the configured observer location.<br>2. For each tracked satellite, the system computes every interval in the next 24 hours when the satellite is more than 10° above the horizon: rise, highest point and set.<br>3. The system writes each pass to observations_by_observer_day under its UTC rise date, copying the satellite name and deleting superseded prediction keys. |
| Alternative flows | 2a. A satellite has no pass in the next 24 hours: nothing is written for it. |
| Postconditions | • observations_by_observer_day holds the next 24 hours of passes in their UTC rise-date buckets. |
| Databases | Cassandra, MongoDB |
| Acceptance check | observations_by_observer_day has rows for the next 24 hours with rise, peak and set times, including the next UTC day when needed. |

### UC-25

| Requirement | The user shall see the upcoming passes of the satellites they follow. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User is signed in<br>• Passes have been computed |
| Main flow | 1. The User opens the home page.<br>2. The system gets the satellites the user follows<br>3. The system reads today's passes for the user's observer from Cassandra, and tomorrow's if needed to cover 24 hours.<br>4. The system keeps only future passes of followed satellites.<br>5. The system shows rise time (local), maximum elevation and set time, soonest first. |
| Alternative flows | 2a. The user follows no satellites: the system shows "Follow a satellite to see its passes".<br>4a. No followed satellite passes in the next 24 hours: the system shows a message saying so. |
| Postconditions | • None |
| Databases | Dgraph, Cassandra |
| Acceptance check | The home page lists the next passes of followed satellites with rise time and maximum elevation. |

5. Graph explorer

### UC-26

| Requirement | The system shall create graph nodes and edges for agencies, rockets, launches, pads, satellites and constellations. |
| --- | --- |
| Actors | Primary: Scheduler |
| Preconditions | • Ingestion has finished. |
| Main flow | 1. The system reads agencies, rockets, launches, pads and satellites from MongoDB.<br>2. The system upserts one node per document, with xid equal to the MongoDB _id.<br>3. The system creates the edges manufactures, conducts, uses_rocket, from_pad, deploys, member_of and operates.<br>4. The system removes edges that no longer exist in the source data. |
| Alternative flows | 1a. Dgraph is not reachable: the sync stops and the previous graph remains available. |
| Postconditions | • Dgraph contains nodes of all six types, and each node matches a MongoDB _id. |
| Databases | MongoDB, Dgraph |
| Acceptance check | Dgraph contains nodes of all six types, and each node's xid matches a MongoDB _id. |

### UC-27

| Requirement | The user shall see everything directly connected to a chosen entity. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The graph has been synced. |
| Main flow | 1. The User searches for an entity by name, for example "Falcon 9 Block 5".<br>2. The system queries Dgraph for the entities directly connected to it, following edges in both directions.<br>3. The system shows the neighbours grouped by relationship.<br>4. The User selects a neighbour to explore it, or opens its catalog page. |
| Alternative flows | 1a. No entity has that name: the system shows a message.<br>1b. Several entities match: the User picks one from a list. |
| Postconditions | • None. |
| Databases | Dgraph |
| Acceptance check | Choosing "Falcon 9 Block 5" shows its manufacturer and its launches. |

### UC-28

| Requirement | The user shall find the shortest path between two chosen entities. |
| --- | --- |
| Priority | Must |
| Actors | Primary: User |
| Preconditions | • The graph has been synced. |
| Main Flow | 1. The User chooses two entities, for example ISRO and OneWeb.<br>2. The system runs a shortest-path query in Dgraph.<br>3. The system shows the ordered chain of entities with the relationship between each pair. |
| Alternative flows | 2a. No path exists: the system shows "These entities are not connected".<br>1a. The User picks the same entity twice: the system shows a validation message. |
| Postconditions | • None |
| Databases | Dgraph |
| Acceptance check | Choosing ISRO and OneWeb returns an ordered chain of connected entities. |

### UC-29

| Requirement | The user shall list every satellite carried by a chosen rocket. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The graph has been synced. |
| Main Flow | 1. The User selects a rocket.<br>2. The system traverses rocket then launches that used it and lastly satellites they deployed.<br>3. The system shows the satellites with the name and date of their launch. |
| Alternative flows | 3a. None of the rocket's launches has a matched satellite: the system shows a message explaining that only matched satellites appear. |
| Postconditions | • None . |
| Databases | Dgraph |
| Acceptance check | Choosing a rocket returns the satellites deployed by its launches. |

### UC-30

| Requirement | FR-30. The user shall see graph results drawn as nodes and connecting lines. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The User has results from the graph. |
| Main flow | 1. The User switches to the diagram view.<br>2. The system draws the entities as nodes and the relationships as labelled lines.<br>3. The User clicks a node to open its catalog page. |
| Alternative flows | 2a. There are more than 100 nodes: the system draws the first 100 and shows a notice. |
| Postconditions | • None. |
| Databases | Dgraph |
| Acceptance check | Results from UC-27 and UC-28 appear as a diagram, with clickable nodes that open the catalog page. |

6. Ask assistant

### UC-31

| Requirement | FR-31. The system shall index the mission, agency and rocket descriptions in ChromaDB. |
| --- | --- |
| Actors | Primary: Scheduler |
| Preconditions | • Ingestion has finished.<br>• ChromaDB is running. |
| Main flow | 1. The system reads launches, agencies and rockets that have a description from MongoDB.<br>2. The system builds each chunk as a header line (type, name, provider, date, orbit) plus the description, splitting by the model tokenizer into chunks of at most 220 wordpieces including the header, with a 30-wordpiece overlap.<br>3. The system computes a content hash and skips chunks whose text has not changed.<br>4. The system upserts the chunks into catalog_text with metadata (mongo_id, entity type, orbit, provider, date). |
| Alternative flows | 4a. ChromaDB is not reachable: the job stops and the previous index remains available. |
| Postconditions | • catalog_text has one or more entries per launch that has a description. |
| Databases | MongoDB, ChromaDB |
| Acceptance check | The catalog_text collection has one or more entries per launch that has a description. |

### UC-32

Generate and index fact sheets

| Requirement | FR-32. The system shall generate and index a fact sheet for every tracked satellite and constellation. |
| --- | --- |
| Actors | Primary: Scheduler |
| Preconditions | • Ingestion, propagation and pass computation have run. |
| Main flow | 1. The system reads tracked satellites, constellation summaries (pipelined), agency and rocket statistics from MongoDB.<br>2. The system reads each satellite's current altitude, two-week altitude trend and next pass from Cassandra.<br>3. The system fills a text template for each entity, ending with an "as of" date.<br>4. The system upserts the sheets into fact_sheets with an ID.<br>5. The system deletes the sheets of satellites that are no longer tracked. |
| Alternative flows | 2a. Cassandra has no data for a satellite: its sheet leaves out the altitude and pass lines. |
| Postconditions | • fact_sheets has one entry per tracked satellite and constellation, each with an "as of" date. |
| Databases | MongoDB, Cassandra, ChromaDB |
| Acceptance check | The fact_sheets collection has one entry per tracked satellite and constellation, each with an "as of" date. |

### UC-33

| Requirement | FR-33. The user shall ask a question in plain language and receive an answer. |
| --- | --- |
| Actors | Primary: User<br>Secondary: Language model (Ollama) |
| Preconditions | • The ChromaDB collections are built.<br>• The language model is running. |
| Main flow | 1. The User types a question on the Ask page.<br>2. The system derives metadata filters from keywords in the question, when there are any.<br>3. The system queries catalog_text and fact_sheets and merges the closest results.<br>4. The system keeps only results within the distance threshold.<br>5. The system sends the question and the passages to the language model, instructing it to answer only from them and to cite the ids it used.<br>6. The system shows the answer with its citations. |
| Alternative flows | 4a. No result is within the threshold: continue with UC-35.<br>5a. The language model does not answer within 10 seconds: the system shows an error and lists the retrieved passages as links. |
| Postconditions | • None. |
| Databases | ChromaDB |
| Acceptance check | Asking "What is the ISS?" returns a short answer in under 10 seconds. |

### UC-34

| Requirement | FR-34. Each answer shall include links to the catalog records it used. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • The language model has returned an answer and the ids it cited. |
| Main flow | 1. The system checks that every cited id was among the retrieved passages.<br>2. The system converts each valid id into the catalog page address for its entity type.<br>3. The system shows the links under the answer. |
| Alternative flows | 1a. A cited id was not retrieved: it is discarded.<br>1b. No valid citations remain: the system shows the retrieved passages as the sources. |
| Postconditions | • Every link shown opens an existing catalog page. |
| Databases | ChromaDB, MongoDB |
| Acceptance check | The answer shows at least one link, and the link opens the matching catalog page. |

### UC-35

| Requirement | The assistant shall say it does not know when no relevant information is found. |
| --- | --- |
| Actors | Primary: User |
| Preconditions | • No retrieved passage is within the distance threshold, or the language model reports that the passages do not answer the question. |
| Main flow | 1. The system does not show a generated answer.<br>2. The system shows "I couldn't find information about that in the catalog" and suggests the catalog search. |
| Postconditions | • No invented answer is shown. |
| Databases | ChromaDB |
| Acceptance check | Asking an unrelated question, such as a cooking recipe, returns a "no information" message instead of an invented answer. |
