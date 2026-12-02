# 5. Where Each Database Is Used

> November 7 proposal. See [implementation status](status.md) for progress in the checkout.
>
> The [store](../backend/src/space_app/stores/mongo.py) defines collections and indexes. The [pipelines](../backend/src/space_app/stores/pipelines.py) are the executable versions of the examples below.

## 5.1 MongoDB: catalog of record

MongoDB holds the main record for every object, and every other component points back to it. The catalog is a good fit for the document model for three reasons: the entities are heterogeneous (a launch, a pad and a satellite share almost no fields), and they are naturally nested (a launch carries its mission, target orbit and pad details).

### Collections

| Collection | Contents |
| --- | --- |
| Launches | One document per launch: name, date (NET), status, provider, rocket and pad references, embedded mission (description, type, target orbit), deployed NORAD numbers |
| Rockets | Rocket configurations: family, variant, manufacturer, capability figures |
| Agencies | Agencies and launch service providers: name, type, country, description |
| Pads | Launch pads with a GeoJSON location |
| Satellites | SATCAT record plus constellation, tracked flag, launch reference and a summary of the latest elements |
| Users | Demo user profiles and settings (follows live in Dgraph) |
| sightings, notes (stretch) | Community reports with time and GeoJSON location; observation notes |

![Proposal figure 2](figures/image2.png)

The MongoDB schema is built around the application read patterns. Each thing that the user would consult, such as launches, agencies, rockets, pads, satellites (and other users) has its own collection with a unique ID taken from the source of API. Also, since we are assigning a unique shared ID, any other DB that needs data can refer to the catalog. The following lines explain about the patterns of use and the aggregation pipeline that will be needed.

![Proposal figure 3](figures/image3.png)

## Schema design patterns

| Pattern | Where it’s used | What it does | Benefit | Trade-off |
| --- | --- | --- | --- | --- |
| Extended Reference | launches.provider, launches.rocket, launches.pad, rockets.manufacturer, satellites.launch | Stores the referenced document’s _id plus the fields shown in lists (name, abbreviation, date, country) | Catalog lists and detail pages need no lookup. | Copied names can go stale; every ingestion cycle rewrites them |
| Subset | agencies.recent_launches, rockets.recent_launches | Embeds only the 5 most recent launches and basically the full history is a query on launches | The agency or rocket page loads in one read, and the arrays never grow without limit (FR-15) | Older launches need a second query |
| Computed | agencies.stats, rockets.stats, satellites.orbit.class, satellites.match_status, launches.deployed_norad_ids | Calculated once per ingestion by aggregation then stored | Pages and fact sheets already have calculated parameters, instead of always doing the operations per query. | Values are only as fresh as the last ingestion |
| Polymorphic | agencies and observations | One collection holds related documents with different shapes, told apart by a field | Agencies that are both providers and manufacturers (for example SpaceX) live in one place; one query covers all observations of a satellite | Code must check roles or kind before using fields that only some documents have. |

## Descriptions of indexes applied to enhance query performance

| Collection | Index | What it’s used for |
| --- | --- | --- |
| Agencies | { name: 1 } unique | Prevents duplicate agencies and allows them to find an agency by name. |
| Agencies | { roles: 1 } | Allows to list agencies by their role. So if we want to search efficiently for the manufacturing agencies this index helps with that. |
| Rockets | { family: 1 } | Same as idea as the previous, filters rockets by family. |
| Rockets | { "manufacturer._id": 1 } | Lists the rockets an agency builds. |
| Pads | { location: "2dsphere" } | It treats the coordinates as points on a sphere, not on a flat map, so distances and areas come out correct anywhere on the globe. |
| Launches | { net: 1 } | Upcoming launches sorted by date, past-launch filter for stats. |
| Launches | { status: 1, net: 1 } | Filter by status and sort by date in one index. |
| launches | { "provider._id": 1 } | Filter launches by provider. |
| launches | { "rocket._id": 1 } | Rocket stats and recent launches; as well as satellites per rocket |
| launches | { "mission.orbit": 1 } | Filter launches by target orbit |
| launches | { "pad._id": 1 } | Count launches per pad in the nearby-pads search. |
| satellites | { norad_id: 1 } unique | Prevents duplicates between the DBs. Basically this is a shared key  with Cassandra and Dgraph. |
| satellites | { constellation: 1 } | Filter satellites by constellation. |
| satellites | { tracked: 1 } | The propagation job loads only the tracked satellites. |
| satellites | { "launch._id": 1 } | Satellites deployed by a launch, shown on the launch page. |
| satellites | { decay_date: 1 } | Excludes satellites that have re-entered- |
| satellites | { name: 1 } case-insensitive (to add) | Search satellites by name |
| users | { username: 1 } unique | Unique users. |
| observations | { norad_id: 1, ts: -1 } | Most recent sightings and notes for a satellite |
| observations | { location: "2dsphere" } | Sightings near a place |

## Illustrate any aggregation pipelines planned, explaining their role in fulfilling complex data retrieval requirements.

### P1. Agency and rocket statistics


```
db.launches.aggregate([
  { $match: { net: { $lte: now }, "provider._id": { $ne: null } } },
  { $group: {
      _id: "$provider._id",
      total_launches: { $sum: 1 },
      successes:      { $sum: { $cond: [{ $eq: ["$status", "Success"] }, 1, 0] } },
      first_launch:   { $min: "$net" },
      last_launch:    { $max: "$net" },
	      recent_launches: { $topN: { n: 5, sortBy: { net: -1 },
                                  output: { _id: "$_id", name: "$name", net: "$net" } } } } },
  { $project: { stats: { total_launches: "$total_launches", successes: "$successes",
                         first_launch: "$first_launch", last_launch: "$last_launch" },
                recent_launches: 1 } },
  { $merge: { into: "agencies", on: "_id", whenMatched: "merge", whenNotMatched: "discard" } }
])

```

Need: The agency and rocket pages must show launch statistics and recent launches in one read. The fact sheets also need the numbers. Also, this is needed because the design  Implements the Computed and Subset patterns

When is run: At the end of every ingestion run and after launches are saved.

![Proposal figure 4](figures/image4.png)

### P2. Launch Catalog


```
db.launches.aggregate([
  { $match: { net: { $gte: now }, "provider._id": "agency_121", "mission.orbit": "SSO" } },
  { $sort: { net: 1 } },
  { $facet: {
      items: [ { $skip: 0 }, { $limit: 20 },
               { $project: { name: 1, net: 1, status: 1, "provider.name": 1,
                             "rocket.name": 1, "pad.name": 1, "mission.orbit": 1 } } ],
      total: [ { $count: "n" } ] } }
])

```

Need: Since the catalog list shows upcoming launches with optional filters, such as  provider and orbit.

When is run: On every catalog request: opening the page, changing a filter, or changing page.![Proposal figure 5](figures/image5.png)

### P3. Launch page with its deployed satellites


```
db.launches.aggregate([
  { $match: { _id: launchId } },
  { $lookup: { from: "satellites", localField: "_id", foreignField: "launch._id", as: "satellites",
               pipeline: [ { $project: { norad_id: 1, name: 1, status: 1, "orbit.class": 1 } } ] } }
])

```

Need: The launch page needs to show the satellites that launches put in orbit

When is run: Each time a user opens a launch page.

![Proposal figure 6](figures/image6.png)

### P4. Launch Pad near a point


```
db.pads.aggregate([
  { $geoNear: { near: { type: "Point", coordinates: [-80.6, 28.5] },
                distanceField: "distance_m", maxDistance: 500000, spherical: true } },
  { $lookup: { from: "launches", localField: "_id", foreignField: "pad._id", as: "past",
               pipeline: [ { $match: { net: { $lte: now } } }, { $count: "n" } ] } },
  { $project: { name: 1, location_name: 1,
                distance_km: { $round: [{ $divide: ["$distance_m", 1000] }, 0] },
                past_launches: { $ifNull: [{ $first: "$past.n" }, 0] } } }
])

```

Need: The user finds launch pads within a place

When is run: Each time a user runs the nearby-pads search.

Output: Pads sorted by distance, each with its distance in km and number of past launches

![Proposal figure 7](figures/image7.png)

### P5. Constellation summary


```
db.satellites.aggregate([
  { $match: { constellation: { $ne: null }, decay_date: null } },
  { $group: {
      _id: "$constellation",
      satellites:  { $sum: 1 },
      operational: { $sum: { $cond: [{ $eq: ["$status", "operational"] }, 1, 0] } },
      orbit_classes: { $addToSet: "$orbit.class" },
      avg_inclination_deg: { $avg: "$orbit.inclination_deg" },
      newest_launch: { $max: "$launch_date" } } },
  { $sort: { satellites: -1 } }
])

```

Need: Constellation fact sheets need counts and averages, which ChromaDB can’t calculate

When is run: During each index sync (after ingestion), just before the fact sheets are generated

Output: One summary per constellation.

![Proposal figure 8](figures/image8.png)

### P6. Ingestion quality report


```
db.satellites.aggregate([
  { $facet: {
      by_match_status: [ { $group: { _id: "$match_status", n: { $sum: 1 } } } ],
      by_orbit_class:  [ { $group: { _id: "$orbit.class", n: { $sum: 1 } } } ],
      missing_elements: [ { $match: { latest_elements_epoch: null } }, { $count: "n" } ] } }
])

```

Need: Checks that ingestion worked: how many satellites matched, orbit classes, missing data

When is run: At the end of every ingestion run (logged), and for testing purposes

Output: Three counts in one result

![Proposal figure 9](figures/image9.png)
