## 5.2 Cassandra orbital time series

> November 7 proposal. See [implementation status](status.md) for progress in the checkout.
>
> Implemented December 2, 2026: the three tables, writers, queries, gateway endpoints and page panels below are in the checkout ([store](../backend/src/space_app/stores/cassandra.py), [queries](../backend/src/space_app/queries/tracking.py), [propagation](../backend/src/space_app/workers/propagate.py)). The element-set history is read over the last `ELEMENTS_HISTORY_MONTHS` epoch months (default 24).

Cassandra stores one-minute propagated positions, downloaded orbital element snapshots and predicted observer passes. Each read fixes a complete partition key and then uses clustering columns for time ordering. The gateway splits a multi-day or multi-month request into bounded partition reads and merges the results; none of the queries below needs ALLOW FILTERING or a table scan.

All dates and timestamps use UTC. norad_id is an int linking to satellites.norad_id in MongoDB; observer_id is text linking to users.observer_id. In the model below, day is the date of the event and month is the first date of the epoch month. The three names below are the authoritative names for the diagrams, CQL, queries and use cases.

### Table and query map

| Table | Partition key | Clustering order | Read served |
| --- | --- | --- | --- |
| positions_by_satellite_day | norad_id, day | ts ASC | FR-17 and FR-19 ground track; FR-18 current minute (read with ORDER BY ts DESC) |
| orbital_elements_by_satellite_month | norad_id, month | epoch DESC, fetched_at DESC | FR-04 and FR-20 latest elements and history |
| observations_by_observer_day | observer_id, day | rise_ts ASC, norad_id ASC | FR-24 and FR-25 predicted passes |

![Proposal figure 18](figures/image18.png)

Figure 2 Cassandra query tables with the same names and keys used in the CQL below. The figure predates the December 2 change and still shows current_pos_by_satellite, which was removed: the current position is read from positions_by_satellite_day.

Logical collection diagram: MongoDB satellites --norad_id--> positions_by_satellite_day and orbital_elements_by_satellite_month; MongoDB users --observer_id--> observations_by_observer_day. Pass rows also carry norad_id. These links are maintained by the workers and gateway, not foreign-key constraints. observations_by_observer_day contains predicted passes, not the optional MongoDB community observations.

### Keyspace and illustrative data

The examples use a single-node classroom deployment. SimpleStrategy with replication factor 1 is a development setting; a multi-node deployment must use NetworkTopologyStrategy with a suitable replication factor. Example positions, epochs and passes are illustrative fixtures, not measured ephemerides.


```
CREATE KEYSPACE IF NOT EXISTS space_app
WITH replication = {
  'class': 'SimpleStrategy', 'replication_factor': 1
};
USE space_app;

```

### Table 1 Positions by satellite and day

This table serves a satellite ground track. The composite partition key bounds a satellite to 1,440 distinct minute timestamps per UTC day at the planned cadence. The ascending clustering key returns a time range in drawing order. A 48-hour window can touch three UTC dates, so the gateway queries each intersecting day and concatenates in timestamp order. Recomputing the same minute replaces that prediction rather than growing the partition.


```
CREATE TABLE positions_by_satellite_day (
  norad_id int,
  day date,
  ts timestamp,
  lat_deg double,
  lon_deg double,
  alt_km double,
  speed_kms double,
  elements_epoch timestamp,
  generated_at timestamp,
  PRIMARY KEY ((norad_id, day), ts)
) WITH CLUSTERING ORDER BY (ts ASC)
  AND default_time_to_live = 1209600;

```


```
INSERT INTO positions_by_satellite_day
  (norad_id, day, ts, lat_deg, lon_deg, alt_km, speed_kms,
   elements_epoch, generated_at)
VALUES (25544, '2026-11-14', '2026-11-14T12:00:00Z',
  19.43, -99.13, 420.0, 7.66,
  '2026-11-14T00:00:00Z', '2026-11-14T11:55:00Z');

```


```
SELECT ts, lat_deg, lon_deg, alt_km
FROM positions_by_satellite_day
WHERE norad_id = 25544 AND day = '2026-11-14'
  AND ts >= '2026-11-14T12:00:00Z'
  AND ts < '2026-11-14T13:00:00Z';

```

lat_deg and lon_deg are geodetic degrees; alt_km is altitude in kilometres and speed_kms is kilometres per second. elements_epoch identifies the source orbit and generated_at records the computation time. The 14-day TTL is measured from each write; day bucketing independently prevents an unlimited partition. The benefit is a bounded ordered read; the trade-off is application fan-out across dates and regeneration when orbital inputs change.

#### Current position from Table 1

The current position (FR-18) is read from the same partition, backwards. The table clusters ts ascending, so the query reverses the order with ORDER BY ts DESC; future predictions are present (propagation writes 24 hours ahead), so LIMIT 1 alone would be incorrect and the query also bounds ts <= the current UTC minute. The gateway accepts only a row for that minute and otherwise returns Position not available. It must not display an older row or a future prediction as current.


```
-- Example request at 12:00 UTC, rounded down to the minute.
SELECT ts, lat_deg, lon_deg, alt_km
FROM positions_by_satellite_day
WHERE norad_id = 25544 AND day = '2026-11-14'
  AND ts <= '2026-11-14T12:00:00Z'
ORDER BY ts DESC
LIMIT 1;

```

A reversed read within one partition needs no second table: Cassandra reads the partition from the end, and the partition holds at most 1,440 rows. The benefit is half the position storage and no partial writes between two copies; the trade-off is a reversed read for each current-position request. At UTC midnight, the query uses the new day and treats a missing current-minute prediction as unavailable.

### Table 2 Orbital elements by satellite and month

This table serves both the newest downloaded element set and the altitude history. month buckets by the element epoch, preventing an indefinitely growing lifetime partition. epoch descending selects the newest orbital epoch, and fetched_at descending selects the most recent download for a repeated epoch. A separate download receives a new fetched_at; replay of the same saved response preserves fetched_at and is idempotent. The ingestion worker supplies a unique millisecond download time per satellite.


```
CREATE TABLE orbital_elements_by_satellite_month (
  norad_id int,
  month date,
  epoch timestamp,
  fetched_at timestamp,
  mean_motion double,
  eccentricity double,
  inclination double,
  raan double,
  arg_pericenter double,
  mean_anomaly double,
  bstar double,
  mean_motion_dot double,
  mean_motion_ddot double,
  mean_altitude_km double,
  omm text,
  PRIMARY KEY ((norad_id, month), epoch, fetched_at)
) WITH CLUSTERING ORDER BY (epoch DESC, fetched_at DESC);

```


```
INSERT INTO orbital_elements_by_satellite_month
  (norad_id, month, epoch, fetched_at, mean_motion,
   eccentricity, inclination, raan, arg_pericenter,
   mean_anomaly, bstar, mean_motion_dot, mean_motion_ddot,
   mean_altitude_km, omm)
VALUES (25544, '2026-11-01', '2026-11-14T00:00:00Z',
  '2026-11-14T00:05:00Z', 15.5, 0.0005, 51.64, 12.3,
  45.0, 315.0, 0.0001, 0.00002, 0.0, 420.0,
  '{"NORAD_CAT_ID":25544,"EPOCH":"2026-11-14T00:00:00","MEAN_MOTION":15.5}');

```

mean_motion is revolutions per day; inclination, raan, arg_pericenter and mean_anomaly are degrees; eccentricity is dimensionless. bstar and the mean-motion derivatives retain the source OMM convention, which the propagation library interprets. mean_altitude_km is computed at ingestion. omm is the complete original GP JSON encoded as text in production; the compact fixture above shows only an excerpt and is not sufficient input to SGP4.


```
-- The gateway derives this month from MongoDB latest_elements_epoch.
SELECT * FROM orbital_elements_by_satellite_month
WHERE norad_id = 25544 AND month = '2026-11-01'
LIMIT 1;

```


```
-- History for one epoch month; repeat for each requested month.
SELECT epoch, fetched_at, mean_altitude_km, inclination
FROM orbital_elements_by_satellite_month
WHERE norad_id = 25544 AND month = '2026-11-01'
  AND epoch >= '2026-11-01T00:00:00Z'
  AND epoch < '2026-12-01T00:00:00Z';

```

The worker updates MongoDB latest_elements_epoch only after the Cassandra write succeeds, keeping the maximum stored epoch rather than the last arrival. The gateway uses that epoch to find the latest month; history reads enumerate months since collection began. For the chart, repeated epochs retain the newest fetched_at and are sorted ascending after merging. Element snapshots have no TTL because FR-20 asks for history since collection began. With the planned two-hour fetch cadence a satellite has roughly 372 downloads per 31-day epoch month under normal publication; delayed or repeated data still requires partition-size monitoring. The benefit is preserved inputs and bounded time buckets; the trade-off is additional history reads and retention storage.

### Table 3 Predicted passes by observer and day

This table satisfies the observer-day query directly. The partition key is the configured observer and UTC rise date. rise_ts ascending orders passes soonest first; norad_id breaks ties between satellites. The gateway reads today and, when needed, tomorrow to cover the next 24 hours, then filters by the followed NORAD numbers from Dgraph. It performs no Cassandra join or ALLOW FILTERING.


```
CREATE TABLE observations_by_observer_day (
  observer_id text,
  day date,
  rise_ts timestamp,
  norad_id int,
  sat_name text,
  culminate_ts timestamp,
  set_ts timestamp,
  max_elev_deg double,
  generated_at timestamp,
  PRIMARY KEY ((observer_id, day), rise_ts, norad_id)
) WITH CLUSTERING ORDER BY (rise_ts ASC, norad_id ASC)
  AND default_time_to_live = 1209600;

```


```
INSERT INTO observations_by_observer_day
  (observer_id, day, rise_ts, norad_id, sat_name,
   culminate_ts, set_ts, max_elev_deg, generated_at)
VALUES ('observer_demo', '2026-11-14',
  '2026-11-14T12:10:00Z', 25544, 'ISS (ZARYA)',
  '2026-11-14T12:14:00Z', '2026-11-14T12:18:00Z',
  62.5, '2026-11-14T11:55:00Z');

```


```
SELECT rise_ts, norad_id, sat_name, culminate_ts,
       set_ts, max_elev_deg
FROM observations_by_observer_day
WHERE observer_id = 'observer_demo' AND day = '2026-11-14'
  AND rise_ts >= '2026-11-14T12:00:00Z'
  AND rise_ts < '2026-11-15T00:00:00Z';

```

A pass starts when elevation crosses 10 degrees; culminate_ts is the peak and set_ts is the downward crossing. A pass crossing midnight stays in the rise-date partition. The copied satellite name removes a catalog lookup. The benefit is one ordered read per observer-day; the trade-off is scanning the small demo observer-day result before follow filtering. The worker writes new predictions before deleting superseded keys. If a write fails for a satellite, its earlier predictions survive until the refresh can retry. More observers or tracked satellites would require measured partition-size limits and, if needed, a finer bucket.

### Cassandra acceptance checks

FR-17: write a complete UTC day for one tracked satellite and verify 1,440 distinct ts values in `positions_by_satellite_day`, including the current minute. FR-18: include both past and future rows and verify that only the current-minute row is displayed. FR-19: query a window crossing midnight and verify ordered, duplicate-free minute points across all intersecting days. FR-04: two distinct downloads of the same epoch produce two fetched_at rows, while replaying one saved response leaves the count unchanged. FR-20: read history across a month boundary and show one point per epoch. FR-24 and FR-25: seed passes for followed and unfollowed satellites across two dates and verify only followed, future passes appear in rise-time order.

Schema setup creates the current tables and leaves earlier development tables in place. The offline seed fills the current tables using saved source snapshots. Use a fresh Cassandra keyspace when validating the final schema on a development environment with an incompatible table layout.
