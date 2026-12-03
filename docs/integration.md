# How the databases interact

> November 7 proposal. See [implementation status](status.md) for progress in the checkout.
>
> The regular [seed](../backend/src/space_app/workers/seed.py) writes MongoDB, Cassandra (element sets, positions, passes), Dgraph and ChromaDB. The [scheduler](../backend/src/space_app/workers/scheduler.py) repeats ingestion and propagation every hour.

MongoDB is the catalog of record and the hub. Every object’s _id is the key the other databases use to point back to it: Dgraph stores it as xid and ChromaDB as mongo_id. For satellites, norad_id is part of the Cassandra composite partition keys, together with a UTC day or epoch month bucket. Scheduled jobs connect the stores, which never call each other directly:

Ingestion writes catalog documents to MongoDB and appends orbital element sets to Cassandra.

Propagation reads the tracked satellites from MongoDB and their latest elements from Cassandra, then writes positions and passes back to Cassandra.

A sync job builds the Dgraph graph from MongoDB references, and generates the ChromaDB fact sheets from MongoDB aggregations and Cassandra figures.

At request time, the API combines them:

A satellite page reads the document from MongoDB and the ground track from Cassandra.

“My passes” takes the followed satellites from Dgraph and filters that day’s passes in Cassandra.

The Ask assistant retrieves text from ChromaDB and links each answer back to MongoDB records by mongo_id.

MongoDB and Cassandra hold the source data. Dgraph and ChromaDB are derived from them and can be rebuilt at any time.

![Proposal figure 16](figures/image16.png)

DB interaction

![Proposal figure 17](figures/image17.png)
