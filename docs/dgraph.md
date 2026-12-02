## 5.3 Dgraph: relationships

> November 7 proposal. See [implementation status](status.md) for progress in the checkout.
>
> The [schema and client](../backend/src/space_app/stores/dgraph.py) and [graph queries](../backend/src/space_app/queries/graph.py) implement catalog projection and traversal. The UI exposes neighbours and shortest paths. The interactive diagram remains pending.

Dgraph answers questions that depend on relationships. It holds the space-ecosystem graph (agencies, rockets, launches, pads, satellites, constellations) and the social layer (users following satellites and, as a stretch goal, each other).

### Graph model

| Edge | From → To | ![Proposal figure 15](figures/image15.png) |
| --- | --- | --- |
| manufactures | Agency → Rocket |  |
| conducts | Agency → Launch |  |
| uses_rocket | Launch → Rocket |  |
| from_pad | Launch → Pad |  |
| deploys | Launch → Satellite |  |
| member_of | Satellite → Constellation |  |
| operates | Agency → Constellation |  |
| follows | User → Satellite (User → User as stretch) |  |

### Dgraph schema


```
xid: string @index(hash) @upsert .
name: string @index(term, trigram) .
username: string @unique @index(hash, trigram) .
launch_date: datetime .
manufactures: [uid] @reverse .
conducts: [uid] @reverse .
uses_rocket: [uid] @reverse .
from_pad: [uid] @reverse .
deploys: [uid] @reverse .
member_of: [uid] @reverse .
operates: [uid] @reverse .
follows: [uid] @reverse .

```


```
type User { xid username name follows }
type Satellite { xid name member_of }
type Agency { xid name conducts manufactures operates }
type Constellation { xid name }
type Rocket { xid name }
type Pad { xid name }
type Launch { xid name deploys launch_date from_pad uses_rocket }

```

The sync uses transactional upserts on indexed xid and retries conflicts, so reruns reuse catalog nodes. @upsert supports conflict detection; the sync must still perform the lookup and conditional mutation. All relationship predicates have @reverse for the explicit reverse traversals below.

### Strategies to optimize query performance

xid: string @index(hash)

A “xid” string attribute was added to every node for the MongoDB external identifiers. Since most of our queries will use that id to find our entities, it is necessary to add a hash index. A hash index is only used for exact match lookups.

name: string @index(term, trigram)  and username: string @unique @index(hash, trigram)

Indexes for both name and username attributes were created. The trigram index allows partial queries within string, using regular expressions with regexp(). For name a term index was added because names could have multiple words, and that index allows word-based searches. For username, a hash index was chosen, because it’s expected to do exact string matches.

### Example graph fixture

The following JSON mutation is a small illustrative fixture for the query examples. Its demo IDs follow the shared MongoDB _id convention; demo entities and relationships are not assertions about an actual launch. Submit the JSON to Dgraph /mutate?commitNow=true with Content-Type application/json in a fresh demo database. Production sync upserts by xid instead of repeatedly creating blank nodes.


```
{"set": [
  {
    "uid": "_:agency",
    "dgraph.type": "Agency",
    "xid": "agency_demo",
    "name": "Demo agency",
    "manufactures": [{"uid": "_:rocket"}],
    "conducts": [{"uid": "_:launch"}]
  },
  {
    "uid": "_:rocket",
    "dgraph.type": "Rocket",
    "xid": "rocket_demo",
    "name": "Demo rocket"
  },
  {
    "uid": "_:launch",
    "dgraph.type": "Launch",
    "xid": "launch_demo",
    "name": "Demo launch",
    "launch_date": "2026-11-14T12:00:00Z",
    "uses_rocket": [{"uid": "_:rocket"}],
    "from_pad": [{"uid": "_:pad"}],
    "deploys": [{"uid": "_:satellite"}]
  },
  {
    "uid": "_:pad",
    "dgraph.type": "Pad",
    "xid": "pad_demo",
    "name": "Demo pad"
  },
  {
    "uid": "_:satellite",
    "dgraph.type": "Satellite",
    "xid": "satellite_demo",
    "name": "Demo satellite",
    "member_of": [{"uid": "_:constellation"}]
  },
  {
    "uid": "_:constellation",
    "dgraph.type": "Constellation",
    "xid": "constellation_demo",
    "name": "Demo constellation"
  },
  {
    "uid": "_:user",
    "dgraph.type": "User",
    "xid": "user_demo",
    "name": "Demo user",
    "username": "observer_demo",
    "follows": [{"uid": "_:satellite"}]
  }
]}

```

The fixture contains seven nodes and seven directed edges: agency manufactures rocket and conducts launch; launch uses_rocket rocket, from_pad pad and deploys satellite; satellite member_of constellation; user follows satellite. Dgraph creates reverse adjacency from the @reverse declarations. The returned blank-node UID mapping is internal; the API continues to use xid for stable catalog links.

### FR 27 Direct neighbours in both directions

The UI resolves a selected search result to its xid. This query explicitly returns each relationship predicate in both directions; it does not depend on expand(_all_), which may omit reverse edges unless reverse fields are declared in the types. Each nested node includes its catalog identifier and type.


```
query Neighbours($id: string) {
  entity(func: eq(xid, $id)) {
    uid xid name dgraph.type
    manufactures { uid xid name dgraph.type }
    ~manufactures { uid xid name dgraph.type }
    conducts { uid xid name dgraph.type }
    ~conducts { uid xid name dgraph.type }
    uses_rocket { uid xid name dgraph.type }
    ~uses_rocket { uid xid name dgraph.type }
    from_pad { uid xid name dgraph.type }
    ~from_pad { uid xid name dgraph.type }
    deploys { uid xid name dgraph.type }
    ~deploys { uid xid name dgraph.type }
    member_of { uid xid name dgraph.type }
    ~member_of { uid xid name dgraph.type }
    operates { uid xid name dgraph.type }
    ~operates { uid xid name dgraph.type }
    follows { uid xid name dgraph.type }
    ~follows { uid xid name dgraph.type }
  }
}

```

Bind $id to rocket_demo for the fixture: ~manufactures returns Demo agency and ~uses_rocket returns Demo launch. The API groups neighbours by predicate, preserves direction and deduplicates nodes by uid for the diagram. In real catalog data, selecting Falcon 9 Block 5 must show its linked manufacturer and launches. If the xid is absent, return an empty result rather than selecting an arbitrary name match.

### FR 28 Shortest relationship path

Resolve the two selected catalog identifiers to UIDs in the same query. Only space-ecosystem edges participate; follows is excluded so social relationships do not create shortcuts. Forward and reverse predicates allow navigation in either direction. Each edge has unit cost, so shortest means fewest relationships.


```
query RelationshipPath($from: string, $to: string) {
  A as var(func: eq(xid, $from))
  B as var(func: eq(xid, $to))
  P as shortest(from: uid(A), to: uid(B)) {
    manufactures
    ~manufactures
    conducts
    ~conducts
    uses_rocket
    ~uses_rocket
    from_pad
    ~from_pad
    deploys
    ~deploys
    member_of
    ~member_of
    operates
    ~operates
  }
  entities(func: uid(P)) { uid xid name dgraph.type }
}

```

Bind $from to agency_demo and $to to constellation_demo. The fixture path is Demo agency --conducts--> Demo launch --deploys--> Demo satellite --member_of--> Demo constellation, with three hops. The API uses Dgraph _path_ to preserve traversal order and relationship names, then joins the returned entity metadata by uid; the entities block by itself is not an ordered path. Validate that both endpoints resolve to exactly one UID and are different before executing shortest. No path returns the disconnected message. A request deadline reports a timeout as an error rather than treating it as proof of disconnection. The real-data acceptance case remains ISRO to OneWeb when those nodes are connected by the imported catalog.

### FR 29 Satellites carried by a rocket


```
query RocketSatellites($rocket: string) {
  rocket(func: eq(xid, $rocket)) @filter(type(Rocket)) {
    xid name
    launches: ~uses_rocket {
      xid name launch_date
      satellites: deploys {
        xid name
      }
    }
  }
}

```

Bind $rocket to rocket_demo. The query follows incoming uses_rocket edges to launches, then outgoing deploys edges to satellites, returning Demo satellite with Demo launch and its date. The API flattens the nested result into satellite and launch rows and deduplicates by satellite xid while retaining launch provenance. Only matched catalog satellites with deploys edges appear; a rocket with none returns the documented no-matched-satellites message. No name index or MongoDB join is required for the traversal.
