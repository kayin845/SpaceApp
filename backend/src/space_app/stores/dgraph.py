import json

from pydgraph import DgraphClient
import pydgraph

from ..config import Settings

SCHEMA = """

xid: string @index(hash) @upsert .
catalog_managed: bool .
name: string @index(term, trigram) .
username: string @unique @index(hash, trigram) @upsert .
launch_date: datetime .
manufactures: [uid] @reverse .
conducts: [uid] @reverse .
uses_rocket: [uid] @reverse .
from_pad: [uid] @reverse .
deploys: [uid] @reverse .
member_of: [uid] @reverse .
operates: [uid] @reverse .
follows: [uid] @reverse .

type User {
    xid
    username
    name
    follows
}
type Satellite {
    xid
    name
    member_of
}
type Agency {
    xid
    name
    conducts
    manufactures
    operates
}
type Constellation {
    xid
    name
}
type Rocket {
    xid
    name
}
type Pad {
    xid
    name
}
type Launch {
    xid
    name
    deploys
    launch_date
    from_pad
    uses_rocket
}

"""

def apply_schema(client: DgraphClient) -> None:
    client.alter(pydgraph.Operation(schema=SCHEMA))

def get_client(settings: Settings) -> DgraphClient:
    return pydgraph.open(settings.dgraph_uri)

def seed_fixture(client: DgraphClient) -> dict[str, int]:
    """Load the opt-in example graph using stable fixture xids."""
    nodes = {
        "agency_demo": {"dgraph.type": "Agency", "name": "Demo agency"},
        "rocket_demo": {"dgraph.type": "Rocket", "name": "Demo rocket"},
        "launch_demo": {
            "dgraph.type": "Launch",
            "name": "Demo launch",
            "launch_date": "2026-11-14T12:00:00Z",
        },
        "pad_demo": {"dgraph.type": "Pad", "name": "Demo pad"},
        "satellite_demo": {"dgraph.type": "Satellite", "name": "Demo satellite"},
        "constellation_demo": {
            "dgraph.type": "Constellation",
            "name": "Demo constellation",
        },
        "user_demo": {
            "dgraph.type": "User",
            "name": "Demo user",
            "username": "observer_demo",
        },
    }
    edges = (
        ("agency_demo", "manufactures", "rocket_demo"),
        ("agency_demo", "conducts", "launch_demo"),
        ("launch_demo", "uses_rocket", "rocket_demo"),
        ("launch_demo", "from_pad", "pad_demo"),
        ("launch_demo", "deploys", "satellite_demo"),
        ("satellite_demo", "member_of", "constellation_demo"),
        ("user_demo", "follows", "satellite_demo"),
    )
    txn = client.txn()
    try:
        ids = json.dumps(list(nodes))
        rows = json.loads(
            txn.query(f"{{ fixture(func: eq(xid, {ids})) {{ uid xid }} }}", timeout=10).json
        )["fixture"]
        existing = {row["xid"]: row["uid"] for row in rows}
        if len(existing) != len(rows):
            raise ValueError("Duplicate Dgraph fixture xid")

        for xid, node in nodes.items():
            node.update(uid=existing.get(xid, f"_:{xid}"), xid=xid)
        for source, predicate, target in edges:
            nodes[source][predicate] = [{"uid": nodes[target]["uid"]}]
        txn.mutate(set_obj=list(nodes.values()), commit_now=True, timeout=10)
    finally:
        txn.discard(timeout=10)
    return {"fixture_nodes": len(nodes), "fixture_edges": len(edges)}
