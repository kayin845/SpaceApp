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

def seed_fixture(client: DgraphClient) -> None:
    pass
