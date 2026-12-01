"""Synchronize the MongoDB catalog projection in Dgraph."""

import json
from collections import defaultdict
from datetime import timezone

from pydgraph import DgraphClient
from pymongo.database import Database

from ..stores.mongo import constellation_id


COLLECTION_TYPES = {
    "agencies": "Agency",
    "rockets": "Rocket",
    "launches": "Launch",
    "pads": "Pad",
    "satellites": "Satellite",
}
CATALOG_PREDICATES = (
    "manufactures", "conducts", "uses_rocket", "from_pad",
    "deploys", "member_of", "operates",
)
DGRAPH_TIMEOUT = 30


def _read_catalog(mongo_db: Database) -> tuple[dict, dict]:
    catalog = {
        collection: list(mongo_db[collection].find({}))
        for collection in COLLECTION_TYPES
    }
    nodes = {
        doc["_id"]: {"dgraph.type": node_type, "name": doc.get("name")}
        for collection, node_type in COLLECTION_TYPES.items()
        for doc in catalog[collection]
    }
    edges = defaultdict(set)

    def link(source: str | None, predicate: str, target: str | None) -> None:
        if source in nodes and target in nodes:
            edges[source, predicate].add(target)

    # Explicit constellation records can supply an ID and an operator reference.
    constellations = {
        doc["name"]: doc for doc in mongo_db["constellations"].find({})
    }
    satellites_by_norad = {}
    for satellite in catalog["satellites"]:
        xid = satellite["_id"]
        satellites_by_norad[satellite["norad_id"]] = xid
        name = satellite.get("constellation")
        if name:
            constellation = constellations.get(name, {})
            constellation_xid = constellation.get(
                "_id", constellation_id(name)
            )
            nodes[constellation_xid] = {"dgraph.type": "Constellation", "name": name}
            operator_xid = (constellation.get("operator") or {}).get("_id")
            link(operator_xid, "operates", constellation_xid)
            link(xid, "member_of", constellation_xid)

    for rocket in catalog["rockets"]:
        link((rocket.get("manufacturer") or {}).get("_id"), "manufactures", rocket["_id"])

    for launch in catalog["launches"]:
        xid = launch["_id"]
        net = launch.get("net")
        nodes[xid]["launch_date"] = net.astimezone(timezone.utc).isoformat() if net else None
        link((launch.get("provider") or {}).get("_id"), "conducts", xid)
        link(xid, "uses_rocket", (launch.get("rocket") or {}).get("_id"))
        link(xid, "from_pad", (launch.get("pad") or {}).get("_id"))
        for norad_id in launch.get("deployed_norad_ids", []):
            link(xid, "deploys", satellites_by_norad.get(norad_id))

    return nodes, edges


def run(mongo_db: Database, dgraph_client: DgraphClient) -> dict[str, int]:
    """Upsert catalog and user nodes, then reconcile catalog edges."""
    nodes, edges = _read_catalog(mongo_db)
    users = {
        user["_id"]: {
            "dgraph.type": "User",
            "name": user.get("display_name"),
            "username": user["username"],
        }
        for user in mongo_db["users"].find({}, {"display_name": 1, "username": 1})
    }
    records = {**nodes, **users}
    edge_fields = " ".join(f"{predicate} {{ uid }}" for predicate in CATALOG_PREDICATES)
    fields = f"uid xid name launch_date {edge_fields}"
    lookup = (
        f"current(func: eq(xid, {json.dumps(list(records), ensure_ascii=False)})) {{ {fields} }}"
        if records else ""
    )
    query = f"{{ managed(func: has(catalog_managed)) {{ {fields} }} {lookup} }}"

    txn = dgraph_client.txn()
    try:
        result = json.loads(txn.query(query, timeout=DGRAPH_TIMEOUT).json)
        existing = {}
        for row in result.get("managed", []) + result.get("current", []):
            xid = row["xid"]
            if xid in existing and existing[xid]["uid"] != row["uid"]:
                raise ValueError(f"Multiple Dgraph nodes have xid {xid!r}")
            existing[xid] = row

        uids = {
            xid: existing.get(xid, {}).get("uid", f"_:catalog_{index}")
            for index, xid in enumerate(records)
        }
        writes = {}
        deletes = []
        removed_edges = 0
        for xid, record in records.items():
            writes[xid] = {"uid": uids[xid], "xid": xid}
            if xid in nodes:
                writes[xid]["catalog_managed"] = True
            for field, value in record.items():
                if value is not None:
                    writes[xid][field] = value
                elif field in existing.get(xid, {}):
                    deletes.append({"uid": uids[xid], field: None})

        for (source, predicate), targets in edges.items():
            writes[source][predicate] = [{"uid": uids[xid]} for xid in sorted(targets)]

        for xid, row in existing.items():
            if xid in users:
                continue
            for predicate in CATALOG_PREDICATES:
                wanted = {uids[target] for target in edges.get((xid, predicate), ())}
                for related in row.get(predicate, []):
                    if related["uid"] not in wanted:
                        deletes.append({"uid": row["uid"], predicate: related})
                        removed_edges += 1

        if writes or deletes:
            txn.mutate(
                set_obj=list(writes.values()) or None,
                del_obj=deletes or None,
                commit_now=True,
                timeout=DGRAPH_TIMEOUT,
            )
    finally:
        txn.discard(timeout=DGRAPH_TIMEOUT)

    return {
        "catalog_nodes": len(nodes),
        "catalog_edges": sum(map(len, edges.values())),
        "graph_users": len(users),
        "stale_edges_removed": removed_edges,
    }
