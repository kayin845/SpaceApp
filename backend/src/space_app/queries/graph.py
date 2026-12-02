"""Dgraph catalog queries."""

import json

from pydgraph import DgraphClient


RELATIONSHIP_LABELS = {
    "manufactures": ("Manufactures", "Manufactured by"),
    "conducts": ("Conducts launches", "Conducted by"),
    "uses_rocket": ("Uses rocket", "Used by launches"),
    "from_pad": ("Launches from", "Launches from this pad"),
    "deploys": ("Deploys satellites", "Deployed by"),
    "member_of": ("Belongs to constellation", "Member satellites"),
    "operates": ("Operates constellations", "Operated by"),
    "follows": ("Follows", "Followed by"),
}
SEARCH_LIMIT = 50
ENTITY_FIELDS = "uid xid name types: dgraph.type launch_date catalog_managed"

ENTITY_SEARCH = f"""
query EntitySearch($name: string) {{
  matches(func: allofterms(name, $name), orderasc: name, first: {SEARCH_LIMIT + 1})
      @filter(has(xid) AND (type(Agency) OR type(Rocket) OR type(Launch)
        OR type(Pad) OR type(Satellite) OR type(Constellation))) {{
    {ENTITY_FIELDS}
  }}
}}
"""

_NEIGHBOUR_FIELDS = "\n    ".join(
    f"{prefix}{predicate} {{ {ENTITY_FIELDS} }}"
    for predicate in RELATIONSHIP_LABELS
    for prefix in ("", "~")
)
NEIGHBOURS = f"""
query Neighbours($id: string) {{
  entity(func: eq(xid, $id), first: 2) {{
    {ENTITY_FIELDS}
    {_NEIGHBOUR_FIELDS}
  }}
}}
"""

ROCKET_DEPLOYMENTS = """
query RocketDeployments($rocket: string) {
  rocket(func: eq(xid, $rocket)) @filter(type(Rocket)) {
    xid
    name
    launches: ~uses_rocket @filter(type(Launch)) {
      xid
      name
      launch_date
      deployment_count: count(deploys)
      satellites: deploys {
        deployed as uid
        xid
        name
      }
    }
  }
  totals(func: uid(deployed)) {
    satellite_count: count(uid)
  }
}
"""


class DuplicateEntityError(ValueError):
    """A catalog identifier resolves to more than one graph node."""


def _query(client: DgraphClient, query: str, variables: dict[str, str]) -> dict:
    txn = client.txn(read_only=True)
    try:
        return json.loads(txn.query(query, variables=variables, timeout=5).json)
    finally:
        txn.discard(timeout=5)


def _entity(row: dict) -> dict:
    return {
        "uid": row["uid"],
        "xid": row["xid"],
        "name": row.get("name") or row["xid"],
        "type": next(iter(row.get("types", [])), "Entity"),
        "launch_date": row.get("launch_date"),
        "catalog_managed": row.get("catalog_managed", False),
    }


def search_entities(client: DgraphClient, name: str) -> dict:
    matches = _query(client, ENTITY_SEARCH, {"$name": name})["matches"]
    return {
        "matches": [_entity(row) for row in matches[:SEARCH_LIMIT]],
        "has_more": len(matches) > SEARCH_LIMIT,
    }


def neighbours(client: DgraphClient, xid: str) -> dict | None:
    entities = _query(client, NEIGHBOURS, {"$id": xid})["entity"]
    if not entities:
        return None
    if len(entities) > 1:
        raise DuplicateEntityError(xid)

    focus = entities[0]
    groups = []
    for predicate, (outgoing, incoming) in RELATIONSHIP_LABELS.items():
        for key, direction, label in (
            (predicate, "outgoing", outgoing), (f"~{predicate}", "incoming", incoming)
        ):
            nodes = [_entity(row) for row in focus.get(key, []) if row.get("xid")]
            if nodes:
                groups.append({
                    "predicate": predicate,
                    "direction": direction,
                    "label": label,
                    "nodes": sorted(nodes, key=lambda node: (node["name"].casefold(), node["xid"])),
                })
    return {"entity": _entity(focus), "groups": groups}


def rocket_deployments(client: DgraphClient, rocket_xid: str) -> dict | None:
    """Return unique satellites, their launch provenance and Dgraph-side counts."""
    result = _query(client, ROCKET_DEPLOYMENTS, {"$rocket": rocket_xid})
    rockets = result["rocket"]
    if not rockets:
        return None
    if len(rockets) != 1:
        raise ValueError(f"Multiple Dgraph rockets have xid {rocket_xid!r}")

    rocket = rockets[0]
    launches = []
    satellites = {}
    for launch in sorted(
        rocket.get("launches", []),
        key=lambda item: (item.get("launch_date", ""), item["xid"]),
        reverse=True,
    ):
        provenance = {
            "xid": launch["xid"],
            "name": launch.get("name"),
            "launch_date": launch.get("launch_date"),
        }
        launches.append({**provenance, "deployment_count": launch.get("deployment_count", 0)})
        for satellite in launch.get("satellites", []):
            row = satellites.setdefault(
                satellite["xid"],
                {"xid": satellite["xid"], "name": satellite.get("name"), "launches": []},
            )
            row["launches"].append(provenance)

    return {
        "rocket": {"xid": rocket["xid"], "name": rocket.get("name")},
        "satellite_count": result["totals"][0]["satellite_count"] if result["totals"] else 0,
        "launches": launches,
        "satellites": sorted(satellites.values(), key=lambda row: (row["name"] or "", row["xid"])),
    }
