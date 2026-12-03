"""Dgraph catalog queries."""

import json
import re
from time import monotonic

import grpc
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
PATH_TIMEOUT = 5.0
CATALOG_TYPES = ("Agency", "Rocket", "Launch", "Pad", "Satellite", "Constellation")
ENTITY_FIELDS = "uid xid name types: dgraph.type launch_date catalog_managed"
_CATALOG_FILTER = " OR ".join(f"type({kind})" for kind in CATALOG_TYPES)

ENTITY_SEARCH = f"""
query EntitySearch($name: string, $exact: string) {{
  candidates as var(func: allofterms(name, $name)) @filter(has(xid) AND ({_CATALOG_FILTER}))
  exact(func: uid(candidates), orderasc: name, first: {SEARCH_LIMIT + 1}) @filter(regexp(name, $exact)) {{
    {ENTITY_FIELDS}
  }}
  matches(func: uid(candidates), orderasc: name, first: {SEARCH_LIMIT + 1}) {{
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

SATELLITE_FOLLOW = """
query SatelliteFollow($user: string, $satellite: string) {
  user(func: eq(xid, $user), first: 2) @filter(type(User)) {
    uid
    selected: follows @filter(eq(xid, $satellite) AND type(Satellite)) { uid }
  }
  satellite(func: eq(xid, $satellite), first: 2) @filter(type(Satellite)) { uid }
}
"""

FOLLOWED_SATELLITES = """
query FollowedSatellites($user: string) {
  user(func: eq(xid, $user), first: 2) @filter(type(User)) {
    uid
    follows (orderasc: name) @filter(type(Satellite)) { xid name }
  }
}
"""

PATH_ENDPOINTS = """
query PathEndpoints($from: string, $to: string) {
  source(func: eq(xid, $from), first: 2) { uid types: dgraph.type }
  target(func: eq(xid, $to), first: 2) { uid types: dgraph.type }
}
"""

_PATH_RELATIONS = {
    f"{prefix}{predicate}": (predicate, direction, label)
    for predicate, (outgoing, incoming) in RELATIONSHIP_LABELS.items()
    if predicate != "follows"
    for prefix, direction, label in (("", "outgoing", outgoing), ("~", "incoming", incoming))
}
_PATH_FIELDS = "\n    ".join(_PATH_RELATIONS)
SHORTEST_PATH = f"""
query RelationshipPath($source: string, $target: string) {{
  A as var(func: uid($source))
  B as var(func: uid($target))
  P as shortest(from: uid(A), to: uid(B)) {{
    {_PATH_FIELDS}
  }}
  entities(func: uid(P)) {{ {ENTITY_FIELDS} }}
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


class InvalidPathEndpointsError(ValueError):
    """A path needs two distinct catalog entities."""


class PathResponseError(ValueError):
    """Dgraph did not return a complete, ordered path."""


def _query(client: DgraphClient, query: str, variables: dict[str, str]) -> dict:
    txn = client.txn(read_only=True)
    try:
        return json.loads(txn.query(query, variables=variables, timeout=5).json)
    finally:
        txn.discard(timeout=5)


def _follow_nodes(result: dict) -> tuple[dict, dict] | None:
    users, satellites = result["user"], result["satellite"]
    if len(users) > 1 or len(satellites) > 1:
        raise DuplicateEntityError("A follow endpoint has a duplicate catalog ID.")
    return (users[0], satellites[0]) if users and satellites else None


def satellite_following(client: DgraphClient, user_xid: str, satellite_xid: str) -> bool | None:
    result = _query(client, SATELLITE_FOLLOW, {"$user": user_xid, "$satellite": satellite_xid})
    nodes = _follow_nodes(result)
    return bool(nodes[0].get("selected")) if nodes is not None else None


def followed_satellites(client: DgraphClient, user_xid: str) -> list[dict] | None:
    """FR-23: the satellites a user follows, by name. None if the user is not in the graph."""
    users = _query(client, FOLLOWED_SATELLITES, {"$user": user_xid})["user"]
    if len(users) > 1:
        raise DuplicateEntityError("The account has a duplicate catalog ID.")
    if not users:
        return None
    return [
        {"xid": row["xid"], "name": row.get("name") or row["xid"]}
        for row in users[0].get("follows", [])
        if row.get("xid")
    ]


def set_satellite_follow(
    client: DgraphClient, user_xid: str, satellite_xid: str, *, following: bool
) -> bool:
    """Set the requested edge state. Return false if either node has not been synced."""
    with client.begin(timeout=5) as txn:
        result = json.loads(txn.query(
            SATELLITE_FOLLOW, variables={"$user": user_xid, "$satellite": satellite_xid}, timeout=5
        ).json)
        nodes = _follow_nodes(result)
        if nodes is None:
            return False

        user, satellite = nodes
        if bool(user.get("selected")) != following:
            edge = {"uid": user["uid"], "follows": [{"uid": satellite["uid"]}]}
            if following:
                txn.mutate(set_obj=edge, commit_now=True, timeout=5)
            else:
                txn.mutate(del_obj=edge, commit_now=True, timeout=5)
    return True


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
    escaped = re.escape(name).replace("/", r"\/")
    result = _query(client, ENTITY_SEARCH, {"$name": name, "$exact": f"/^{escaped}$/i"})
    matches = list({row["uid"]: row for row in result["exact"] + result["matches"]}.values())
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


def shortest_path(client: DgraphClient, from_xid: str, to_xid: str) -> dict | None:
    if from_xid == to_xid:
        raise InvalidPathEndpointsError("Choose two different catalog entities.")

    deadline = monotonic() + PATH_TIMEOUT
    try:
        with client.begin(read_only=True) as txn:
            endpoints = json.loads(txn.query(
                PATH_ENDPOINTS, variables={"$from": from_xid, "$to": to_xid}, timeout=PATH_TIMEOUT
            ).json)
            source, target = endpoints["source"], endpoints["target"]
            if len(source) > 1 or len(target) > 1:
                raise DuplicateEntityError("A path endpoint has a duplicate catalog ID.")
            if not source or not target:
                return None
            if any(set(row.get("types", ())).isdisjoint(CATALOG_TYPES) for row in (source[0], target[0])):
                raise InvalidPathEndpointsError("Both selections must be catalog entities.")

            source_uid, target_uid = source[0]["uid"], target[0]["uid"]
            if source_uid == target_uid:
                raise InvalidPathEndpointsError("Choose two different catalog entities.")
            remaining = deadline - monotonic()
            if remaining <= 0:
                raise TimeoutError("Dgraph shortest-path query timed out.")
            result = json.loads(txn.query(
                SHORTEST_PATH, variables={"$source": source_uid, "$target": target_uid}, timeout=remaining
            ).json)
    except grpc.RpcError as exc:
        if exc.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
            raise TimeoutError("Dgraph shortest-path query timed out.") from exc
        raise

    if not result.get("_path_"):
        return {"status": "disconnected", "nodes": [], "edges": []}

    return _ordered_path(result, source_uid, target_uid)


def _ordered_path(result: dict, source_uid: str, target_uid: str) -> dict:
    entities = {row["uid"]: _entity(row) for row in result.get("entities", []) if row.get("xid")}
    current = result["_path_"][0]
    if not isinstance(current, dict) or current.get("uid") != source_uid or source_uid not in entities:
        raise PathResponseError("The path is missing its source entity.")

    nodes = [entities[source_uid]]
    edges = []
    while (hop := next(((name, child) for name, child in current.items() if name in _PATH_RELATIONS), None)):
        relation, current = hop
        if isinstance(current, list):
            if len(current) != 1:
                raise PathResponseError("The shortest path contained multiple next nodes.")
            current = current[0]
        if not isinstance(current, dict) or current.get("uid") not in entities:
            raise PathResponseError("The path is missing an intermediate entity.")
        neighbour = entities[current["uid"]]
        predicate, direction, label = _PATH_RELATIONS[relation]
        edges.append({
            "from_xid": nodes[-1]["xid"],
            "to_xid": neighbour["xid"],
            "predicate": predicate,
            "direction": direction,
            "label": label,
        })
        nodes.append(neighbour)

    if nodes[-1]["uid"] != target_uid:
        raise PathResponseError("The path is missing its destination entity.")
    return {"status": "connected", "nodes": nodes, "edges": edges}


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
