"""Dgraph catalog queries."""

import json

from pydgraph import DgraphClient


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


def rocket_deployments(client: DgraphClient, rocket_xid: str) -> dict | None:
    """Return unique satellites, their launch provenance and Dgraph-side counts."""
    txn = client.txn(read_only=True)
    try:
        response = txn.query(
            ROCKET_DEPLOYMENTS, variables={"$rocket": rocket_xid}, timeout=5
        )
        result = json.loads(response.json)
    finally:
        txn.discard(timeout=5)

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
