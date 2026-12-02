"""Create, read, update and delete a disposable fixture in every store (SCRUM-67).

    python -m space_app.workers.crud_demo --out evidence/crud_demo.json

Writes go through the store modules (the administrative path); reads go through the
same JSON API routes and query functions the web client uses. Every id is
disposable and the run ends by checking that nothing is left behind.
"""

from __future__ import annotations

import argparse
import json
import os
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient
from pymongo.database import Database
from pymongo.errors import WriteError

from ..config import Settings
from ..queries import graph
from ..stores import dgraph, mongo
from .schema_evidence import git_commit

SAT_ID, NORAD = "sat_999999101", 999999101
PAD_ID = "pad_999999101"
CONSTELLATION_ID = "constellation_demo_crud"
CHUNK_ID = "demo:crud:0"
DEMO_USER = "user_ana"


class Recorder:
    def __init__(self) -> None:
        self.steps: list[dict] = []

    def add(self, store: str, operation: str, via: str, result, ok: bool) -> None:
        self.steps.append({"store": store, "operation": operation, "via": via,
                           "result": result, "ok": bool(ok)})


# ---------------------------------------------------------------- MongoDB
def mongo_crud(db: Database, api: TestClient, rec: Recorder) -> None:
    satellite = {"_id": SAT_ID, "norad_id": NORAD, "name": "DEMO CRUD SAT", "tracked": False,
                 "status": "unknown", "match_status": "unmatched", "orbit": {"class": "LEO"}}
    db.satellites.insert_one(satellite)
    rec.add("mongodb", "create satellite", "satellites.insert_one", SAT_ID, True)

    response = api.get(f"/api/satellites/{SAT_ID}")
    rec.add("mongodb", "read satellite", f"GET /api/satellites/{SAT_ID}",
            {"status": response.status_code, "name": response.json().get("name")},
            response.status_code == 200 and response.json().get("name") == "DEMO CRUD SAT")

    db.satellites.update_one({"_id": SAT_ID}, {"$set": {"name": "DEMO CRUD SAT RENAMED"}})
    renamed = api.get(f"/api/satellites/{SAT_ID}").json().get("name")
    rec.add("mongodb", "update satellite name", "satellites.update_one + GET", renamed,
            renamed == "DEMO CRUD SAT RENAMED")

    try:
        db.satellites.update_one({"_id": SAT_ID}, {"$set": {"tracked": "yes"}})
        rec.add("mongodb", "invalid update rejected", "validator", "accepted", False)
    except WriteError as exc:
        rec.add("mongodb", "invalid update rejected", "validator", f"code {exc.code}", exc.code == 121)

    db.pads.insert_one({"_id": PAD_ID, "name": "Demo CRUD pad",
                        "location": {"type": "Point", "coordinates": [-80.55, 28.45]}})
    near = api.get("/api/pads/near", params={"lat": 28.45, "lon": -80.55, "radius_km": 1}).json()
    rec.add("mongodb", "create + geo read pad", "insert_one + GET /api/pads/near",
            [p["_id"] for p in near], any(p["_id"] == PAD_ID for p in near))

    db.satellites.delete_one({"_id": SAT_ID})
    db.pads.delete_one({"_id": PAD_ID})
    gone = api.get(f"/api/satellites/{SAT_ID}").status_code
    rec.add("mongodb", "delete satellite and pad", "delete_one + GET", f"GET -> {gone}", gone == 404)


# ---------------------------------------------------------------- Dgraph
def dgraph_crud(api: TestClient, rec: Recorder) -> None:
    with closing(dgraph.get_client(Settings())) as client:
        client.txn().mutate(set_obj=[
            {"uid": "_:sat", "dgraph.type": "Satellite", "xid": SAT_ID, "name": "DEMO CRUD SAT",
             "member_of": [{"uid": "_:const", "dgraph.type": "Constellation",
                            "xid": CONSTELLATION_ID, "name": "Demo CRUD constellation"}]},
        ], commit_now=True)
        rec.add("dgraph", "create node + member_of edge", "mutation set", [SAT_ID, CONSTELLATION_ID], True)

        body = api.get(f"/api/graph/neighbours/{SAT_ID}").json()
        labels = [g["label"] for g in body.get("groups", [])]
        rec.add("dgraph", "read neighbours", f"GET /api/graph/neighbours/{SAT_ID}", labels,
                "Belongs to constellation" in labels)

        uid = body["entity"]["uid"]
        client.txn().mutate(set_obj={"uid": uid, "name": "DEMO CRUD SAT RENAMED"}, commit_now=True)
        renamed = api.get(f"/api/graph/neighbours/{SAT_ID}").json()["entity"]["name"]
        rec.add("dgraph", "update node name", "mutation set by uid", renamed, renamed == "DEMO CRUD SAT RENAMED")

        graph.set_satellite_follow(client, DEMO_USER, SAT_ID, following=True)
        followed = [s["xid"] for s in api.get("/api/users/ana/follows").json()["satellites"]]
        rec.add("dgraph", "create follows edge", "set_satellite_follow + GET /api/users/ana/follows",
                SAT_ID in followed, SAT_ID in followed)
        graph.set_satellite_follow(client, DEMO_USER, SAT_ID, following=False)
        followed = [s["xid"] for s in api.get("/api/users/ana/follows").json()["satellites"]]
        rec.add("dgraph", "delete follows edge", "set_satellite_follow(following=False)",
                SAT_ID not in followed, SAT_ID not in followed)

        _delete_dgraph_fixture(client)
        gone = api.get(f"/api/graph/neighbours/{SAT_ID}").status_code
        rec.add("dgraph", "delete nodes", "mutation delete", f"GET -> {gone}", gone == 404)


def _dgraph_fixture_uids(client) -> list[str]:
    txn = client.txn(read_only=True)
    try:
        rows = json.loads(txn.query(
            f'{{ n(func: eq(xid, ["{SAT_ID}", "{CONSTELLATION_ID}"])) {{ uid }} }}').json)["n"]
    finally:
        txn.discard()
    return [row["uid"] for row in rows]


def _delete_dgraph_fixture(client) -> None:
    uids = _dgraph_fixture_uids(client)
    if uids:
        client.txn().mutate(del_obj=[{"uid": uid} for uid in uids], commit_now=True)


# ---------------------------------------------------------------- ChromaDB
def chroma_crud(rec: Recorder) -> None:
    try:
        from ..queries import retrieval
        from ..stores import chroma
    except ImportError:
        rec.add("chromadb", "all", "-", "Not run: the chroma extra is not installed", False)
        return

    collection = chroma.get_collections(chroma.get_client(Settings()))["catalog_text"]
    model = chroma.load_model(offline=True)
    text = "Satellite | DEMO CRUD SAT\nA disposable fixture created by the CRUD demonstration."
    metadata = {"mongo_id": SAT_ID, "entity_type": "satellite", "chunk_id": CHUNK_ID}
    collection.upsert(ids=[CHUNK_ID], documents=[text], metadatas=[metadata],
                      embeddings=chroma.embed_texts(model, [text]))
    rec.add("chromadb", "create chunk", "catalog_text.upsert", CHUNK_ID, True)

    found = retrieval.retrieve("disposable fixture created by the CRUD demonstration",
                               {"catalog_text": collection}, model)
    top = found.passages[0].chunk_id if found.passages else None
    rec.add("chromadb", "read by similarity", "retrieval.retrieve (the Ask retriever)",
            {"top_chunk": top, "distance": round(found.passages[0].distance, 3) if found.passages else None},
            top == CHUNK_ID)

    updated = text.replace("A disposable fixture", "An updated disposable fixture")
    collection.upsert(ids=[CHUNK_ID], documents=[updated], metadatas=[metadata],
                      embeddings=chroma.embed_texts(model, [updated]))
    stored = collection.get(ids=[CHUNK_ID])["documents"]
    rec.add("chromadb", "update chunk", "catalog_text.upsert + get", stored[0][:60] if stored else None,
            bool(stored) and "updated" in stored[0])

    collection.delete(ids=[CHUNK_ID])
    left = collection.get(ids=[CHUNK_ID])["ids"]
    rec.add("chromadb", "delete chunk", "catalog_text.delete + get", left, left == [])


def _chroma_leftovers() -> int:
    try:
        from ..stores import chroma
    except ImportError:
        return 0
    collection = chroma.get_collections(chroma.get_client(Settings()))["catalog_text"]
    return len(collection.get(ids=[CHUNK_ID])["ids"])


# ---------------------------------------------------------------- run
def cleanup(db: Database) -> dict:
    db.satellites.delete_one({"_id": SAT_ID})
    db.pads.delete_one({"_id": PAD_ID})
    with closing(dgraph.get_client(Settings())) as client:
        _delete_dgraph_fixture(client)
        graph_left = len(_dgraph_fixture_uids(client))
    return {
        "mongodb": db.satellites.count_documents({"_id": SAT_ID}) + db.pads.count_documents({"_id": PAD_ID}),
        "dgraph": graph_left,
        "chromadb": _chroma_leftovers(),
    }


def run(db: Database) -> dict:
    from ..api.main import app

    rec = Recorder()
    cleanup(db)  # a previous interrupted run
    with TestClient(app) as api:
        mongo_crud(db, api, rec)
        dgraph_crud(api, rec)
        chroma_crud(rec)
    rec.add("cassandra", "all", "-", "Not run: the Cassandra tracking layer is not implemented yet", False)
    leftovers = cleanup(db)
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "commit": git_commit(),
        "steps": rec.steps,
        "passed": sum(step["ok"] for step in rec.steps),
        "total": len(rec.steps),
        "cleanup_leftovers": leftovers,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, help="write the JSON report here")
    args = parser.parse_args()
    os.environ.setdefault("ASK_WARM_UP", "0")  # the demo never calls the language model
    db = mongo.get_db(Settings())
    try:
        report = run(db)
    finally:
        db.client.close()
    text = json.dumps(report, indent=2, default=str)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text, encoding="utf-8")
    for step in report["steps"]:
        print(f"{'PASS' if step['ok'] else '----'} {step['store']:<9} {step['operation']:<30} {step['via']}")
    print(f"{report['passed']}/{report['total']} steps passed; cleanup leftovers: {report['cleanup_leftovers']}")


if __name__ == "__main__":
    main()
