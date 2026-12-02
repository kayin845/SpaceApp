"""Index fact sheets from tracked satellites and constellation catalog summaries."""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterator
from datetime import date, datetime, timezone
from hashlib import sha256

from chromadb.api.models.Collection import Collection
from pymongo.database import Database
from sentence_transformers import SentenceTransformer

from ..config import Settings
from ..stores import chroma, mongo, pipelines
from .index_sync import sync_documents

ISS_NORAD_ID = 25544
ISS_REFERENCE = "https://www.nasa.gov/reference/international-space-station/"


def _sheet(
    mongo_id: str, entity_type: str, lines: list[str], as_of: date, **fields
) -> tuple[str, str, dict]:
    text = "\n".join([*lines, f"Catalog snapshot as of {as_of.isoformat()}."])
    chunk_id = f"fact:{entity_type}:{mongo_id}"
    return chunk_id, text, {
        "mongo_id": mongo_id,
        "entity_type": entity_type,
        "chunk_id": chunk_id,
        "as_of": as_of.isoformat(),
        "content_hash": sha256(text.encode("utf-8")).hexdigest(),
        **fields,
    }


def _catalog_sheets(mongo_db: Database, as_of: date) -> Iterator[tuple[str, str, dict]]:
    for row in mongo_db.satellites.find({"tracked": True}):
        name = row.get("name") or row["_id"]
        lines = [f"{name} is a tracked satellite in the space catalog."]
        fields = {}
        if row.get("norad_id") == ISS_NORAD_ID:
            lines = [
                "The ISS, or International Space Station, is a research laboratory in "
                "low Earth orbit where astronauts conduct experiments in microgravity.",
                f"The satellite catalog lists it as {name}.",
            ]
            fields["reference_url"] = ISS_REFERENCE
        if norad_id := row.get("norad_id"):
            lines.append(f"NORAD catalog number {norad_id}.")
        if launched := row.get("launch_date"):
            lines.append(f"Catalog launch date {launched.date().isoformat()}.")
            fields["launch_year"] = launched.year
        if orbit := (row.get("orbit") or {}).get("class"):
            lines.append(f"Catalog orbit class {orbit}.")
            fields["orbit"] = orbit
        if constellation := row.get("constellation"):
            lines.append(f"It belongs to the {constellation} constellation.")
        yield _sheet(row["_id"], "satellite", lines, as_of, **fields)

    entries = {doc["name"]: doc["_id"] for doc in mongo_db.constellations.find({})}
    summary_pipeline = [{"$match": {"tracked": True}}, *pipelines.constellation_summary()]
    for summary in mongo_db.satellites.aggregate(summary_pipeline):
        name = summary["_id"]
        if not name:
            continue
        mongo_id = entries.get(name)
        if mongo_id is None:
            mongo_id = mongo.constellation_id(name)
            mongo_db.constellations.update_one(
                {"_id": mongo_id}, {"$setOnInsert": {"name": name}}, upsert=True
            )
        lines = [
            f"{name} is a satellite constellation.",
            f"The catalog lists {summary['satellites']} tracked satellites that have not decayed.",
            f"{summary['operational']} are marked operational in the catalog.",
        ]
        yield _sheet(mongo_id, "constellation", lines, as_of)


def run(
    mongo_db: Database, collection: Collection, model: SentenceTransformer, as_of: date
) -> dict[str, int]:
    summary = sync_documents(collection, model, _catalog_sheets(mongo_db, as_of))
    return {"sheets": summary.pop("chunks"), **summary}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="use the cached model only")
    parser.add_argument("--as-of", type=date.fromisoformat)
    args = parser.parse_args()
    settings = Settings()
    collection = chroma.get_collections(chroma.get_client(settings))["fact_sheets"]
    model = chroma.load_model(offline=args.offline)
    db = mongo.get_db(settings)
    try:
        print(json.dumps(run(db, collection, model, args.as_of or datetime.now(timezone.utc).date())))
    finally:
        db.client.close()


if __name__ == "__main__":
    main()
