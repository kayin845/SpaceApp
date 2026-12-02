"""Synchronize MongoDB catalog descriptions into Chroma's catalog_text collection."""

from __future__ import annotations

import argparse
import json
from collections.abc import Iterable, Iterator
from hashlib import sha256

from chromadb.api.models.Collection import Collection
from pymongo.database import Database
from sentence_transformers import SentenceTransformer
from transformers import PreTrainedTokenizerFast

from ..config import Settings
from ..stores import chroma, mongo

MAX_CHUNK_TOKENS = 220
OVERLAP_TOKENS = 30
BATCH_SIZE = 64
COLLECTIONS = (("launches", "launch"), ("agencies", "agency"), ("rockets", "rocket"))


def chunk_description(
    tokenizer: PreTrainedTokenizerFast, header: str, description: str
) -> Iterator[str]:
    """Keep the original text and overlap by offsets in the source WordPieces."""
    header_size = len(tokenizer.encode(header, add_special_tokens=True, truncation=False))
    capacity = MAX_CHUNK_TOKENS - header_size
    if capacity <= OVERLAP_TOKENS:
        raise ValueError("Catalog context header leaves too little space for description chunks")

    offsets = tokenizer(
        description,
        add_special_tokens=False,
        return_offsets_mapping=True,
        truncation=False,
        verbose=False,
    )["offset_mapping"]
    start = 0
    while start < len(offsets):
        end = min(start + capacity, len(offsets))
        while end > start:
            text = f"{header}\n{description[offsets[start][0]:offsets[end - 1][1]]}"
            if len(tokenizer.encode(text, add_special_tokens=True, truncation=False)) <= MAX_CHUNK_TOKENS:
                break
            end -= 1
        if end == start or (end < len(offsets) and end - start <= OVERLAP_TOKENS):
            raise ValueError("Catalog description cannot fit in the chunk token budget")

        yield text
        if end == len(offsets):
            break
        start = end - OVERLAP_TOKENS


def _catalog_chunks(
    mongo_db: Database, model: SentenceTransformer
) -> Iterator[tuple[str, str, dict]]:
    for collection_name, entity_type in COLLECTIONS:
        for row in mongo_db[collection_name].find({}):
            mission = row.get("mission") or {}
            description = mission.get("description") if entity_type == "launch" else row.get("description")
            if not isinstance(description, str) or not description.strip():
                continue

            mongo_id = str(row["_id"])
            provider = (row.get("provider") or row.get("manufacturer") or {}).get("name")
            date = row.get("net")
            orbit = mission.get("orbit")
            metadata = {"mongo_id": mongo_id, "entity_type": entity_type}
            context = [entity_type.title(), row.get("name") or mongo_id]
            if provider:
                context.append(f"Provider {provider}")
                metadata["provider"] = provider
            if date:
                context.append(f"Date {date.date().isoformat()}")
                metadata.update(date=date.isoformat(), launch_year=date.year)
            if orbit:
                context.append(f"Orbit {orbit}")
                metadata["orbit"] = orbit
            header = " | ".join(" ".join(field.split()) for field in context)

            for index, text in enumerate(chunk_description(model.tokenizer, header, description)):
                chunk_id = f"{entity_type}:{mongo_id}:{index}"
                yield chunk_id, text, {
                    **metadata,
                    "chunk_id": chunk_id,
                    "content_hash": sha256(text.encode("utf-8")).hexdigest(),
                }


def sync_documents(
    collection: Collection,
    model: SentenceTransformer,
    documents: Iterable[tuple[str, str, dict]],
) -> dict[str, int]:
    """Upsert changed records, then remove records absent from the source."""
    existing = {}
    offset = 0
    while True:
        page = collection.get(limit=BATCH_SIZE, offset=offset, include=["metadatas"])
        existing.update(zip(page["ids"], page["metadatas"] or []))
        if len(page["ids"]) < BATCH_SIZE:
            break
        offset += len(page["ids"])

    seen = set()
    changed = []
    for chunk_id, text, metadata in documents:
        seen.add(chunk_id)
        previous = existing.get(chunk_id) or {}
        if previous != metadata:
            # Chroma merges metadata on upsert. Nulls clear fields removed from MongoDB.
            removed_fields = dict.fromkeys(previous.keys() - metadata.keys())
            changed.append((chunk_id, text, {**removed_fields, **metadata}))

    for start in range(0, len(changed), BATCH_SIZE):
        ids, texts, metadatas = zip(*changed[start:start + BATCH_SIZE])
        collection.upsert(
            ids=list(ids),
            documents=list(texts),
            metadatas=list(metadatas),
            embeddings=chroma.embed_texts(model, texts),
        )

    stale = sorted(existing.keys() - seen)
    for start in range(0, len(stale), BATCH_SIZE):
        collection.delete(ids=stale[start:start + BATCH_SIZE])

    return {
        "chunks": len(seen),
        "upserted": len(changed),
        "unchanged": len(seen) - len(changed),
        "deleted": len(stale),
    }


def run(
    mongo_db: Database, collection: Collection, model: SentenceTransformer
) -> dict[str, int]:
    return sync_documents(collection, model, _catalog_chunks(mongo_db, model))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="use the cached model only")
    args = parser.parse_args()
    settings = Settings()
    collection = chroma.get_collections(chroma.get_client(settings))["catalog_text"]
    model = chroma.load_model(offline=args.offline)
    mongo_db = mongo.get_db(settings)
    try:
        print(json.dumps(run(mongo_db, collection, model)))
    finally:
        mongo_db.client.close()


if __name__ == "__main__":
    main()
