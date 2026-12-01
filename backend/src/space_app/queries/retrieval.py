"""Retrieve and filter the passages used to answer catalog questions."""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING

from ..config import Settings

if TYPE_CHECKING:
    from chromadb.api.models.Collection import Collection
    from chromadb.api.types import Where
    from sentence_transformers import SentenceTransformer

PASSAGE_LIMIT = 5
MAX_DISTANCE = 0.44
NO_INFORMATION = "I couldn't find information about that in the catalog. Try the catalog search."


@dataclass(frozen=True)
class Passage:
    collection: str
    chunk_id: str
    mongo_id: str
    entity_type: str
    text: str
    distance: float


@dataclass(frozen=True)
class RetrievalResult:
    passages: list[Passage]
    message: str | None


def rank_passages(
    question: str,
    collections: Mapping[str, Collection],
    model: SentenceTransformer,
    *,
    where: Where | None = None,
) -> list[Passage]:
    """Query each collection once and merge the candidates by cosine distance."""
    question = question.strip()
    if not question:
        raise ValueError("Enter a question to search the catalog")

    from ..stores import chroma

    embedding = chroma.embed_texts(model, [question])
    candidates = []
    for name, collection in collections.items():
        result = collection.query(
            query_embeddings=embedding,
            n_results=PASSAGE_LIMIT,
            where=where,
            include=["documents", "metadatas", "distances"],
        )
        for chunk_id, text, metadata, distance in zip(
            result["ids"][0],
            result["documents"][0],
            result["metadatas"][0],
            result["distances"][0],
            strict=True,
        ):
            if text and metadata and metadata.get("mongo_id") and metadata.get("entity_type"):
                candidates.append(
                    Passage(
                        collection=name,
                        chunk_id=chunk_id,
                        mongo_id=metadata["mongo_id"],
                        entity_type=metadata["entity_type"],
                        text=text,
                        distance=distance,
                    )
                )

    unique = {}
    for passage in sorted(
        candidates, key=lambda item: (item.distance, item.collection, item.chunk_id)
    ):
        unique.setdefault(" ".join(passage.text.casefold().split()), passage)
    return list(unique.values())


def retrieve(
    question: str,
    collections: Mapping[str, Collection],
    model: SentenceTransformer,
    *,
    where: Where | None = None,
    max_distance: float = MAX_DISTANCE,
) -> RetrievalResult:
    """Return at most five relevant passages or the no-information message."""
    if not 0 <= max_distance <= 2:
        raise ValueError("Cosine distance cutoff must be between 0 and 2")
    ranked = rank_passages(question, collections, model, where=where)
    passages = [passage for passage in ranked if passage.distance <= max_distance][:PASSAGE_LIMIT]
    return RetrievalResult(passages, message=None if passages else NO_INFORMATION)


def main() -> None:
    from ..stores import chroma

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("question")
    parser.add_argument("--offline", action="store_true", help="use the cached model only")
    parser.add_argument("--entity-type")
    parser.add_argument("--orbit")
    parser.add_argument("--provider")
    parser.add_argument("--launch-year", type=int)
    args = parser.parse_args()
    filters = [
        {key: value}
        for key, value in vars(args).items()
        if key in ("entity_type", "orbit", "provider", "launch_year") and value is not None
    ]
    where = None
    if filters:
        where = filters[0] if len(filters) == 1 else {"$and": filters}

    collections = chroma.get_collections(chroma.get_client(Settings()))
    model = chroma.load_model(offline=args.offline)
    print(json.dumps(asdict(retrieve(args.question, collections, model, where=where)), indent=2))


if __name__ == "__main__":
    main()
