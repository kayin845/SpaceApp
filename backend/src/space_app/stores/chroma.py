"""Shared embedding model and Chroma collections for catalog search."""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from functools import lru_cache
from threading import Lock

import chromadb
from chromadb.api import ClientAPI
from chromadb.api.models.Collection import Collection
from sentence_transformers import SentenceTransformer

from ..config import Settings

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
MODEL_REVISION = "1110a243fdf4706b3f48f1d95db1a4f5529b4d41"
EMBEDDING_DIMENSION = 384
COLLECTION_NAMES = ("catalog_text", "fact_sheets")
EMBEDDING_METADATA = {
    "embedding_model": MODEL_NAME,
    "embedding_revision": MODEL_REVISION,
    "embedding_dimension": EMBEDDING_DIMENSION,
    "embedding_normalized": True,
}
_client_lock = Lock()


@lru_cache(maxsize=1)
def _http_client(host: str, port: int) -> ClientAPI:
    return chromadb.HttpClient(host=host, port=port)


def get_client(settings: Settings) -> ClientAPI:
    """Reuse the HTTP client for this process and Chroma address."""
    with _client_lock:
        return _http_client(settings.chroma_host, settings.chroma_port)


def load_model(*, offline: bool = False) -> SentenceTransformer:
    model = SentenceTransformer(
        MODEL_NAME,
        revision=MODEL_REVISION,
        local_files_only=offline,
        device="cpu",
    )
    if model.get_sentence_embedding_dimension() != EMBEDDING_DIMENSION:
        raise ValueError("Unexpected dimension for the pinned catalog embedding model")
    return model


def embed_texts(model: SentenceTransformer, texts: Sequence[str]) -> list[list[float]]:
    """Encode either documents or queries with the same normalized model."""
    if not texts:
        return []
    return model.encode(
        list(texts), normalize_embeddings=True, show_progress_bar=False
    ).tolist()


def get_collections(client: ClientAPI) -> dict[str, Collection]:
    collections = {}
    for name in COLLECTION_NAMES:
        collection = client.get_or_create_collection(
            name,
            configuration={"hnsw": {"space": "cosine"}},
            metadata=EMBEDDING_METADATA,
            embedding_function=None,
        )
        config = collection.configuration
        metadata = collection.metadata or {}
        if (
            (config.get("hnsw") or {}).get("space") != "cosine"
            or any(metadata.get(key) != value for key, value in EMBEDDING_METADATA.items())
        ):
            raise ValueError(
                f"{name} has incompatible embedding settings. Use a fresh collection "
                "and rebuild its index with the pinned model."
            )
        collections[name] = collection
    return collections


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true", help="use the cached model only")
    args = parser.parse_args()

    model = load_model(offline=args.offline)
    collections = get_collections(get_client(Settings()))
    print(f"{MODEL_NAME}@{MODEL_REVISION} ({model.get_sentence_embedding_dimension()} dimensions)")
    for name, collection in collections.items():
        print(f"{name}: {collection.configuration['hnsw']['space']}")


if __name__ == "__main__":
    main()
