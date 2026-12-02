"""JSON and HTML entry points for the one-hop catalog explorer."""

from collections.abc import Callable
from contextlib import closing
from typing import Annotated

import grpc
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydgraph import DgraphClient
from pydgraph.errors import ConnectionError as DgraphConnectionError

from ..config import Settings
from ..queries import graph
from ..stores import dgraph
from .deps import current_user

router = APIRouter()
SearchName = Annotated[str, Query(max_length=120)]
EntityId = Annotated[str, Query(max_length=120)]
CATALOG_PATHS = {
    "Agency": "/agencies/",
    "Rocket": "/catalog/rocket/",
    "Launch": "/launches/",
    "Pad": "/pads/",
    "Satellite": "/satellites/",
    "Constellation": "/catalog/constellation/",
}


def _graph_read(read: Callable[[DgraphClient, str], dict | None], value: str) -> dict:
    try:
        with closing(dgraph.get_client(Settings())) as client:
            result = read(client, value)
    except graph.DuplicateEntityError as exc:
        raise HTTPException(status_code=409, detail="Multiple nodes share that catalog ID.") from exc
    except (grpc.RpcError, DgraphConnectionError) as exc:
        raise HTTPException(status_code=503, detail="The graph is temporarily unavailable.") from exc
    if result is None:
        raise HTTPException(status_code=404, detail="No graph entity was found for that ID.")
    return result


@router.get("/api/graph/entities", tags=["graph"])
def search_graph(q: SearchName) -> dict:
    name = q.strip()
    if not name:
        return {"matches": [], "has_more": False}
    return _graph_read(graph.search_entities, name)


@router.get("/api/graph/neighbours/{xid}", tags=["graph"])
def graph_neighbours(xid: str) -> dict:
    return _graph_read(graph.neighbours, xid)


@router.get("/graph", include_in_schema=False)
def graph_page(
    request: Request,
    q: SearchName = "",
    xid: EntityId = "",
    user: dict | None = Depends(current_user),
):
    from .main import templates

    context = {"user": user, "q": q.strip(), "catalog_paths": CATALOG_PATHS}
    try:
        if xid:
            context.update(graph_neighbours(xid))
        elif context["q"]:
            context.update(search_graph(q))
    except HTTPException as exc:
        context["error"] = exc.detail
        return templates.TemplateResponse(request, "graph.html", context, status_code=exc.status_code)
    return templates.TemplateResponse(request, "graph.html", context)
