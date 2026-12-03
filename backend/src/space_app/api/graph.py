"""JSON and HTML entry points for the catalog graph."""

from collections.abc import Callable
from contextlib import closing
from functools import partial
from typing import Annotated
from urllib.parse import quote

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


DIAGRAM_LIMIT = 100


def _diagram_node(node: dict, **extra) -> dict:
    url = None
    if node.get("catalog_managed") and node["type"] in CATALOG_PATHS:
        url = f"{CATALOG_PATHS[node['type']]}{quote(node['xid'], safe='')}"
    return {"id": node["xid"], "label": node["name"], "type": node["type"], "url": url, **extra}


def neighbour_diagram(entity: dict, groups: list[dict]) -> dict:
    """FR-30: the focus entity and its direct connections, edges in their stored direction."""
    nodes = {entity["xid"]: _diagram_node(entity, focus=True)}
    edges, seen = [], {entity["xid"]}
    # Smallest groups first, so a cap never hides a rare relationship (e.g. the operator).
    for group in sorted(groups, key=lambda g: len(g["nodes"])):
        for node in group["nodes"]:
            seen.add(node["xid"])
            if node["xid"] not in nodes:
                if len(nodes) >= DIAGRAM_LIMIT:
                    continue
                nodes[node["xid"]] = _diagram_node(node)
            source, target = (
                (entity["xid"], node["xid"]) if group["direction"] == "outgoing"
                else (node["xid"], entity["xid"])
            )
            edges.append({"source": source, "target": target, "label": group["predicate"]})
    return {"layout": "neighbours", "nodes": list(nodes.values()), "edges": edges,
            "total": len(seen), "truncated": len(seen) > len(nodes)}


def path_diagram(path: dict) -> dict:
    """FR-30: the shortest path in traversal order; each edge keeps its stored direction."""
    nodes = [_diagram_node(node, order=index) for index, node in enumerate(path["nodes"])]
    edges = []
    for edge in path["edges"]:
        source, target = (
            (edge["from_xid"], edge["to_xid"]) if edge["direction"] == "outgoing"
            else (edge["to_xid"], edge["from_xid"])
        )
        edges.append({"source": source, "target": target, "label": edge["predicate"]})
    return {"layout": "path", "nodes": nodes, "edges": edges, "total": len(nodes), "truncated": False}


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


@router.get("/api/graph/path", tags=["graph"])
def graph_path(from_xid: EntityId, to_xid: EntityId) -> dict:
    source, target = from_xid.strip(), to_xid.strip()
    if not source or not target:
        raise HTTPException(status_code=422, detail="Choose two catalog entities.")

    try:
        return _graph_read(partial(graph.shortest_path, to_xid=target), source)
    except graph.InvalidPathEndpointsError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except TimeoutError as exc:
        raise HTTPException(status_code=504, detail="The shortest-path query timed out.") from exc
    except graph.PathResponseError as exc:
        raise HTTPException(status_code=502, detail="The graph returned an incomplete path.") from exc


@router.get("/graph/path", include_in_schema=False)
def graph_path_page(
    request: Request,
    from_q: SearchName = "",
    to_q: SearchName = "",
    from_xid: EntityId = "",
    to_xid: EntityId = "",
    user: dict | None = Depends(current_user),
):
    from .main import templates

    context = {
        "user": user,
        "from_q": from_q.strip(),
        "to_q": to_q.strip(),
        "from_xid": from_xid,
        "to_xid": to_xid,
        "catalog_paths": CATALOG_PATHS,
    }
    try:
        if context["from_q"]:
            context["from_results"] = search_graph(from_q)
        if context["to_q"]:
            context["to_results"] = search_graph(to_q)
        if from_xid or to_xid:
            context["path"] = graph_path(from_xid, to_xid)
            if context["path"]["status"] == "connected":
                context["diagram"] = path_diagram(context["path"])
    except HTTPException as exc:
        context["error"] = exc.detail
        return templates.TemplateResponse(request, "graph_path.html", context, status_code=exc.status_code)
    return templates.TemplateResponse(request, "graph_path.html", context)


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
            if context["groups"]:
                context["diagram"] = neighbour_diagram(context["entity"], context["groups"])
        elif context["q"]:
            context.update(search_graph(q))
    except HTTPException as exc:
        context["error"] = exc.detail
        return templates.TemplateResponse(request, "graph.html", context, status_code=exc.status_code)
    return templates.TemplateResponse(request, "graph.html", context)
