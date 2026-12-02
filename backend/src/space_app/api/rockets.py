"""Rocket deployment views backed by Dgraph."""

import grpc
from fastapi import APIRouter, Depends, HTTPException, Request
from pydgraph.errors import ConnectionError as DgraphConnectionError

from ..config import Settings
from ..queries import graph
from ..stores import dgraph
from .deps import current_user

router = APIRouter()


def _deployments(rocket_id: str) -> dict:
    client = None
    try:
        client = dgraph.get_client(Settings())
        result = graph.rocket_deployments(client, rocket_id)
    except (grpc.RpcError, DgraphConnectionError) as exc:
        raise HTTPException(status_code=503, detail="Rocket deployment data is unavailable") from exc
    finally:
        if client is not None:
            client.close()

    if result is None:
        raise HTTPException(status_code=404, detail="rocket not found")
    return result


@router.get("/api/rockets/{rocket_id}/satellites", tags=["catalog"])
def rocket_satellites(rocket_id: str) -> dict:
    return _deployments(rocket_id)


@router.get("/rockets/{rocket_id}/satellites", include_in_schema=False)
def rocket_satellites_page(
    request: Request, rocket_id: str, user: dict | None = Depends(current_user)
):
    from .main import templates

    try:
        result = _deployments(rocket_id)
    except HTTPException as exc:
        if exc.status_code != 503:
            raise
        return templates.TemplateResponse(
            request,
            "message.html",
            {"title": "Rocket deployments", "message": exc.detail, "user": user},
            status_code=503,
        )
    return templates.TemplateResponse(
        request, "rocket_satellites.html", {**result, "user": user}
    )
