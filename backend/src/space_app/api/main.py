"""The API gateway: the only component that reads the databases.

    uvicorn space_app.api.main:app --reload

Serves server-rendered pages under / and the same data as JSON under /api.
"""

from __future__ import annotations

import logging
import os
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from ..queries.catalog import ValidationError
from . import graph, json_api, pages, rockets, tracking

HERE = Path(__file__).parent
templates = Jinja2Templates(directory=str(HERE / "templates"))
log = logging.getLogger(__name__)


def _warm_up_ask() -> None:
    from ..config import Settings
    from ..queries import ask

    try:
        ask.warm_up(Settings())
    except Exception as exc:  # Ask still works later; it is only slower on first use
        log.warning("Ask warm-up skipped (%s: %s)", type(exc).__name__, exc)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Load the models in the background so the first question meets the 10 s deadline.
    if os.environ.get("ASK_WARM_UP", "1") != "0":
        threading.Thread(target=_warm_up_ask, name="ask-warm-up", daemon=True).start()
    yield
    from .deps import shutdown_cassandra

    shutdown_cassandra()


def create_app() -> FastAPI:
    app = FastAPI(
        title="Space App",
        description="Orbital-tracking catalog. MongoDB is the catalog of record; Cassandra holds the orbital time series.",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.mount("/static", StaticFiles(directory=str(HERE / "static")), name="static")
    app.include_router(pages.router)
    app.include_router(json_api.router)
    app.include_router(rockets.router)
    app.include_router(graph.router)
    app.include_router(tracking.router)

    @app.exception_handler(ValidationError)
    async def _invalid_input(request: Request, exc: ValidationError):
        """Rejected input is a 400, rendered as a page or as JSON."""
        if request.url.path.startswith("/api"):
            return JSONResponse({"detail": str(exc)}, status_code=400)
        return templates.TemplateResponse(
            request, "message.html", {"title": "That request is not valid",
                                      "message": str(exc), "user": None},
            status_code=400,
        )

    @app.exception_handler(404)
    async def _not_found(request: Request, exc):
        if request.url.path.startswith("/api"):
            return JSONResponse({"detail": "not found"}, status_code=404)
        return templates.TemplateResponse(
            request, "message.html", {"title": "Not found",
                                      "message": "That page does not exist.",
                                      "user": None},
            status_code=404,
        )

    from .ask import router as ask_router

    app.include_router(ask_router)
    return app


app = create_app()
