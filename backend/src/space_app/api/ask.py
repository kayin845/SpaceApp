"""Ask page and JSON gateway routes."""

from dataclasses import asdict
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, StringConstraints
from pymongo.database import Database

from ..config import Settings
from ..queries import ask
from .deps import current_user, get_database

router = APIRouter()
ERROR_STATUS = {"timeout": 504, "unavailable": 503}


class AskRequest(BaseModel):
    question: Annotated[
        str, StringConstraints(strip_whitespace=True, min_length=1, max_length=ask.MAX_QUESTION_LENGTH)
    ]


@router.get("/ask", include_in_schema=False)
def ask_page(request: Request, user: dict | None = Depends(current_user)):
    from .main import templates

    return templates.TemplateResponse(
        request, "ask.html", {"question": "", "result": None, "user": user}
    )


@router.post("/ask", include_in_schema=False)
async def ask_form(
    request: Request,
    question: Annotated[str, Form(max_length=ask.MAX_QUESTION_LENGTH)],
    user: dict | None = Depends(current_user),
):
    from .main import templates

    question = question.strip()
    result = await ask.answer_question(question, Settings(), get_database) if question else None
    return templates.TemplateResponse(
        request,
        "ask.html",
        {"question": question, "result": result, "user": user, "missing_question": not question},
        status_code=ERROR_STATUS.get(result.status, 200) if result else 400,
    )


@router.post("/api/ask", tags=["catalog"], response_model=ask.AskResult)
async def ask_json(payload: AskRequest):
    result = await ask.answer_question(payload.question, Settings(), get_database)
    return JSONResponse(asdict(result), status_code=ERROR_STATUS.get(result.status, 200))


@router.get("/catalog/{entity_type}/{entity_id}", include_in_schema=False)
def citation_page(
    request: Request,
    entity_type: Literal["rocket", "constellation"],
    entity_id: str,
    db: Database = Depends(get_database),
    user: dict | None = Depends(current_user),
):
    from .main import templates

    collection, _ = ask.SOURCE_ROUTES[entity_type]
    record = db[collection].find_one({"_id": entity_id})
    if record is None:
        raise HTTPException(status_code=404)
    return templates.TemplateResponse(
        request,
        "catalog_source.html",
        {"record": record, "entity_type": entity_type, "user": user},
    )
