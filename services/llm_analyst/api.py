"""FastAPI endpoints for the Governed LLM Text-to-SQL Analyst."""

from __future__ import annotations

from fastapi import FastAPI
from pydantic import BaseModel

from services.llm_analyst.catalog_metadata import fetch_governed_catalog
from services.llm_analyst.guardrail import read_audit_log
from services.llm_analyst.text_to_sql import ask

app = FastAPI(
    title="Mini Data Ocean Governed LLM Analyst API",
    version="0.1.0",
)


class AskRequest(BaseModel):
    question: str
    execute: bool = True
    model: str | None = None


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/catalog")
def get_catalog() -> dict:
    tables = fetch_governed_catalog()
    return {"count": len(tables), "tables": tables}


@app.get("/audit")
def get_audit(limit: int = 25) -> dict:
    entries = read_audit_log(limit=limit)
    return {"count": len(entries), "entries": entries}


@app.post("/ask")
def post_ask(req: AskRequest) -> dict:
    return ask(req.question, execute=req.execute, model=req.model)
