"""FastAPI benchmark app served by Granian in ASGI mode."""

from __future__ import annotations

from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse

from benchmarks.common import (
    DATABASE_URL,
    DB_MAX_SIZE,
    DB_MIN_SIZE,
    PAYLOAD,
    SQL_LIST,
    SQL_SINGLE,
    render_template,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.pool = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        min_size=DB_MIN_SIZE,
        max_size=DB_MAX_SIZE,
    )
    try:
        yield
    finally:
        await app.state.pool.close()


app = FastAPI(
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/json")
async def simple_json():
    return {"message": "Hello, world!"}


@app.get("/json/nested")
async def nested_json():
    return PAYLOAD


@app.get("/db/employee/5")
async def single_row(request: Request):
    async with request.app.state.pool.acquire() as conn:
        row = await conn.fetchrow(SQL_SINGLE)
    return dict(row) if row is not None else None


@app.get("/db/employees")
async def list_rows(request: Request):
    async with request.app.state.pool.acquire() as conn:
        rows = await conn.fetch(SQL_LIST)
    return [dict(row) for row in rows]


@app.get("/html", response_class=HTMLResponse)
async def html_template():
    return render_template()
