"""Robyn benchmark app running on Robyn's native Rust server."""

from __future__ import annotations

import json
import os

import asyncpg
from robyn import Response, Robyn

from benchmarks.common import (
    DATABASE_URL,
    DB_MAX_SIZE,
    DB_MIN_SIZE,
    PAYLOAD,
    SQL_LIST,
    SQL_SINGLE,
    render_template,
)

app = Robyn(__file__)
_pool: asyncpg.Pool | None = None


@app.startup_handler
async def open_pool() -> None:
    global _pool
    _pool = await asyncpg.create_pool(
        dsn=DATABASE_URL,
        min_size=DB_MIN_SIZE,
        max_size=DB_MAX_SIZE,
    )


@app.shutdown_handler
async def close_pool() -> None:
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


@app.get("/health")
async def health(request):
    return {"status": "ok"}


@app.get("/json")
async def simple_json(request):
    return {"message": "Hello, world!"}


@app.get("/json/nested")
async def nested_json(request):
    return PAYLOAD


@app.get("/db/employee/5")
async def single_row(request):
    async with _pool.acquire() as conn:
        row = await conn.fetchrow(SQL_SINGLE)
    return dict(row) if row is not None else None


@app.get("/db/employees")
async def list_rows(request):
    async with _pool.acquire() as conn:
        rows = await conn.fetch(SQL_LIST)
    return Response(
        200,
        {"Content-Type": "application/json"},
        json.dumps([dict(row) for row in rows]),
    )


@app.get("/html")
async def html_template(request):
    return Response(
        200,
        {"Content-Type": "text/html; charset=utf-8"},
        render_template(),
    )


if __name__ == "__main__":
    app.start(
        host=os.getenv("BENCH_HOST", "127.0.0.1"),
        port=int(os.getenv("BENCH_PORT", "8100")),
    )
