"""Sanic benchmark app served by Granian in ASGI mode."""

from __future__ import annotations

import asyncio

import asyncpg
from sanic import Sanic
from sanic.response import html as html_response
from sanic.response import json as json_response

from benchmarks.common import (
    DATABASE_URL,
    DB_MAX_SIZE,
    DB_MIN_SIZE,
    PAYLOAD,
    SQL_LIST,
    SQL_SINGLE,
    render_template,
)

app = Sanic("flameo_bench")

_pool: asyncpg.Pool | None = None
_pool_lock: asyncio.Lock | None = None


async def get_pool() -> asyncpg.Pool:
    """Return the shared pool, creating it lazily if ASGI startup skips hooks."""
    global _pool, _pool_lock
    if _pool is not None:
        return _pool
    if _pool_lock is None:
        _pool_lock = asyncio.Lock()
    async with _pool_lock:
        if _pool is None:
            _pool = await asyncpg.create_pool(
                dsn=DATABASE_URL,
                min_size=DB_MIN_SIZE,
                max_size=DB_MAX_SIZE,
            )
    return _pool


@app.after_server_start
async def open_pool(app, loop):
    await get_pool()


@app.before_server_stop
async def close_pool(app, loop):
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


@app.get("/health")
async def health(request):
    return json_response({"status": "ok"})


@app.get("/json")
async def simple_json(request):
    return json_response({"message": "Hello, world!"})


@app.get("/json/nested")
async def nested_json(request):
    return json_response(PAYLOAD)


@app.get("/db/employee/5")
async def single_row(request):
    pool = await get_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow(SQL_SINGLE)
    return json_response(dict(row) if row is not None else None)


@app.get("/db/employees")
async def list_rows(request):
    pool = await get_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(SQL_LIST)
    return json_response([dict(row) for row in rows])


@app.get("/html")
async def html_template(request):
    return html_response(render_template())
