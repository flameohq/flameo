"""Flameo benchmark app, runnable as RSGI or ASGI under Granian."""

from __future__ import annotations

from flameo import Flameo

from benchmarks.common import (
    BENCH_DIR,
    PAYLOAD,
    SQL_LIST,
    SQL_SINGLE,
    TEMPLATE_CONTEXT,
    flameo_db_config,
)

app = Flameo(db_config=flameo_db_config())
app.use_template(str(BENCH_DIR))
app.show_requests(False)


@app.get("/health")
async def health(req, res):
    await res.json({"status": "ok"})


@app.get("/json")
async def simple_json(req, res):
    await res.json({"message": "Hello, world!"})


@app.get("/json/nested")
async def nested_json(req, res):
    await res.json(PAYLOAD)


@app.get("/db/employee/5")
async def single_row(req, res, db):
    row = await db.fetchrow(SQL_SINGLE)
    await res.json(row)


@app.get("/db/employees")
async def list_rows(req, res, db):
    rows = await db.fetch(SQL_LIST)
    await res.json(rows)


@app.get("/html")
async def html_template(req, res):
    await res.render("template.html", TEMPLATE_CONTEXT)
