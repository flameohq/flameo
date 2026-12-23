"""Shared benchmark payload, SQL, database settings, and template helpers."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import jinja2

BENCH_DIR = Path(__file__).resolve().parent
PAYLOAD = json.loads((BENCH_DIR / "payload.json").read_text(encoding="utf-8"))

TEMPLATE_NAME = "template.html"
TEMPLATE_CONTEXT: dict[str, Any] = {
    "title": "Modern UI, rendered fast",
    "subtitle": "A light theme template with two strings and a 100-row loop.",
    "count": 100,
}

SQL_SINGLE = (
    "SELECT E.id, E.name, D.name AS department_name, E.contact_no "
    "FROM employee E JOIN department D ON D.id = E.department_id "
    "WHERE E.id = 5"
)

SQL_LIST = (
    "SELECT E.id, E.name, D.name AS department_name, E.contact_no "
    "FROM employee E JOIN department D ON D.id = E.department_id "
    "ORDER BY E.id LIMIT 20"
)

DB_HOST = os.getenv("BENCH_PG_HOST", "127.0.0.1")
DB_PORT = int(os.getenv("BENCH_PG_PORT", "5432"))
DB_USER = os.getenv("BENCH_PG_USER", "bench")
DB_PASSWORD = os.getenv("BENCH_PG_PASSWORD", "bench")
DB_NAME = os.getenv("BENCH_PG_DATABASE", "bench")
DB_MIN_SIZE = int(os.getenv("BENCH_POOL_MIN_SIZE", "5"))
DB_MAX_SIZE = int(os.getenv("BENCH_POOL_MAX_SIZE", "20"))

DATABASE_URL = os.getenv(
    "BENCH_DATABASE_URL",
    f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}",
)

_template_env = jinja2.Environment(
    loader=jinja2.FileSystemLoader(str(BENCH_DIR)),
    autoescape=True,
    auto_reload=False,
)


def render_template() -> str:
    """Render the shared template with the shared context."""
    return _template_env.get_template(TEMPLATE_NAME).render(**TEMPLATE_CONTEXT)


def _quantile(sorted_values: list[float], quantile: float) -> float:
    if not sorted_values:
        raise ValueError("quantile requires at least one value")
    if not 0.0 <= quantile <= 1.0:
        raise ValueError("quantile must be between 0 and 1")
    position = quantile * (len(sorted_values) - 1)
    lower = int(position)
    upper = min(lower + 1, len(sorted_values) - 1)
    fraction = position - lower
    return (
        sorted_values[lower]
        + (sorted_values[upper] - sorted_values[lower]) * fraction
    )


def latency_summary(latencies_ms: list[float]) -> dict[str, float | None]:
    """Return average, p50, and p99 for a list of millisecond latencies."""
    if not latencies_ms:
        return {"avg": None, "p50": None, "p99": None}
    ordered = sorted(latencies_ms)
    return {
        "avg": sum(ordered) / len(ordered),
        "p50": _quantile(ordered, 0.50),
        "p99": _quantile(ordered, 0.99),
    }


def format_latency_ms(value: float | None) -> str | None:
    """Format a millisecond latency for the report, e.g. ``1.23ms``."""
    return f"{value:.2f}ms" if value is not None else None



def flameo_db_config() -> dict[str, Any]:
    """Return a Flameo ``db_config`` for the benchmark PostgreSQL service."""
    from flameo import DBType

    return {
        "db_type": DBType.PostgreSQL,
        "host": DB_HOST,
        "port": DB_PORT,
        "username": DB_USER,
        "password": DB_PASSWORD,
        "database": DB_NAME,
        "min_size": DB_MIN_SIZE,
        "max_size": DB_MAX_SIZE,
    }
