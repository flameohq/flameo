"""Create the benchmark schema and seed 10 departments / 50 employees."""

from __future__ import annotations

import asyncio

import asyncpg

from benchmarks.common import DATABASE_URL

DEPARTMENTS = [
    (1, "Engineering"),
    (2, "Sales"),
    (3, "Marketing"),
    (4, "Finance"),
    (5, "Human Resources"),
    (6, "Support"),
    (7, "Operations"),
    (8, "Legal"),
    (9, "IT"),
    (10, "Research"),
]

EMPLOYEES = [
    (
        employee_id,
        ((employee_id - 1) // 5) + 1,
        f"Employee {employee_id:02d}",
        f"+1000000{employee_id:04d}",
    )
    for employee_id in range(1, 51)
]

CREATE_DEPARTMENT = """
CREATE TABLE department (
    id   INTEGER PRIMARY KEY,
    name TEXT NOT NULL
)
"""

CREATE_EMPLOYEE = """
CREATE TABLE employee (
    id            INTEGER PRIMARY KEY,
    department_id INTEGER NOT NULL REFERENCES department(id),
    name          TEXT NOT NULL,
    contact_no    TEXT NOT NULL
)
"""


async def seed() -> None:
    conn = await asyncpg.connect(DATABASE_URL)
    try:
        await conn.execute("DROP TABLE IF EXISTS employee")
        await conn.execute("DROP TABLE IF EXISTS department")
        await conn.execute(CREATE_DEPARTMENT)
        await conn.execute(CREATE_EMPLOYEE)
        await conn.executemany(
            "INSERT INTO department (id, name) VALUES ($1, $2)",
            DEPARTMENTS,
        )
        await conn.executemany(
            "INSERT INTO employee (id, department_id, name, contact_no) "
            "VALUES ($1, $2, $3, $4)",
            EMPLOYEES,
        )
        print(
            f"Seeded {len(DEPARTMENTS)} departments and "
            f"{len(EMPLOYEES)} employees"
        )
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(seed())
