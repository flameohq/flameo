<div align="center">
  <img src="https://raw.githubusercontent.com/flameohq/flameo/main/flameo_logo.svg" alt="Flameo" width="220">
</div>

<hr />

<div align="center">

[![Python](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12%20%7C%203.13%20%7C%203.14%20%7C%203.15-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Tests](https://img.shields.io/badge/tests-passing-brightgreen.svg)](https://github.com/flameohq/flameo/blob/main/tests/README.md)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/flameohq/flameo/blob/main/LICENSE)
[![Version](https://img.shields.io/badge/version-1.0.1-blue)](pyproject.toml)
[![Protocols](https://img.shields.io/badge/protocols-ASGI%20%7C%20RSGI-ff6b35)](#asgi-rsgi-and-uvloop)

</div>

<p align="center">
    <em>a fast, token efficient, batteries-included framework.</em>
</p>


Flameo is a fast, easy to learn and code framework that pairs a minimal, familiar API with Python's flexibility. The same code supports Granians' **RSGI** natively and also Uvicon/Hypercor's **ASGI**.

```python
from flameo import Flameo

app = Flameo()

@app.get("/")
async def home(req, res):
    await res.json({"message": "Hello from Flameo 🔥"})
```

## Why Flameo?
- **Faster by design** 🚀 - **Flameo** speaks Granian's native RSGI protocol and also Uvicorn/Hypercorn's ASGI protocol. On benchmark it [beats](https://flameo.fyi/benchmark) the likes of FastAPI, Robyn and Sanic.
- **Built-in Named dependencies** - Type `db`, `cache`, `app` or `state` in the handler signature and the managed object arrives.
- **No framework under the framework** - The core framework depends only on `fastsimdjson`, `pydantic` and `uvloop` (on Linux and macOS). No Starlette, no ASGI toolkit, no wrapper around a wrapper. What you write is what you debug.
- **Batteries included** - Managed DB and cache pools, pydantic validation with file upload, sessions, static files, managed background services, scheduled jobs, templates, rate limiting, compression, CORS and OpenAPI docs all out of the box.


### Name it and you get it
Handlers receive standard `request` and `response` objects. Add `db`, `cache`, `app` or `state` to the signature and **Flameo** injects the managed database handle, cache instance, app instance and app state.

```python
@app.get("/users")
async def get_user_json(req, res, db):     # request-scoped pooled DB handle provided by Flameo
    rows = await db.fetch("SELECT id, name FROM users")            #returns json by default
    await res.json(rows)

@app.get("/visits")
async def visits(req, res, cache):         # cache instance (works both with and without Redis)
    total = await cache.incr("visits")
    await res.json({"visits": total})

@app.get("/debug")
async def debug(req, res, app):            # the Flameo app instance
    await res.json({"debug": app.debug})

@app.get("/counter")
async def counter(req, res, state):        # shared app state
    state.visits = (state.visits or 0) + 1
    await res.json({"visits": state.visits})
```

There is no need to reach through `req.app.state`, `req.app` or fetch handles manually - just name the parameter and **Flameo** hands you the object directly.

### One model, JSON or multipart.

Pydantic validation also works with files. The same `request` object can hold `File` fields - just use the `File` model provided by `flameo`.

```python
from pydantic import BaseModel
from flameo import File

class Product(BaseModel):
    title: str
    price: float
    photo: File
    description: str

@app.post("/listings")
async def create_listing(data: Product, res):
    # your logic here
    await res.json({"title": data.title, "photo": data.photo.filename}, status=201)
```

You can also include `Optional[File]`, `List[File]` or even nested models of your choice.


## Features
- **Middlewares** ⛓️ - global, router and per-route, sync or async.
- **Databases** 🗄️ - framework-managed pools for SQLite, PostgreSQL, MySQL, MariaDB, Oracle and MongoDB.
- **Dependency injection** 💉 - `db`, `cache`, `app` and `state` parameters.
- **Validation** ✅ - Pydantic request bodies and uploaded files with structured errors.
- **Background tasks** 🧵 - durable background tasks both with and without RabbitMQ.
- **Job schedulers** ⏰ - startup, interval, time-of-day, weekday and month-day jobs.
- **Template rendering** 🖼️ - built in with Jinja2.
- **Static files** 📁 - built-in serving with ETag and cache validators.
- **Compression** 🗜️ - out of the box with gzip, deflate, brotli and zstandard.
- **Caching** ⚡ - built in both with and without Redis, with framework-managed pools.
- **Rate limiting** 🚦 - per endpoint or per key.
- **Sessions and CORS** 🍪 - signed cookies and configurable CORS.
- **API docs** 📚 - OpenAPI with Swagger UI and ReDoc.
- **CLI** 🧰 - project scaffolding, router generation and a Granian RSGI runner.
- **Streaming** 🌊 - chunked responses and Server-Sent Events.
- **Logging** 📝 - built-in request logging.
- **Lifecycle** 🧭 - startup and shutdown hooks.
- **Request limits** 🛠️ - configurable body-size limits.

## Quick Start

```bash
pip install flameo
```

```bash

# RSGI - Granian through the Flameo CLI
flameo run main:app

# ASGI - Uvicorn
uvicorn main:app

```

Optional extras:

```bash
pip install "flameo[postgres,cache,templates,compression]"
```

Replace `postgres` with `mysql`, `sqlite`, `oracle`, or `mongo` for your database.


## Optional extras

| Extra | Adds |
| --- | --- |
| `postgres` | PostgreSQL driver (`asyncpg`) |
| `mysql` | MySQL and MariaDB driver (`asyncmy` + `cryptography`) |
| `oracle` | Oracle driver (`oracledb`) |
| `sqlite` | SQLite driver (`aiosqlite`; installed by default) |
| `mongo` | MongoDB driver (`pymongo`) |
| `database` | All five database drivers |
| `cache` | Redis client support (works with Redis, Valkey and Dragonfly) |
| `rabbitmq` | RabbitMQ worker support (`aio-pika`) |
| `templates` | Jinja2 template rendering |
| `compression` | Brotli and Zstandard codecs |
| `test` | Test and development dependencies |



## Documentation

- [Feature tour](#features)
- [CLI](https://flameo.fyi/cli)
- [Optional extras](#optional-extras)
- [Benchmarks](https://flameo.fyi/benchmark)
- [Test scope and coverage map](tests/README.md)

## Contributing

Contributions are welcome.

- **Report a bug** - open an issue with a minimal reproduction.
- **Propose a feature** - describe the behavior you want to add.
- **Send a pull request** - keep changes focused, target for least amount of code, add tests for new features, add proper explanation.

## License

Distributed under the [MIT License](LICENSE).
