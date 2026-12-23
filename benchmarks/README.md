# Flameo load-test benchmarks

This directory compares request throughput across:

| Row | Server | Interface |
| --- | --- | --- |
| Flameo | Granian | RSGI |
| Flameo | Granian | ASGI |
| FastAPI | Granian | ASGI |
| Robyn | Robyn's native Rust server | native |
| Sanic | Granian | ASGI |

Robyn is **not** an ASGI application, so it cannot be served by Granian.
Its row is included for a framework comparison and is labelled accordingly.

## Scenarios

All applications expose the same paths:

| Path | Workload |
| --- | --- |
| `/json` | Small `{"message": "Hello, world!"}` response |
| `/json/nested` | Shared nested JSON payload from `payload.json` |
| `/db/employee/5` | One PostgreSQL row (employee + department join) |
| `/db/employees` | Twenty PostgreSQL rows from the same join |
| `/html` | Jinja2 template with two strings and a 100-row loop |
| `/health` | Startup probe |

The database schema is created by `seed.py`:

- 10 departments
- 50 employees (5 per department)

`seed.py` **drops and recreates** `public.employee` and `public.department` in
the target database. Point it at a dedicated benchmark database if the target
already uses those table names.

## Local run

```bash
# 1. Install the package and benchmark dependencies
python -m pip install -e ".[postgres,templates]"
python -m pip install -r benchmarks/requirements.txt

# 2. Start PostgreSQL and point the benchmark at it
#    Defaults: bench/bench@127.0.0.1:5432/bench
export BENCH_DATABASE_URL="postgresql://bench:bench@127.0.0.1:5432/bench"

# 3. Seed the database
python -m benchmarks.seed

# 4. Verify every framework and endpoint
python -m benchmarks.run --smoke

# 5. Run the load tests
python -m benchmarks.run --duration 30 --connections 300 --threads 2
```

`wrk` must be installed and on `PATH`. On Ubuntu:

```bash
sudo apt-get update
sudo apt-get install -y wrk
```

### Local Python generator

If `wrk` is not available, use the built-in `aiohttp` generator for local
measurements:

```bash
python -m benchmarks.run --tool python --duration 30 --connections 300
```

The Python generator runs in a separate process, uses keep-alive connections,
and applies the same warmup and concurrency settings. Its results are labelled
with the tool name and are **not directly comparable** to `wrk`/CI results:
the generator and the Python application server compete for the same CPU.
The GitHub workflow always uses `wrk`.

## Configuration

| Environment variable | Default |
| --- | --- |
| `BENCH_PG_HOST` | `127.0.0.1` |
| `BENCH_PG_PORT` | `5432` |
| `BENCH_PG_USER` | `bench` |
| `BENCH_PG_PASSWORD` | `bench` |
| `BENCH_PG_DATABASE` | `bench` |
| `BENCH_DATABASE_URL` | built from the values above |
| `BENCH_POOL_MIN_SIZE` | `5` |
| `BENCH_POOL_MAX_SIZE` | `20` |

## Output

`run.py` writes:

- `benchmarks/results/summary.md` — requests-per-second table and latency table
- `benchmarks/results/summary.json` — structured results, including errors
- `benchmarks/results/raw/*.txt` — raw `wrk` output per framework/scenario
- `benchmarks/results/logs/*.log` — server stdout/stderr

In GitHub Actions, `summary.md` is appended to the job summary and the entire
`results/` directory is uploaded as an artifact.

## Methodology

- One worker/process per framework.
- Access logs disabled.
- Granian rows use identical flags (`--workers 1 --http 1 --no-access-log`).
- The same `asyncpg` pool sizes (`min_size=5`, `max_size=20`) are used everywhere.
- All frameworks share the same PostgreSQL instance, seed data, payload,
  Jinja2 version, template, and template context.
- Each scenario runs for 30 seconds by default after a short warmup.
- Requests per second are measured with `wrk` using keep-alive HTTP/1.1.

## Caveats

- GitHub-hosted runners are shared and virtualized. Treat the numbers as a
  relative comparison, not an absolute throughput guarantee.
- The load generator, application server, and PostgreSQL all share the same
  runner CPU and I/O.
- Robyn's row measures a different server stack, so it is not a pure
  framework-overhead comparison against the Granian rows.
- Sanic runs in ASGI mode under Granian, not on its built-in server.
