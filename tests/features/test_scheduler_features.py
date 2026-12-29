import asyncio
import sys
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from flameo import CacheType, DBType, Router
import flameo.schedulers as scheduler_module


class _ASGILifespan:
    def __init__(self, app):
        self.app = app
        self.queue = asyncio.Queue()
        self.sent = []
        self.started = asyncio.Event()
        self.stopped = asyncio.Event()
        self.error = None
        self.task = None

    async def receive(self):
        return await self.queue.get()

    async def send(self, event):
        self.sent.append(event)
        event_type = event.get("type")
        if event_type == "lifespan.startup.complete":
            self.started.set()
        elif event_type == "lifespan.startup.failed":
            self.error = RuntimeError(event.get("message", "startup failed"))
            self.started.set()
        elif event_type == "lifespan.shutdown.complete":
            self.stopped.set()
        elif event_type == "lifespan.shutdown.failed":
            self.error = RuntimeError(event.get("message", "shutdown failed"))
            self.stopped.set()

    async def start(self):
        self.task = asyncio.create_task(
            self.app.lifespan({"type": "lifespan"}, self.receive, self.send)
        )
        await self.queue.put({"type": "lifespan.startup"})
        await asyncio.wait_for(self.started.wait(), timeout=5)
        if self.error is not None:
            raise self.error

    async def stop(self):
        await self.queue.put({"type": "lifespan.shutdown"})
        await asyncio.wait_for(self.stopped.wait(), timeout=5)
        await asyncio.wait_for(self.task, timeout=5)
        if self.error is not None:
            raise self.error


class _ControlledClock:
    def __init__(self, now, allowed_sleeps=1):
        self.now = now
        self.allowed_sleeps = allowed_sleeps
        self.counts = {}
        self.advances = []

    def now_fn(self):
        return self.now

    async def sleep(self, delay):
        task = asyncio.current_task()
        count = self.counts.get(task, 0) + 1
        self.counts[task] = count
        if count > self.allowed_sleeps:
            await asyncio.Event().wait()
        self.advances.append(delay)
        self.now += timedelta(seconds=delay)


async def _wait_for(predicate, timeout=5.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0.01)


async def _start_protocol(app, protocol, client, path="/ping"):
    if protocol == "asgi":
        driver = _ASGILifespan(app)
        await driver.start()
        return driver
    app.__rsgi_init__(asyncio.get_running_loop())
    result = await client(app, path=path)
    assert result["status"] == 200
    return None


async def _stop_protocol(app, protocol, client, driver, path="/ping"):
    if protocol == "asgi":
        await driver.stop()
        return
    app._shutting_down = True
    result = await client(app, path=path)
    assert result["status"] == 200


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_scheduler_background_lifecycle_for_protocol(
    protocol, app_factory, asgi_client, rsgi_client,
):
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory(scheduler=True)
    startup_started = asyncio.Event()
    startup_release = asyncio.Event()
    startup_finished = []
    every_calls = []

    @app.scheduler(startup=True)
    async def startup_job():
        startup_started.set()
        await startup_release.wait()
        startup_finished.append("done")

    @app.scheduler(every=1)
    async def interval_job():
        every_calls.append(asyncio.get_running_loop().time())

    @app.get("/ping")
    async def ping(req, res):
        await res.json({"ok": True})

    driver = await _start_protocol(app, protocol, client)
    stopped = False
    try:
        await asyncio.wait_for(startup_started.wait(), timeout=2)
        assert startup_finished == []
        startup_release.set()
        await _wait_for(lambda: startup_finished == ["done"], timeout=2)

        result = await client(app, path="/ping")
        assert result["status"] == 200
        assert result["body"] == b'{"ok":true}'

        await _wait_for(lambda: len(every_calls) >= 1, timeout=2.5)
        result = await client(app, path="/ping")
        assert result["status"] == 200

        await _stop_protocol(app, protocol, client, driver)
        stopped = True
        count_after_stop = len(every_calls)
        await asyncio.sleep(1.15)
        assert len(every_calls) == count_after_stop
    finally:
        startup_release.set()
        if not stopped:
            await _stop_protocol(app, protocol, client, driver)


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
@pytest.mark.parametrize(
    "name,options,start_now,expected_target,expected_delay",
    [
        (
            "daily",
            {"at_times": [[0, 0], [13, 0]]},
            datetime(2026, 1, 1, 12, 30),
            datetime(2026, 1, 1, 13, 0),
            1800.0,
        ),
        (
            "weekday",
            {"at_times": [[0, 0], [13, 0]], "days_of_week": [1]},
            datetime(2026, 1, 3, 12, 0),  # Saturday
            datetime(2026, 1, 4, 0, 0),  # Sunday (1)
            43200.0,
        ),
        (
            "monthday",
            {"at_times": [[13, 0]], "days_of_month": [31]},
            datetime(2026, 2, 1, 0, 0),
            datetime(2026, 3, 31, 13, 0),
            (datetime(2026, 3, 31, 13, 0) - datetime(2026, 2, 1, 0, 0)).total_seconds(),
        ),
    ],
)
async def test_calendar_scheduler_for_protocol(
    protocol, name, options, start_now, expected_target, expected_delay,
    app_factory, asgi_client, rsgi_client,
):
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory(scheduler=True)
    clock = _ControlledClock(start_now)
    calls = []

    @app.scheduler(**options)
    async def calendar_job():
        calls.append(clock.now)

    @app.get("/ping")
    async def ping(req, res):
        await res.json({"name": name})

    app._scheduler_now__ = clock.now_fn
    app._scheduler_sleep__ = clock.sleep

    driver = await _start_protocol(app, protocol, client)
    stopped = False
    try:
        await _wait_for(lambda: len(calls) == 1, timeout=2)
        assert calls == [expected_target]
        assert clock.advances == [expected_delay]
        result = await client(app, path="/ping")
        assert result["status"] == 200
        await _stop_protocol(app, protocol, client, driver)
        stopped = True
    finally:
        if not stopped:
            await _stop_protocol(app, protocol, client, driver)


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_router_scheduler_runs_once_across_mounts_for_protocol(
    protocol, app_factory, asgi_client, rsgi_client,
):
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory(scheduler=True)
    router = Router()
    calls = []

    @router.scheduler(startup=True)
    async def router_job():
        calls.append("router")

    @router.get("/ping")
    async def ping(req, res):
        await res.json({"mounted": True})

    app.add_router("/api", router)
    app.add_router("/alt", router)

    driver = await _start_protocol(app, protocol, client, path="/api/ping")
    stopped = False
    try:
        await _wait_for(lambda: calls == ["router"], timeout=2)
        await asyncio.sleep(0.05)
        assert calls == ["router"]
        result = await client(app, path="/alt/ping")
        assert result["status"] == 200
        assert result["body"] == b'{"mounted":true}'
        await _stop_protocol(app, protocol, client, driver, path="/api/ping")
        stopped = True
    finally:
        if not stopped:
            await _stop_protocol(app, protocol, client, driver, path="/api/ping")


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_scheduler_disabled_does_not_run_for_protocol(
    protocol, app_factory, asgi_client, rsgi_client,
):
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory(scheduler=False)
    calls = []

    @app.scheduler(startup=True)
    async def disabled_job():
        calls.append("ran")

    @app.get("/ping")
    async def ping(req, res):
        await res.json({"ok": True})

    driver = await _start_protocol(app, protocol, client)
    stopped = False
    try:
        await asyncio.sleep(0.05)
        assert calls == []
        assert app._scheduler_started__ is False
        result = await client(app, path="/ping")
        assert result["status"] == 200
        await _stop_protocol(app, protocol, client, driver)
        stopped = True
    finally:
        if not stopped:
            await _stop_protocol(app, protocol, client, driver)


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_scheduler_errors_are_logged_and_do_not_break_protocol(
    protocol, app_factory, asgi_client, rsgi_client, monkeypatch, capsys,
):
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory(scheduler=True)
    calls = []
    logged = []

    def capture_error(msg, *args, **kwargs):
        logged.append(msg % args if args else str(msg))

    monkeypatch.setattr(scheduler_module.logger, "error", capture_error)

    @app.scheduler(startup=True)
    async def failing_job():
        calls.append("called")
        raise RuntimeError("scheduler boom")

    @app.get("/ping")
    async def ping(req, res):
        await res.json({"ok": True})

    driver = await _start_protocol(app, protocol, client)
    stopped = False
    try:
        await _wait_for(lambda: len(logged) == 1, timeout=2)
        await asyncio.sleep(0.05)
        assert calls == ["called"]
        assert "scheduler boom" in logged[0]
        assert "RuntimeError" in logged[0]
        assert "failing_job" in logged[0]
        captured = capsys.readouterr()
        assert "scheduler boom" in captured.err
        assert "RuntimeError" in captured.err

        result = await client(app, path="/ping")
        assert result["status"] == 200
        assert result["body"] == b'{"ok":true}'

        await _stop_protocol(app, protocol, client, driver)
        stopped = True
    finally:
        if not stopped:
            await _stop_protocol(app, protocol, client, driver)


@pytest.mark.asyncio
async def test_scheduler_fresh_db_and_cache_resources_per_run(
    app_factory, tmp_path, monkeypatch,
):
    created_clients = []
    created_cache_pools = []

    class FakePool:
        def __init__(self):
            self.disconnected = False

        async def disconnect(self):
            self.disconnected = True

    class FakeClient:
        def __init__(self, connection_pool):
            self.connection_pool = connection_pool
            self.closed = False
            self.data = {}

        async def ping(self):
            return True

        async def set(self, key, value, ex=None, nx=False):
            self.data[key] = value
            return True

        async def get(self, key):
            return self.data.get(key)

        async def aclose(self):
            self.closed = True

    def make_pool(*args, **kwargs):
        pool = FakePool()
        created_cache_pools.append(pool)
        return pool

    def make_client(connection_pool=None, **kwargs):
        client = FakeClient(connection_pool)
        created_clients.append(client)
        return client

    redis_asyncio = SimpleNamespace(
        BlockingConnectionPool=SimpleNamespace(from_url=make_pool),
        Redis=make_client,
    )
    redis_module = SimpleNamespace(asyncio=redis_asyncio)
    monkeypatch.setitem(sys.modules, "redis", redis_module)
    monkeypatch.setitem(sys.modules, "redis.asyncio", redis_asyncio)

    app = app_factory(
        scheduler=True,
        db_config={
            "db_type": DBType.SQLite,
            "file_path": str(tmp_path / "scheduler.db"),
        },
        cache_config={
            "cache_type": CacheType.Redis,
            "max_connections": 2,
            "cache_url": "redis://cache",
        },
    )
    await app.init_db_pool()
    app_pool = app.DB_POOL
    assert app.CACHE is None

    created_db_pools = []
    closed_db_pools = []
    original_create_db = app._create_db_pool__
    original_close_db = app._close_db_pool__

    async def tracking_create_db(config, *, announce=False):
        pool = await original_create_db(config, announce=announce)
        created_db_pools.append(pool)
        return pool

    async def tracking_close_db(pool):
        await original_close_db(pool)
        closed_db_pools.append(pool)

    monkeypatch.setattr(app, "_create_db_pool__", tracking_create_db)
    monkeypatch.setattr(app, "_close_db_pool__", tracking_close_db)

    clock = _ControlledClock(datetime(2026, 1, 1, 0, 0), allowed_sleeps=2)
    app._scheduler_now__ = clock.now_fn
    app._scheduler_sleep__ = clock.sleep
    runs = []

    @app.scheduler(every=1)
    async def resource_job(db, cache):
        row = await db.fetchrow("SELECT 1 AS value")
        await cache.set("run-key", "run-value")
        runs.append((db, cache, row, await cache.get("run-key")))

    await app.start_schedulers()
    try:
        await _wait_for(lambda: len(runs) == 2, timeout=2)
        assert len(created_db_pools) == 2
        assert len(closed_db_pools) == 2
        assert created_db_pools[0] is not created_db_pools[1]
        assert created_db_pools[0] is not app_pool
        assert created_db_pools[1] is not app_pool
        assert closed_db_pools == created_db_pools
        assert app.DB_POOL is app_pool

        assert len(created_clients) == 2
        assert len(created_cache_pools) == 2
        assert created_clients[0] is not created_clients[1]
        assert all(client.closed for client in created_clients)
        assert all(pool.disconnected for pool in created_cache_pools)
        assert app.CACHE is None and app.CACHE_POOL is None

        assert runs[0][0] is not runs[1][0]
        assert runs[0][1] is not runs[1][1]
        assert runs[0][2] == {"value": 1}
        assert runs[1][2] == {"value": 1}
        assert runs[0][3] == "run-value"
        assert runs[1][3] == "run-value"
    finally:
        await app.stop_schedulers()
        await app.shutdown_db_pool()


@pytest.mark.asyncio
async def test_scheduler_memory_cache_fallback_is_fresh_each_run(app_factory):
    app = app_factory(scheduler=True)
    clock = _ControlledClock(datetime(2026, 1, 1, 0, 0), allowed_sleeps=2)
    app._scheduler_now__ = clock.now_fn
    app._scheduler_sleep__ = clock.sleep
    runs = []

    @app.scheduler(every=1)
    async def cache_job(cache):
        previous = await cache.get("runner")
        await cache.set("runner", "set")
        runs.append((cache, previous))

    await app.start_schedulers()
    try:
        await _wait_for(lambda: len(runs) == 2, timeout=2)
        assert runs[0][0] is not runs[1][0]
        assert runs[0][0] is not app._memory_cache
        assert runs[1][0] is not app._memory_cache
        assert [item[1] for item in runs] == [None, None]
    finally:
        await app.stop_schedulers()


@pytest.mark.asyncio
async def test_scheduler_injects_app_and_state(app_factory):
    app = app_factory(scheduler=True)
    app.state.shared = "state-value"
    seen = []

    @app.scheduler(startup=True)
    async def app_job(app):
        seen.append(("app", app))

    @app.scheduler(startup=True)
    async def state_job(state):
        seen.append(("state", state.shared))

    await app.start_schedulers()
    try:
        await _wait_for(lambda: len(seen) == 2, timeout=2)
        assert ("state", "state-value") in seen
        assert ("app", app) in seen
    finally:
        await app.stop_schedulers()


@pytest.mark.asyncio
async def test_scheduler_missing_db_config_is_logged_and_skipped(
    app_factory, monkeypatch, capsys,
):
    app = app_factory(scheduler=True)
    logged = []
    values = []

    def capture_error(msg, *args, **kwargs):
        logged.append(msg % args if args else str(msg))

    monkeypatch.setattr(scheduler_module.logger, "error", capture_error)

    @app.scheduler(startup=True)
    async def needs_db(db):
        values.append(db)

    await app.start_schedulers()
    try:
        await _wait_for(lambda: len(logged) == 1, timeout=2)
        await asyncio.sleep(0.05)
        assert values == []
        assert "db_config is not configured" in logged[0]
        assert "db_config is not configured" in capsys.readouterr().err
    finally:
        await app.stop_schedulers()


@pytest.mark.asyncio
async def test_scheduler_error_does_not_stop_later_runs(
    app_factory, monkeypatch, capsys,
):
    app = app_factory(scheduler=True)
    logged = []

    def capture_error(msg, *args, **kwargs):
        logged.append(msg % args if args else str(msg))

    monkeypatch.setattr(scheduler_module.logger, "error", capture_error)
    clock = _ControlledClock(datetime(2026, 1, 1, 0, 0), allowed_sleeps=2)
    app._scheduler_now__ = clock.now_fn
    app._scheduler_sleep__ = clock.sleep
    runs = []

    @app.scheduler(every=1)
    async def flaky_job():
        runs.append(len(runs) + 1)
        if len(runs) == 1:
            raise RuntimeError("transient scheduler failure")

    await app.start_schedulers()
    try:
        await _wait_for(lambda: len(runs) == 2, timeout=2)
        await asyncio.sleep(0.05)
        assert runs == [1, 2]
        assert len(logged) == 1
        assert "transient scheduler failure" in logged[0]
        assert "transient scheduler failure" in capsys.readouterr().err
    finally:
        await app.stop_schedulers()
