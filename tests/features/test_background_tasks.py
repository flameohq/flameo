import asyncio
import importlib
import json
import sqlite3
import sys
import warnings
from pathlib import Path

import pytest

import flameo.workers as workers
from flameo import CacheType, DBType
from flameo.endpoint_cache import MemoryCacheStore
from flameo.workers import DEFAULT_TASK_EVENT


RESULTS = []
RETRY_STATE = []
FAIL_STATE = []


async def add_task(i, j):
    RESULTS.append(i + j)


async def noop_task():
    return None


async def db_cache_task(db, cache):
    await db.execute("CREATE TABLE IF NOT EXISTS task_probe (id INTEGER)")
    await cache.set("task-key", "task-value")
    RESULTS.append(await cache.get("task-key"))


async def flaky_task():
    RETRY_STATE.append(1)
    if len(RETRY_STATE) < 3:
        raise RuntimeError("transient")


async def always_fail_task():
    FAIL_STATE.append(1)
    raise RuntimeError("permanent")


def _register_endpoint(app, kind, path, handler, method="post"):
    if kind == "app":
        getattr(app, method)(path)(handler)
        return path

    from flameo import Router

    router = Router()
    getattr(router, method)(path)(handler)
    app.use_router("/api", router)
    return "/api" + path


async def _wait_for(predicate, timeout=5.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0.01)


async def _stop_app(app):
    await app.stop_workers()
    await app._shutdown_task_broker__()


def _task_rows(tmp_path):
    path = tmp_path / workers.DEFAULT_SQLITE_FILENAME
    conn = sqlite3.connect(path)
    rows = conn.execute(
        "SELECT id, event, task, status, attempts FROM flameo_background_tasks"
    ).fetchall()
    conn.close()
    return rows


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
@pytest.mark.parametrize("endpoint_kind", ["app", "router"])
async def test_background_task_runs_for_app_and_router(
    protocol, endpoint_kind, app_factory, asgi_client, rsgi_client, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    RESULTS.clear()
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory(worker=True, worker_count=2)
    await app.start_workers()
    try:
        async def handler(req, res):
            res.finish(add_task, 1, 2)
            await res.send("queued")

        path = _register_endpoint(app, endpoint_kind, "/background", handler)
        response = await client(app, "POST", path)
        assert response["body"] == b"queued"
        await _wait_for(lambda: RESULTS == [3])
        await _wait_for(lambda: _task_rows(tmp_path) == [])
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
async def test_custom_event_and_default_event_are_consumed(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    RESULTS.clear()
    app = app_factory(worker=True, subscribe_to=["custom_event"])
    await app.start_workers()
    try:
        @app.get("/events")
        async def handler(req, res):
            res.finish(add_task, 1, 2, event="custom_event")
            res.finish(add_task, 3, 4)
            await res.send("queued")

        response = await asgi_client(app, path="/events")
        assert response["body"] == b"queued"
        await _wait_for(lambda: sorted(RESULTS) == [3, 7])
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
async def test_unsubscribed_event_stays_pending(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    RESULTS.clear()
    app = app_factory(worker=True, subscribe_to=[])
    await app.start_workers()
    try:
        @app.get("/other")
        async def handler(req, res):
            res.finish(add_task, 1, 2, event="other_event")
            await res.send("queued")

        response = await asgi_client(app, path="/other")
        assert response["body"] == b"queued"
        await asyncio.sleep(0.1)
        assert RESULTS == []
        rows = _task_rows(tmp_path)
        assert len(rows) == 1
        assert rows[0][1] == "other_event"
        assert rows[0][3] == "pending"
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_publish_failure_returns_500(
    protocol, app_factory, asgi_client, rsgi_client,
):
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory()

    class BrokenBroker:
        async def publish(self, *args, **kwargs):
            raise RuntimeError("broker down")

    app._task_broker__ = BrokenBroker()

    @app.get("/broken")
    async def handler(req, res):
        res.finish(noop_task)
        await res.send("never")

    response = await client(app, path="/broken")
    assert response["status"] == 500
    assert response["body"] == b"Internal Server Error"


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["asgi", "rsgi"])
async def test_streaming_publishes_only_at_stream_end(
    protocol, app_factory, asgi_client, rsgi_client, fake_task_broker,
):
    client = asgi_client if protocol == "asgi" else rsgi_client
    app = app_factory()
    app._task_broker__ = fake_task_broker
    observed = {}

    @app.get("/stream")
    async def handler(req, res):
        res.finish(noop_task)
        await res.stream("data: one\n\n")
        observed["before_end"] = len(fake_task_broker.published)
        await res.end("data: done\n\n")

    response = await client(app, path="/stream")
    assert response["status"] in (200, None)
    assert observed["before_end"] == 0
    assert len(fake_task_broker.published) == 1


@pytest.mark.asyncio
async def test_db_and_cache_are_injected_like_handlers(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    RESULTS.clear()
    app = app_factory(
        worker=True,
        db_config={
            "db_type": DBType.SQLite,
            "file_path": str(tmp_path / "app.db"),
        },
        cache_config={
            "cache_type": CacheType.Redis,
            "max_connections": 2,
            "cache_url": "redis://localhost/0",
        },
    )
    await app.init_db_pool()
    app.CACHE = MemoryCacheStore()
    await app.start_workers()
    try:
        @app.get("/inject")
        async def handler(req, res):
            res.finish(db_cache_task)
            await res.send("queued")

        response = await asgi_client(app, path="/inject")
        assert response["body"] == b"queued"
        await _wait_for(lambda: RESULTS == ["task-value"])
    finally:
        await _stop_app(app)
        await app.shutdown_db_pool()
        app.CACHE = None


@pytest.mark.asyncio
async def test_missing_db_config_fails_task(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    RESULTS.clear()
    app = app_factory(worker=True)
    await app.start_workers()
    try:
        @app.get("/missing-db")
        async def handler(req, res):
            res.finish(db_cache_task)
            await res.send("queued")

        response = await asgi_client(app, path="/missing-db")
        assert response["body"] == b"queued"
        await _wait_for(
            lambda: any(row[3] == "failed" for row in _task_rows(tmp_path))
        )
        assert RESULTS == []
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
async def test_retries_until_success(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(workers, "retry_delay", lambda attempt: 0.01)
    RETRY_STATE.clear()
    app = app_factory(worker=True)
    await app.start_workers()
    try:
        @app.get("/flaky")
        async def handler(req, res):
            res.finish(flaky_task)
            await res.send("queued")

        response = await asgi_client(app, path="/flaky")
        assert response["body"] == b"queued"
        await _wait_for(lambda: len(RETRY_STATE) == 3)
        await _wait_for(lambda: _task_rows(tmp_path) == [])
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
async def test_exhausted_task_is_failed_and_logged(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(workers, "retry_delay", lambda attempt: 0.01)
    FAIL_STATE.clear()
    log_calls = []

    class Recorder:
        def error(self, msg, *args, **kwargs):
            log_calls.append((msg, args))

    monkeypatch.setattr(workers, "logger", Recorder())
    app = app_factory(worker=True)
    await app.start_workers()
    try:
        @app.get("/fail")
        async def handler(req, res):
            res.finish(always_fail_task)
            await res.send("queued")

        response = await asgi_client(app, path="/fail")
        assert response["body"] == b"queued"
        # Wait for the terminal row state: FAIL_STATE hits 3 when the
        # third attempt STARTS, but the row only flips processing ->
        # failed after that attempt raises and the worker commits the
        # failure bookkeeping — reading the rows too early catches
        # 'processing' under load.
        def _exhausted():
            rows_now = _task_rows(tmp_path)
            return (
                len(FAIL_STATE) == 3
                and len(rows_now) == 1
                and rows_now[0][3] == "failed"
            )

        await _wait_for(_exhausted)
        rows = _task_rows(tmp_path)
        assert len(rows) == 1
        assert rows[0][3] == "failed"
        assert rows[0][4] == 3
        assert any(
            "background task" in call[0]
            and call[1]
            and call[1][0] == "exhausted"
            for call in log_calls
        )
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
async def test_task_imports_from_subfolder(
    app_factory, tmp_path, monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    package = tmp_path / "task_pkg" / "sub"
    package.mkdir(parents=True)
    (tmp_path / "task_pkg" / "__init__.py").write_text("", encoding="utf-8")
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "tasks.py").write_text(
        "from pathlib import Path\n"
        "async def write_task(path, value):\n"
        "    Path(path).write_text(value)\n",
        encoding="utf-8",
    )

    sys.path.insert(0, str(tmp_path))
    try:
        importlib.invalidate_caches()
        tasks_module = importlib.import_module("task_pkg.sub.tasks")
        output = tmp_path / "task-output.txt"
        app = app_factory(worker=True, task_modules=["task_pkg.sub.tasks"])
        publisher = app._prepare_task__(
            tasks_module.write_task,
            (str(output), "from-subfolder"),
            {},
            DEFAULT_TASK_EVENT,
        )
        await publisher()
        app._task_registry__.clear()
        for name in list(sys.modules):
            if name == "task_pkg" or name.startswith("task_pkg."):
                del sys.modules[name]

        await app.start_workers()
        try:
            await _wait_for(lambda: output.exists())
            assert output.read_text(encoding="utf-8") == "from-subfolder"
        finally:
            await _stop_app(app)
    finally:
        if str(tmp_path) in sys.path:
            sys.path.remove(str(tmp_path))


@pytest.mark.asyncio
async def test_disallowed_task_module_is_rejected(app_factory, tmp_path):
    app = app_factory(worker=True)
    with pytest.raises(workers.TaskDefinitionError, match="not allowed"):
        await app._handle_task__({
            "id": "evil",
            "event": DEFAULT_TASK_EVENT,
            "task": "asyncio:sleep",
            "args": [0],
            "kwargs": {},
            "root": str(tmp_path),
        })


@pytest.mark.asyncio
async def test_prepared_task_envelope_omits_root(app_factory, fake_task_broker):
    app = app_factory()
    app._task_broker__ = fake_task_broker
    publisher = app._prepare_task__(add_task, (1, 2), {}, DEFAULT_TASK_EVENT)
    await publisher()
    payload = json.loads(fake_task_broker.published[-1]["body"])
    assert "root" not in payload
    assert payload["task"].endswith(":add_task")


def test_task_modules_validation():
    from flameo import Flameo

    with pytest.raises(TypeError, match="task_modules"):
        Flameo(task_modules="app.tasks")
    with pytest.raises(ValueError, match="non-empty module names"):
        Flameo(task_modules=[""])
    with pytest.raises(ValueError, match="invalid module name"):
        Flameo(task_modules=["app..tasks"])
    with pytest.raises(ValueError, match="invalid module name"):
        Flameo(task_modules=["app-tasks"])
    app = Flameo(task_modules=["app.tasks", "app.tasks"])
    assert "app.tasks" in app._task_allowed_modules__


def test_sync_task_is_rejected(app_factory):
    def sync_task():
        return None

    app = app_factory()

    with pytest.raises(TypeError, match="must be async"):
        app._prepare_task__(sync_task, (), {}, DEFAULT_TASK_EVENT)


def test_invalid_event_and_non_serializable_args_are_rejected(app_factory):
    app = app_factory()

    with pytest.raises(ValueError):
        app._prepare_task__(noop_task, (), {}, "bad event")
    with pytest.raises(TypeError):
        app._prepare_task__(noop_task, (object(),), {}, DEFAULT_TASK_EVENT)


def test_rsgi_init_schedules_worker_startup(app_factory):
    app = app_factory(worker=True)

    class FakeLoop:
        def __init__(self):
            self.tasks = []

        def create_task(self, coro):
            coro.close()
            task = object()
            self.tasks.append(task)
            return task

    loop = FakeLoop()
    app.__rsgi_init__(loop)
    assert len(loop.tasks) == 1


@pytest.mark.asyncio
async def test_lifespan_starts_and_stops_workers(app_factory, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    app = app_factory(worker=True)

    incoming = iter([{"type": "lifespan.startup"}, {"type": "lifespan.shutdown"}])
    sent = []

    async def receive():
        return next(incoming)

    async def send(event):
        sent.append(event)

    await app.lifespan({"type": "lifespan"}, receive, send)
    assert [event["type"] for event in sent] == [
        "lifespan.startup.complete",
        "lifespan.shutdown.complete",
    ]
    assert app._worker_started__ is False
    assert app._task_broker__ is None


# ---------------- M6: task_key signed envelopes -----------------------

_TASK_KEY = "task-key-0123456789"


def _spy_publish(app):
    """Capture the serialized body of the next published envelope."""
    broker = app._get_task_broker__()
    captured = {}
    original = broker.publish

    async def spy(event, task_id, task_path, body):
        captured["body"] = body
        return await original(event, task_id, task_path, body)

    broker.publish = spy
    return captured


@pytest.mark.asyncio
async def test_task_key_signs_published_envelopes(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    # M6: with task_key=... every published envelope carries an HMAC the
    # worker can verify; tampering with the payload invalidates it.
    monkeypatch.chdir(tmp_path)
    app = app_factory(task_key=_TASK_KEY)
    captured = _spy_publish(app)

    @app.get("/go")
    async def go(req, res):
        res.finish(add_task, 1, 2)
        await res.send("queued")

    response = await asgi_client(app, path="/go")
    assert response["body"] == b"queued"

    payload = json.loads(captured["body"])
    assert len(payload["sig"]) == 64
    key = _TASK_KEY.encode()
    assert workers.verify_envelope(payload, key) is True

    payload["args"] = [999]
    assert workers.verify_envelope(payload, key) is False
    del payload["sig"]
    assert workers.verify_envelope(payload, key) is False


@pytest.mark.asyncio
async def test_without_task_key_publishes_unsigned(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    # Backward compatibility: no task_key → no sig field, exactly the
    # legacy wire format.
    monkeypatch.chdir(tmp_path)
    app = app_factory()
    captured = _spy_publish(app)

    @app.get("/go")
    async def go(req, res):
        res.finish(add_task, 1, 2)
        await res.send("queued")

    await asgi_client(app, path="/go")
    payload = json.loads(captured["body"])
    assert "sig" not in payload


@pytest.mark.asyncio
async def test_task_key_end_to_end_worker_executes(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    # Signed publish → worker verifies → task runs (the happy path must
    # not be broken by verification).
    monkeypatch.chdir(tmp_path)
    RESULTS.clear()
    app = app_factory(worker=True, task_key=_TASK_KEY)
    await app.start_workers()
    try:
        @app.get("/go")
        async def go(req, res):
            res.finish(add_task, 1, 2)
            await res.send("queued")

        response = await asgi_client(app, path="/go")
        assert response["body"] == b"queued"
        await _wait_for(lambda: RESULTS == [3])
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
async def test_worker_drops_tampered_envelope(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    # Corrupt the signature in the stored payload: the worker must mark
    # the row failed and never execute the task.
    monkeypatch.chdir(tmp_path)
    RESULTS.clear()
    app = app_factory(worker=True, task_key=_TASK_KEY)

    @app.get("/go")
    async def go(req, res):
        res.finish(add_task, 1, 2)
        await res.send("queued")

    await asgi_client(app, path="/go")

    conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
    row = conn.execute(
        "SELECT id, payload FROM flameo_background_tasks"
    ).fetchone()
    payload = json.loads(row[1])
    payload["sig"] = "0" * 64
    conn.execute(
        "UPDATE flameo_background_tasks SET payload = ? WHERE id = ?",
        (json.dumps(payload), row[0]),
    )
    conn.commit()
    conn.close()

    await app.start_workers()
    try:
        await _wait_for(
            lambda: any(r[3] == "failed" for r in _task_rows(tmp_path)),
        )
        assert RESULTS == []
    finally:
        await _stop_app(app)


@pytest.mark.asyncio
async def test_worker_without_task_key_warns_once(
    app_factory, tmp_path, monkeypatch,
):
    # Unsigned operation keeps working but warns once so the trust
    # boundary is explicit.
    monkeypatch.chdir(tmp_path)
    app = app_factory(worker=True)

    with pytest.warns(UserWarning, match="unsigned"):
        await app.start_workers()
    await app.stop_workers()

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        await app.start_workers()
    assert not [w for w in caught if "unsigned" in str(w.message)]
    await _stop_app(app)
