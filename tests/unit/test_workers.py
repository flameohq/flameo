import asyncio
import json
import sqlite3
import sys
import time

import pytest

import flameo.workers as workers
from flameo.workers import (
    DEFAULT_TASK_EVENT,
    RabbitMQBroker,
    SQLiteBroker,
    normalize_worker_config,
    resolve_task,
    retry_delay,
    serialize_envelope,
    sign_envelope,
    task_identity,
    task_meta,
    validate_event,
    validate_task_call,
    verify_envelope,
)


async def module_task(value, sink):
    sink.append(value)


TASK_PATH = task_identity(module_task)[0]


def _envelope(task_id="task-1", event=DEFAULT_TASK_EVENT, args=None, kwargs=None):
    return {
        "id": task_id,
        "event": event,
        "task": TASK_PATH,
        "args": args if args is not None else [1],
        "kwargs": kwargs or {},
        "created_at": time.time(),
    }


def test_flameo_worker_constructor_validation():
    from flameo import Flameo

    with pytest.raises(ValueError, match="worker must be a boolean"):
        Flameo(worker="yes")
    with pytest.raises(ValueError, match="worker_count"):
        Flameo(worker_count=0)
    with pytest.raises(ValueError, match="subscribe_to"):
        Flameo(subscribe_to="email")
    with pytest.raises(ValueError, match="RabbitMQ-only"):
        Flameo(worker_config={"driver": "sqlite"})
    with pytest.raises(ValueError, match="task_timeout"):
        Flameo(task_timeout=0)


def test_worker_config_sqlite_default_and_rabbitmq_only():
    assert normalize_worker_config(None) == {"driver": "sqlite"}
    assert normalize_worker_config({}) == {"driver": "sqlite"}

    config = normalize_worker_config(
        {
            "rabbitmq_url": "amqp://guest:guest@localhost/",
            "durable": False,
            "max_attempts": 5,
            "queue_prefix": "myapp.tasks",
        }
    )
    assert config == {
        "driver": "rabbitmq",
        "rabbitmq_url": "amqp://guest:guest@localhost/",
        "durable": False,
        "max_attempts": 5,
        "queue_prefix": "myapp.tasks",
    }

    default_config = normalize_worker_config({"rabbitmq_url": "amqp://x"})
    assert default_config["max_attempts"] == 3
    assert default_config["durable"] is True

    with pytest.raises(ValueError, match="RabbitMQ-only"):
        normalize_worker_config({"driver": "sqlite"})
    with pytest.raises(ValueError, match="RabbitMQ-only"):
        normalize_worker_config({"path": "tasks.db"})
    with pytest.raises(ValueError, match="max_attempts"):
        normalize_worker_config({"rabbitmq_url": "amqp://x", "max_attempts": 0})
    with pytest.raises(ValueError, match="max_attempts"):
        normalize_worker_config({"rabbitmq_url": "amqp://x", "max_attempts": True})
    with pytest.raises(ValueError, match="queue_prefix"):
        normalize_worker_config({"rabbitmq_url": "amqp://x", "queue_prefix": "bad prefix"})


def test_event_validation():
    assert validate_event("background_event") == "background_event"
    assert validate_event("user.created:1") == "user.created:1"
    for value in ("", "bad event", "x" * 129, 3):
        with pytest.raises(ValueError):
            validate_event(value)


def test_task_meta_and_binding_rules():
    async def valid(i, j, db, cache):
        return i + j

    meta = task_meta(valid)
    assert meta.injected == ("db", "cache")
    assert meta.takes_db is True
    assert meta.takes_cache is True
    validate_task_call(valid, (1, 2), {}, meta)

    with pytest.raises(TypeError, match="injected"):
        validate_task_call(valid, (1, 2), {"db": object()}, meta)

    async def missing_argument(i, j):
        return i + j

    with pytest.raises(TypeError, match="invalid background task arguments"):
        validate_task_call(missing_argument, (1,), {})

    def sync_task():
        return None

    with pytest.raises(TypeError, match="must be async"):
        task_meta(sync_task)

    async def bad_order(db, value):
        return value

    with pytest.raises(TypeError, match="after all payload"):
        task_meta(bad_order)

    async def varargs(*args):
        return args

    with pytest.raises(TypeError, match="cannot declare"):
        task_meta(varargs)


def test_task_identity_and_resolution_accept_module_functions():
    path, module, qualname, root = task_identity(module_task)
    assert path == TASK_PATH
    assert module == module_task.__module__
    assert qualname == "module_task"
    assert root
    assert resolve_task(path, {}, allowed_modules={module}) is module_task
    assert resolve_task(path, {path: module_task}, allowed_modules=set()) is module_task


def test_resolution_rejects_disallowed_modules_qualnames_and_reexports(monkeypatch):
    module = module_task.__module__

    with pytest.raises(workers.TaskDefinitionError, match="not allowed"):
        resolve_task("asyncio:create_subprocess_shell", {}, allowed_modules={module})
    with pytest.raises(workers.TaskDefinitionError, match="not allowed"):
        resolve_task("asyncio:sleep", {}, allowed_modules={module})
    with pytest.raises(workers.TaskDefinitionError, match="not allowed"):
        resolve_task(f"{module}:module_task", {}, allowed_modules=None)
    with pytest.raises(workers.TaskDefinitionError, match="not allowed"):
        resolve_task(f"{module}:module_task", {}, allowed_modules=set())

    with pytest.raises(workers.TaskDefinitionError, match="invalid task qualname"):
        resolve_task(f"{module}:__builtins__", {}, allowed_modules={module})
    with pytest.raises(workers.TaskDefinitionError, match="invalid task qualname"):
        resolve_task(f"{module}:_private", {}, allowed_modules={module})

    monkeypatch.setattr(
        sys.modules[module],
        "reexported_shell",
        asyncio.create_subprocess_shell,
        raising=False,
    )
    with pytest.raises(workers.TaskDefinitionError, match="not defined in an allowed module"):
        resolve_task(
            f"{module}:reexported_shell", {}, allowed_modules={module},
        )

    with pytest.raises(workers.TaskDefinitionError, match="invalid task path"):
        resolve_task(123, {}, allowed_modules={module})


def test_serialization_rejects_non_json_values_and_oversized_payloads():
    body = serialize_envelope(_envelope())
    assert b"task-1" in body

    with pytest.raises(TypeError):
        serialize_envelope(_envelope(args=[object()]))
    with pytest.raises(TypeError):
        serialize_envelope(_envelope(kwargs={1: "x"}))
    with pytest.raises(TypeError):
        serialize_envelope(_envelope(args=[float("nan")]))
    with pytest.raises(ValueError, match="exceeds"):
        serialize_envelope(_envelope(args=["x" * (workers.MAX_TASK_PAYLOAD_BYTES + 1)]))


def test_task_failure_writes_to_log_file(tmp_path, monkeypatch):
    from flameo.logger import FlameoLogger

    log = FlameoLogger(log_dir=str(tmp_path / "logs"))
    monkeypatch.setattr(workers, "logger", log)
    try:
        workers.log_task_failure(
            {
                "id": "task-1",
                "event": "background_event",
                "task": "module:task",
            },
            attempts=3,
            worker_id="1234:abc",
            exc=RuntimeError("boom"),
            exhausted=True,
        )
        log.flush()

        deadline = time.time() + 3
        files = []
        text = ""
        while time.time() < deadline:
            files = list((tmp_path / "logs").glob("*.log"))
            if files:
                text = files[0].read_text(encoding="utf-8")
                if "background task exhausted" in text:
                    break
            time.sleep(0.02)

        assert files
        assert "background task exhausted" in text
        assert "task-1" in text
        assert "background_event" in text
        assert "module:task" in text
        assert "attempt=3" in text
        assert "RuntimeError: boom" in text
    finally:
        log.stop()


def test_task_failure_log_sanitizes_hostile_payload_and_exc(tmp_path, monkeypatch):
    # M7: broker-controlled payload fields (id/event/task) and handler
    # exception text must not forge log lines or carry ANSI escapes
    # into the file. The hostile values survive as visible escapes.
    from flameo.logger import FlameoLogger

    log = FlameoLogger(log_dir=str(tmp_path / "logs"))
    monkeypatch.setattr(workers, "logger", log)
    try:
        workers.log_task_failure(
            {
                "id": "task-1\r\n2026-01-01 00:00:00 [INFO] flameo.fake - ok",
                "event": "evt\x1b[31m",
                "task": "mod:fn\nFORGED",
            },
            attempts=1,
            worker_id="1:abc",
            exc=ValueError("bad input\r\n[ERROR] forged\x1b[0m"),
            exhausted=False,
        )
        log.flush()

        deadline = time.time() + 5
        files = []
        text = ""
        while time.time() < deadline:
            files = list((tmp_path / "logs").glob("*.log"))
            if files:
                text = files[0].read_text(encoding="utf-8")
                if "background task failed" in text:
                    break
            time.sleep(0.02)

        assert files
        assert "background task failed" in text
        # No raw control bytes reached the file.
        assert "\r" not in text
        assert "\x1b" not in text
        # The forged INFO line exists only as an escaped continuation.
        assert "\n2026-01-01 00:00:00 [INFO] flameo.fake" not in text
        assert r"\r\n2026-01-01 00:00:00 [INFO] flameo.fake" in text
        assert r"\nFORGED" in text
        assert r"\x1b[31m" in text
        assert r"\x1b[0m" in text
        # One physical line: the record itself, nothing after it.
        assert len(text.splitlines()) == 1
    finally:
        log.stop()


@pytest.mark.asyncio
async def test_rabbitmq_missing_aio_pika_raises_install_hint(monkeypatch):
    broker = RabbitMQBroker(
        url="amqp://guest:guest@localhost/",
        durable=True,
        max_attempts=3,
        queue_prefix="myapp.tasks",
    )
    monkeypatch.setitem(sys.modules, "aio_pika", None)

    with pytest.raises(ValueError) as excinfo:
        await broker.start()

    assert str(excinfo.value) == (
        "[flameo] aio-pika is not installed. Install it with\n\n"
        "pip install aio-pika."
    )
    assert broker._connection is None


@pytest.mark.asyncio
async def test_start_task_broker_surfaces_missing_aio_pika_on_stderr(
    monkeypatch, capsys,
):
    from flameo import Flameo

    monkeypatch.setitem(sys.modules, "aio_pika", None)
    app = Flameo(worker_config={"rabbitmq_url": "amqp://guest:guest@localhost/"})

    with pytest.raises(ValueError):
        await app._start_task_broker__()

    captured = capsys.readouterr()
    assert (
        "[flameo] aio-pika is not installed. Install it with\n\n"
        "pip install aio-pika."
    ) in captured.err


@pytest.mark.asyncio
async def test_rabbitmq_connection_prints_success_message(monkeypatch, capsys):
    connected = []

    class FakeChannel:
        async def set_qos(self, **kwargs):
            pass

    class FakeConnection:
        is_closed = False

        async def channel(self, **kwargs):
            return FakeChannel()

        async def close(self):
            pass

    async def fake_connect(url):
        connected.append(url)
        return FakeConnection()

    fake_aio_pika = type(
        "FakeAioPika",
        (),
        {"connect_robust": staticmethod(fake_connect)},
    )
    monkeypatch.setitem(sys.modules, "aio_pika", fake_aio_pika)

    broker = RabbitMQBroker(
        url="amqp://guest:guest@localhost/",
        durable=True,
        max_attempts=3,
        queue_prefix="myapp.tasks",
    )
    await broker.start()
    await broker.start()

    captured = capsys.readouterr()
    assert captured.out == "[flameo] RabbitMQ has been connected successfully\n"
    assert connected == ["amqp://guest:guest@localhost/"]
    assert broker._connection is not None

    await broker.close()
    assert broker._connection is None


def test_rabbitmq_queue_names_and_retry_delay():
    broker = RabbitMQBroker(
        url="amqp://guest:guest@localhost/",
        durable=True,
        max_attempts=3,
        queue_prefix="myapp.tasks",
    )
    assert broker._queue_name("emails") == "myapp.tasks.emails"
    assert broker._retry_queue_name("emails", 1) == "myapp.tasks.emails.retry.1"
    assert broker._dead_queue_name("emails") == "myapp.tasks.emails.dead"
    assert [retry_delay(attempt) for attempt in (1, 2, 3, 10)] == [1, 2, 4, 60]


@pytest.mark.asyncio
async def test_rabbitmq_route_failure_uses_retry_then_dead_queue():
    broker = RabbitMQBroker(
        url="amqp://guest:guest@localhost/",
        durable=True,
        max_attempts=3,
        queue_prefix="myapp.tasks",
    )
    routed = []

    async def fake_publish(queue_name, body, **kwargs):
        routed.append((queue_name, kwargs["attempts"]))

    broker._publish_to_named_queue = fake_publish

    class FakeMessage:
        body = b"{}"

        def __init__(self):
            self.acked = False
            self.nacked = None

        async def ack(self):
            self.acked = True

        async def nack(self, requeue=False):
            self.nacked = requeue

    payload = {
        "id": "task-1",
        "event": "emails",
        "task": "module:task",
    }

    message = FakeMessage()
    await broker._route_failure(message, payload, 1, RuntimeError("boom"), False)
    assert routed == [("myapp.tasks.emails.retry.1", 2)]
    assert message.acked is True

    routed.clear()
    message = FakeMessage()
    await broker._route_failure(message, payload, 3, RuntimeError("boom"), False)
    assert routed == [("myapp.tasks.emails.dead", 3)]
    assert message.acked is True


@pytest.mark.asyncio
async def test_sqlite_publish_claim_complete_and_delete(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    broker = SQLiteBroker()
    await broker.start()
    try:
        body = serialize_envelope(_envelope())
        await broker.publish(DEFAULT_TASK_EVENT, "task-1", "m:f", body)

        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        row = conn.execute(
            "SELECT status, attempts FROM flameo_background_tasks WHERE id='task-1'"
        ).fetchone()
        assert row == ("pending", 0)
        conn.close()

        claimed = await broker._claim((DEFAULT_TASK_EVENT,), "worker-1")
        assert claimed["id"] == "task-1"
        assert claimed["attempts"] == 1
        assert await broker._claim((DEFAULT_TASK_EVENT,), "worker-2") is None

        await broker._complete("task-1")
        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        count = conn.execute(
            "SELECT COUNT(*) FROM flameo_background_tasks"
        ).fetchone()[0]
        conn.close()
        assert count == 0
    finally:
        await broker.close()


@pytest.mark.asyncio
async def test_sqlite_concurrent_claims_do_not_duplicate(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    first = SQLiteBroker()
    second = SQLiteBroker()
    await first.start()
    await second.start()
    try:
        for index in range(2):
            await first.publish(
                DEFAULT_TASK_EVENT,
                f"task-{index}",
                "m:f",
                serialize_envelope(_envelope(task_id=f"task-{index}")),
            )

        rows = await asyncio.gather(
            first._claim((DEFAULT_TASK_EVENT,), "worker-a"),
            second._claim((DEFAULT_TASK_EVENT,), "worker-b"),
        )
        ids = {row["id"] for row in rows if row is not None}
        assert ids == {"task-0", "task-1"}
    finally:
        await first.close()
        await second.close()


@pytest.mark.asyncio
async def test_sqlite_retry_backoff_and_exhaustion(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    broker = SQLiteBroker(max_attempts=2)
    await broker.start()
    try:
        await broker.publish(
            DEFAULT_TASK_EVENT, "task-1", "m:f", serialize_envelope(_envelope())
        )
        claimed = await broker._claim((DEFAULT_TASK_EVENT,), "worker-1")
        await broker._fail("task-1", RuntimeError("boom"), claimed["attempts"], False)

        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        row = conn.execute(
            "SELECT status, attempts, next_attempt_at FROM flameo_background_tasks "
            "WHERE id='task-1'"
        ).fetchone()
        conn.close()
        assert row[0] == "pending"
        assert row[1] == 1
        assert row[2] > time.time()

        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        conn.execute(
            "UPDATE flameo_background_tasks SET next_attempt_at=0 WHERE id='task-1'"
        )
        conn.commit()
        conn.close()

        claimed = await broker._claim((DEFAULT_TASK_EVENT,), "worker-1")
        await broker._fail("task-1", RuntimeError("again"), claimed["attempts"], False)
        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        row = conn.execute(
            "SELECT status, attempts FROM flameo_background_tasks WHERE id='task-1'"
        ).fetchone()
        conn.close()
        assert row == ("failed", 2)
    finally:
        await broker.close()


@pytest.mark.asyncio
async def test_sqlite_stale_processing_row_is_recovered(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    broker = SQLiteBroker()
    await broker.start()
    try:
        await broker.publish(
            DEFAULT_TASK_EVENT, "task-1", "m:f", serialize_envelope(_envelope())
        )
        await broker._claim((DEFAULT_TASK_EVENT,), "dead-worker")
        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        conn.execute(
            "UPDATE flameo_background_tasks SET claimed_at=? WHERE id='task-1'",
            (time.time() - broker.claim_timeout - 1,),
        )
        conn.commit()
        conn.close()

        await broker._sweep_stale()
        claimed = await broker._claim((DEFAULT_TASK_EVENT,), "worker-2")
        assert claimed["id"] == "task-1"
    finally:
        await broker.close()


@pytest.mark.asyncio
async def test_sqlite_worker_runs_task_and_ignores_unsubscribed_events(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    broker = SQLiteBroker()
    await broker.start()
    seen = []
    handled = asyncio.Event()

    async def handler(payload):
        seen.append(payload["args"])
        handled.set()

    try:
        await broker.publish(
            "other_event",
            "other-1",
            "m:f",
            serialize_envelope(_envelope(task_id="other-1", event="other_event")),
        )
        await broker.start_consumers(
            (DEFAULT_TASK_EVENT,), handler, concurrency=2, task_timeout=5
        )
        await asyncio.sleep(0.05)
        assert seen == []

        await broker.publish(
            DEFAULT_TASK_EVENT,
            "task-1",
            "m:f",
            serialize_envelope(_envelope()),
        )
        await asyncio.wait_for(handled.wait(), timeout=2)
        for _ in range(50):
            conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
            count = conn.execute(
                "SELECT COUNT(*) FROM flameo_background_tasks WHERE id='task-1'"
            ).fetchone()[0]
            conn.close()
            if count == 0:
                break
            await asyncio.sleep(0.01)
        assert seen == [[1]]

        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        rows = conn.execute(
            "SELECT id, status FROM flameo_background_tasks ORDER BY id"
        ).fetchall()
        conn.close()
        assert rows == [("other-1", "pending")]
    finally:
        await broker.close()


@pytest.mark.asyncio
async def test_sqlite_worker_logs_and_retries_failures(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(workers, "retry_delay", lambda attempt: 0.01)
    broker = SQLiteBroker(max_attempts=2)
    await broker.start()
    attempts = []
    done = asyncio.Event()

    async def handler(payload):
        attempts.append(payload["id"])
        if len(attempts) >= 2:
            done.set()
        raise RuntimeError("nope")

    try:
        await broker.publish(
            DEFAULT_TASK_EVENT, "task-1", "m:f", serialize_envelope(_envelope())
        )
        await broker.start_consumers(
            (DEFAULT_TASK_EVENT,), handler, concurrency=1, task_timeout=5
        )
        await asyncio.wait_for(done.wait(), timeout=2)
        await asyncio.sleep(0.05)

        conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
        row = conn.execute(
            "SELECT status, attempts FROM flameo_background_tasks WHERE id='task-1'"
        ).fetchone()
        conn.close()
        assert row == ("failed", 2)
        assert attempts == ["task-1", "task-1"]
    finally:
        await broker.close()


# ---------------- M6: broker trust boundary ---------------------------
# Queue writers control message bodies AND the x-flameo-attempts AMQP
# header. Signed envelopes (task_key=...) plus a header range check keep
# the broker from being an implicit trust boundary.

_SIGN_KEY = b"unit-test-key-0123456789"


def test_envelope_sign_and_verify_roundtrip():
    envelope = _envelope()
    sig = sign_envelope(envelope, _SIGN_KEY)
    assert len(sig) == 64 and all(c in "0123456789abcdef" for c in sig)

    signed = dict(envelope, sig=sig)
    assert verify_envelope(signed, _SIGN_KEY) is True
    # str keys normalize to bytes
    assert verify_envelope(signed, _SIGN_KEY.decode()) is True
    # wrong key / tampered args / missing sig / malformed input
    assert verify_envelope(signed, b"another-key-0123456789") is False
    assert verify_envelope(dict(signed, args=[999]), _SIGN_KEY) is False
    assert verify_envelope(dict(envelope), _SIGN_KEY) is False
    assert verify_envelope(None, _SIGN_KEY) is False
    assert verify_envelope({"sig": 123}, _SIGN_KEY) is False
    # signing is deterministic for the same content
    assert sign_envelope(envelope, _SIGN_KEY) == sig


class _ConsumeMessage:
    def __init__(self, body, headers=None):
        self.body = body
        self.headers = headers or {}
        self.acked = False
        self.nacked = None

    async def ack(self):
        self.acked = True

    async def nack(self, requeue=False):
        self.nacked = requeue


def _make_consume_broker(max_attempts=3):
    broker = RabbitMQBroker(
        url="amqp://guest:guest@localhost/",
        durable=True,
        max_attempts=max_attempts,
        queue_prefix="myapp.tasks",
    )
    # start_consumers() normally creates this; _consume needs it.
    broker._semaphore = asyncio.Semaphore(1)
    return broker


@pytest.mark.asyncio
@pytest.mark.parametrize("attempts", [0, -5, 99])
async def test_rabbitmq_consume_drops_out_of_range_attempts(attempts):
    # M6: honest publishers only ever send 1..max_attempts, so anything
    # else is forged. Dropping (requeue=False) also keeps failure
    # routing off the undeclared retry queue for attempts=0, which
    # used to nack(requeue=True) in a hot loop.
    broker = _make_consume_broker(max_attempts=3)
    handled = []

    async def handler(payload):
        handled.append(payload)

    message = _ConsumeMessage(
        json.dumps(_envelope()).encode(),
        headers={"x-flameo-attempts": attempts},
    )
    await broker._consume(message, handler, task_timeout=5)
    assert message.nacked is False
    assert message.acked is False
    assert handled == []


@pytest.mark.asyncio
@pytest.mark.parametrize("attempts", [1, 3])
async def test_rabbitmq_consume_accepts_in_range_attempts(attempts):
    broker = _make_consume_broker(max_attempts=3)
    handled = []

    async def handler(payload):
        handled.append(payload["id"])

    message = _ConsumeMessage(
        json.dumps(_envelope()).encode(),
        headers={"x-flameo-attempts": attempts},
    )
    await broker._consume(message, handler, task_timeout=5)
    assert handled == ["task-1"]
    assert message.acked is True
    assert message.nacked is None


@pytest.mark.asyncio
async def test_rabbitmq_consume_drops_invalid_signature():
    broker = _make_consume_broker()
    handled = []

    async def handler(payload):
        handled.append(payload["id"])

    verify = lambda p: verify_envelope(p, _SIGN_KEY)  # noqa: E731
    base = _envelope()
    signed = dict(base, sig=sign_envelope(base, _SIGN_KEY))

    # valid signature → executes
    message = _ConsumeMessage(
        json.dumps(signed).encode(), headers={"x-flameo-attempts": 1},
    )
    await broker._consume(message, handler, 5, verify=verify)
    assert handled == ["task-1"]
    assert message.acked is True

    # tampered args → dropped
    message = _ConsumeMessage(
        json.dumps(dict(signed, args=[999])).encode(),
        headers={"x-flameo-attempts": 1},
    )
    await broker._consume(message, handler, 5, verify=verify)
    assert handled == ["task-1"]
    assert message.nacked is False

    # unsigned → dropped
    message = _ConsumeMessage(
        json.dumps(_envelope()).encode(), headers={"x-flameo-attempts": 1},
    )
    await broker._consume(message, handler, 5, verify=verify)
    assert handled == ["task-1"]
    assert message.nacked is False

    # no verifier configured (no task_key) → legacy behaviour, runs
    message = _ConsumeMessage(
        json.dumps(_envelope()).encode(), headers={"x-flameo-attempts": 1},
    )
    await broker._consume(message, handler, 5, verify=None)
    assert handled == ["task-1", "task-1"]


@pytest.mark.asyncio
async def test_sqlite_worker_drops_invalid_signature(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    broker = SQLiteBroker()
    await broker.start()
    handled = []

    async def handler(payload):
        handled.append(payload["id"])

    try:
        base = _envelope()
        signed = dict(base, sig=sign_envelope(base, _SIGN_KEY))
        await broker.publish(
            DEFAULT_TASK_EVENT, "task-1", "m:f", serialize_envelope(signed),
        )
        # Verify with the WRONG key → the row must be marked failed and
        # the handler must never run.
        await broker.start_consumers(
            (DEFAULT_TASK_EVENT,), handler, concurrency=1, task_timeout=5,
            verify=lambda p: verify_envelope(p, b"wrong-key-0123456789"),
        )
        row = None
        for _ in range(150):
            conn = sqlite3.connect(tmp_path / workers.DEFAULT_SQLITE_FILENAME)
            row = conn.execute(
                "SELECT status FROM flameo_background_tasks WHERE id='task-1'"
            ).fetchone()
            conn.close()
            if row == ("failed",):
                break
            await asyncio.sleep(0.02)
        assert row == ("failed",)
        assert handled == []
    finally:
        await broker.close()


@pytest.mark.asyncio
async def test_sqlite_worker_runs_valid_signature(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    broker = SQLiteBroker()
    await broker.start()
    handled = []
    done = asyncio.Event()

    async def handler(payload):
        handled.append(payload["id"])
        done.set()

    try:
        base = _envelope()
        signed = dict(base, sig=sign_envelope(base, _SIGN_KEY))
        await broker.publish(
            DEFAULT_TASK_EVENT, "task-1", "m:f", serialize_envelope(signed),
        )
        await broker.start_consumers(
            (DEFAULT_TASK_EVENT,), handler, concurrency=1, task_timeout=5,
            verify=lambda p: verify_envelope(p, _SIGN_KEY),
        )
        await asyncio.wait_for(done.wait(), timeout=2)
        assert handled == ["task-1"]
    finally:
        await broker.close()
