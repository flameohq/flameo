import asyncio
import hashlib
import hmac
import importlib
import inspect
import json
import math
import os
import re
import sys
import time
import traceback
import uuid
from dataclasses import dataclass
from pathlib import Path

import fastsimdjson

from .logger import logger

DEFAULT_TASK_EVENT = "background_event"
DEFAULT_SQLITE_FILENAME = "flameo_tasks.sqlite3"
DEFAULT_QUEUE_PREFIX = "flameo.tasks"
DEFAULT_MAX_ATTEMPTS = 3
MAX_TASK_PAYLOAD_BYTES = 1024 * 1024
DEFAULT_POLL_INTERVAL = 0.5
DEFAULT_CLAIM_TIMEOUT = 300.0
DEFAULT_HEARTBEAT_INTERVAL = 60.0
DEFAULT_SWEEP_INTERVAL = 60.0
DEFAULT_SHUTDOWN_TIMEOUT = 30.0
_MAX_RETRY_DELAY = 60
_INJECTED_TASK_PARAMS = ("db", "cache")
_EVENT_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_QUEUE_PREFIX_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,128}$")
_MISSING = object()


class TaskDefinitionError(Exception):
    pass


@dataclass(frozen=True)
class TaskMeta:
    signature: inspect.Signature
    injected: tuple
    takes_db: bool
    takes_cache: bool
    is_async: bool


def validate_max_attempts(value, *, default=DEFAULT_MAX_ATTEMPTS):
    if value is None:
        return default
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("[flameo] worker_config 'max_attempts' must be an integer")
    if value < 1:
        raise ValueError("[flameo] worker_config 'max_attempts' must be >= 1")
    return value


def validate_event(event):
    if not isinstance(event, str) or not _EVENT_RE.match(event):
        raise ValueError(
            "[flameo] task event must match [A-Za-z0-9_.:-]{1,128}; "
            f"got {event!r}"
        )
    return event


def validate_queue_prefix(prefix):
    if not isinstance(prefix, str) or not _QUEUE_PREFIX_RE.match(prefix):
        raise ValueError(
            "[flameo] worker_config 'queue_prefix' must match "
            "[A-Za-z0-9_.:-]{1,128}"
        )
    return prefix


def validate_worker_count(value):
    if value is None:
        return 1
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("[flameo] worker_count must be an integer")
    if value < 1:
        raise ValueError("[flameo] worker_count must be >= 1")
    return value


def validate_subscribe_to(value):
    if value is None:
        return ()
    if not isinstance(value, (list, tuple, set, frozenset)):
        raise ValueError("[flameo] subscribe_to must be a list of event names")
    events = []
    for event in value:
        events.append(validate_event(event))
    return tuple(dict.fromkeys(events))


def validate_task_timeout(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("[flameo] task_timeout must be a number or None")
    if value <= 0:
        raise ValueError("[flameo] task_timeout must be > 0")
    return float(value)


def normalize_worker_config(config):
    if config is None or config == {}:
        return {"driver": "sqlite"}

    if not isinstance(config, dict):
        raise ValueError("[flameo] worker_config must be a dict or None")

    allowed = {"rabbitmq_url", "url", "durable", "max_attempts", "queue_prefix"}
    unknown = set(config) - allowed
    if unknown:
        raise ValueError(
            "[flameo] worker_config is RabbitMQ-only; unsupported key(s): "
            + ", ".join(sorted(unknown))
        )

    url = config.get("rabbitmq_url") or config.get("url")
    if not url or not isinstance(url, str):
        raise ValueError(
            "[flameo] worker_config is RabbitMQ-only. Provide "
            "'rabbitmq_url' or omit worker_config to use SQLite."
        )

    durable = config.get("durable", True)
    if not isinstance(durable, bool):
        raise ValueError("[flameo] worker_config 'durable' must be a boolean")

    return {
        "driver": "rabbitmq",
        "rabbitmq_url": url,
        "durable": durable,
        "max_attempts": validate_max_attempts(config.get("max_attempts")),
        "queue_prefix": validate_queue_prefix(
            config.get("queue_prefix", DEFAULT_QUEUE_PREFIX)
        ),
    }


def _validate_json_value(value, path="value"):
    if value is None or isinstance(value, (bool, int, str)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise TypeError(f"[flameo] {path} contains a non-finite float")
        return
    if isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            _validate_json_value(item, f"{path}[{index}]")
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError(
                    f"[flameo] {path} has a non-string key {key!r}; "
                    "background task args must be JSON-native"
                )
            _validate_json_value(item, f"{path}[{key!r}]")
        return
    raise TypeError(
        f"[flameo] {path} contains non-serializable value of type "
        f"{type(value).__name__}"
    )


def serialize_envelope(envelope):
    _validate_json_value(envelope.get("args", ()), "args")
    _validate_json_value(envelope.get("kwargs", {}), "kwargs")
    body = fastsimdjson.dumpb(envelope)
    if len(body) > MAX_TASK_PAYLOAD_BYTES:
        raise ValueError(
            f"[flameo] background task payload exceeds "
            f"{MAX_TASK_PAYLOAD_BYTES} bytes"
        )
    return body


def _canonical_envelope(envelope) -> bytes:
    """Stable byte form of an envelope for HMAC signing/verification.

    Key order and serializer differences must not matter: both sides
    canonicalise the *parsed* Python dict with stdlib ``json`` (fixed
    separators, sorted keys, ASCII-safe), so a signature produced over
    the pre-serialization dict verifies over the round-tripped one.
    """
    return json.dumps(
        envelope, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("utf-8")


def sign_envelope(envelope, key) -> str:
    """HMAC-SHA256 hex digest over the envelope minus any ``sig`` field.

    The same function backs :func:`verify_envelope` (verification just
    re-computes the digest), so sign and verify can never drift apart.
    """
    if isinstance(key, str):
        key = key.encode("utf-8")
    material = {k: v for k, v in envelope.items() if k != "sig"}
    return hmac.new(
        key, _canonical_envelope(material), hashlib.sha256,
    ).hexdigest()


def verify_envelope(payload, key) -> bool:
    """True when ``payload`` carries a valid ``sig`` for ``key``.

    Unsigned, malformed or tampered payloads fail closed. Called by the
    brokers right before the handler runs — the broker is a trust
    boundary, so queue writers must not be able to forge invocations.
    """
    if not isinstance(payload, dict):
        return False
    sig = payload.get("sig")
    if not isinstance(sig, str) or not sig:
        return False
    try:
        expected = sign_envelope(payload, key)
    except Exception:
        return False
    return hmac.compare_digest(sig, expected)


def derive_import_root(filename, module):
    if not filename or not module:
        return None
    try:
        path = Path(filename).resolve()
    except (OSError, RuntimeError):
        return None
    parts = module.split(".")
    depth = len(parts) if path.name == "__init__.py" else len(parts) - 1
    if depth < 0 or depth >= len(path.parents):
        return None
    return str(path.parents[depth])


def task_identity(fn):
    module = getattr(fn, "__module__", None)
    qualname = getattr(fn, "__qualname__", None)
    if (
        not module
        or not qualname
        or "<locals>" in qualname
        or "<lambda>" in qualname
    ):
        raise TypeError(
            "[flameo] background tasks must be module-level async functions"
        )
    code = getattr(fn, "__code__", None)
    filename = getattr(code, "co_filename", None) if code is not None else None
    return f"{module}:{qualname}", module, qualname, derive_import_root(filename, module)


def _resolve_attribute(module, qualname):
    obj = module
    for part in qualname.split("."):
        if not part.isidentifier() or part.startswith("_"):
            raise AttributeError(f"invalid attribute segment {part!r}")
        obj = getattr(obj, part)
    return obj


def _validate_qualname(qualname):
    for part in qualname.split("."):
        if not part.isidentifier() or part.startswith("_"):
            raise TaskDefinitionError(
                f"[flameo] invalid task qualname {qualname!r}"
            )


def resolve_task(path, registry, *, allowed_modules=None):
    if not isinstance(path, str):
        raise TaskDefinitionError(f"[flameo] invalid task path {path!r}")
    fn = registry.get(path)
    if fn is not None:
        return fn

    module_name, sep, qualname = path.partition(":")
    if not sep or not module_name or not qualname:
        raise TaskDefinitionError(f"[flameo] invalid task path {path!r}")

    allowed = frozenset(allowed_modules or ())
    if module_name not in allowed:
        raise TaskDefinitionError(
            f"[flameo] task module {module_name!r} is not allowed; define the "
            "task in the Flameo module, a module of a Router added with "
            "add_router(), a route-handler module, or pass task_modules=[...] "
            "to Flameo()"
        )
    _validate_qualname(qualname)

    module = sys.modules.get(module_name)
    if module is None:
        try:
            module = importlib.import_module(module_name)
        except Exception as exc:
            raise TaskDefinitionError(
                f"[flameo] cannot import task module {module_name!r}: {exc}"
            ) from exc

    try:
        fn = _resolve_attribute(module, qualname)
    except AttributeError as exc:
        raise TaskDefinitionError(
            f"[flameo] task function {path!r} was not found: {exc}"
        ) from exc

    if not callable(fn):
        raise TaskDefinitionError(f"[flameo] task {path!r} is not callable")
    fn_module = getattr(fn, "__module__", None)
    if fn_module not in allowed:
        raise TaskDefinitionError(
            f"[flameo] task function {path!r} is not defined in an allowed module"
        )
    return fn


def task_meta(fn):
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError) as exc:
        raise TypeError(
            f"[flameo] background task {fn!r} must have an introspectable signature"
        ) from exc

    if not inspect.iscoroutinefunction(fn):
        raise TypeError(
            "[flameo] background tasks must be async functions; "
            f"{getattr(fn, '__qualname__', fn)!r} is not async"
        )

    params = list(sig.parameters.values())
    injected = tuple(p.name for p in params if p.name in _INJECTED_TASK_PARAMS)
    seen_injected = False

    for param in params:
        if param.kind is inspect.Parameter.VAR_POSITIONAL:
            raise TypeError(
                "[flameo] background tasks cannot declare *args"
            )
        if param.name in _INJECTED_TASK_PARAMS:
            if param.kind in (
                inspect.Parameter.POSITIONAL_ONLY,
                inspect.Parameter.VAR_KEYWORD,
            ):
                raise TypeError(
                    f"[flameo] injected task parameter {param.name!r} "
                    "must be a normal or keyword-only parameter"
                )
            if param.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD:
                seen_injected = True
        elif param.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD and seen_injected:
            raise TypeError(
                "[flameo] injected parameters 'db' and 'cache' must come "
                "after all payload parameters"
            )

    return TaskMeta(
        signature=sig,
        injected=injected,
        takes_db="db" in injected,
        takes_cache="cache" in injected,
        is_async=True,
    )


def validate_task_call(fn, args, kwargs, meta=None):
    meta = meta or task_meta(fn)
    for name in kwargs:
        if name in meta.injected:
            raise TypeError(
                f"[flameo] background task parameter {name!r} is injected "
                "by the worker and cannot be passed to finish()/after()"
            )
    placeholders = {name: _MISSING for name in meta.injected}
    try:
        meta.signature.bind(*args, **{**kwargs, **placeholders})
    except TypeError as exc:
        raise TypeError(
            f"[flameo] invalid background task arguments: {exc}"
        ) from exc
    return meta


def retry_delay(attempt):
    return min(_MAX_RETRY_DELAY, 2 ** max(0, int(attempt) - 1))


def _format_exception(exc):
    return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))


def log_task_failure(payload, *, attempts, worker_id, exc, exhausted=False, non_retryable=False):
    kind = "unrecoverable" if non_retryable else ("exhausted" if exhausted else "failed")
    logger.error(
        "[flameo] background task %s\n"
        "  task_id=%s\n"
        "  event=%s\n"
        "  task=%s\n"
        "  attempt=%s\n"
        "  worker=%s\n"
        "  error=%s: %s\n%s",
        kind,
        payload.get("id"),
        payload.get("event"),
        payload.get("task"),
        attempts,
        worker_id,
        type(exc).__name__,
        exc,
        _format_exception(exc),
    )


def log_task_publish_failure(event, task_id, task_path, exc):
    logger.error(
        "[flameo] background task publish failed\n"
        "  task_id=%s\n"
        "  event=%s\n"
        "  task=%s\n"
        "  error=%s: %s\n%s",
        task_id,
        event,
        task_path,
        type(exc).__name__,
        exc,
        _format_exception(exc),
    )


async def _run_with_timeout(handler, payload, timeout):
    if timeout is None:
        return await handler(payload)
    return await asyncio.wait_for(handler(payload), timeout=timeout)


class SQLiteBroker:
    def __init__(self, *, max_attempts=DEFAULT_MAX_ATTEMPTS):
        self.path = str(Path.cwd() / DEFAULT_SQLITE_FILENAME)
        self.max_attempts = max_attempts
        self.poll_interval = DEFAULT_POLL_INTERVAL
        self.claim_timeout = DEFAULT_CLAIM_TIMEOUT
        self.heartbeat_interval = DEFAULT_HEARTBEAT_INTERVAL
        self.sweep_interval = DEFAULT_SWEEP_INTERVAL
        self.shutdown_timeout = DEFAULT_SHUTDOWN_TIMEOUT
        self._conn = None
        self._connect_lock = asyncio.Lock()
        self._db_lock = asyncio.Lock()
        self._notify = asyncio.Event()
        self._stopping = asyncio.Event()
        self._worker_tasks = []
        self._worker_ids = set()
        self._sweeper_task = None
        self._closed = False

    @property
    def driver(self):
        return "sqlite"

    async def start(self):
        if self._closed:
            self._closed = False
            self._stopping = asyncio.Event()
        await self._ensure_conn()
        if self._sweeper_task is None or self._sweeper_task.done():
            self._sweeper_task = asyncio.create_task(self._sweeper_loop())

    async def _ensure_conn(self):
        if self._conn is not None:
            return self._conn
        async with self._connect_lock:
            if self._conn is not None:
                return self._conn
            import aiosqlite

            conn = await aiosqlite.connect(self.path, isolation_level=None)
            conn.row_factory = aiosqlite.Row
            try:
                await conn.execute("PRAGMA journal_mode=WAL")
                await conn.execute("PRAGMA synchronous=NORMAL")
                await conn.execute("PRAGMA busy_timeout=5000")
                await conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS flameo_background_tasks (
                        id TEXT PRIMARY KEY,
                        event TEXT NOT NULL,
                        task TEXT NOT NULL,
                        payload TEXT NOT NULL,
                        status TEXT NOT NULL DEFAULT 'pending',
                        attempts INTEGER NOT NULL DEFAULT 0,
                        worker_id TEXT,
                        claimed_at REAL,
                        next_attempt_at REAL NOT NULL,
                        created_at REAL NOT NULL,
                        error TEXT
                    )
                    """
                )
                await conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_flameo_tasks_claim "
                    "ON flameo_background_tasks(event, status, next_attempt_at, id)"
                )
            except BaseException:
                await conn.close()
                raise
            self._conn = conn
            return conn

    async def publish(self, event, task_id, task_path, body):
        conn = await self._ensure_conn()
        now = time.time()
        async with self._db_lock:
            await conn.execute("BEGIN IMMEDIATE")
            try:
                await conn.execute(
                    "INSERT INTO flameo_background_tasks "
                    "(id, event, task, payload, status, attempts, next_attempt_at, created_at) "
                    "VALUES (?, ?, ?, ?, 'pending', 0, ?, ?)",
                    (
                        task_id,
                        event,
                        task_path,
                        body.decode("utf-8"),
                        now,
                        now,
                    ),
                )
                await conn.execute("COMMIT")
            except BaseException:
                await conn.execute("ROLLBACK")
                raise
        self._notify.set()

    async def _claim(self, events, worker_id):
        conn = await self._ensure_conn()
        placeholders = ",".join("?" for _ in events)
        now = time.time()
        async with self._db_lock:
            await conn.execute("BEGIN IMMEDIATE")
            try:
                cursor = await conn.execute(
                    "SELECT id, payload, attempts FROM flameo_background_tasks "
                    f"WHERE event IN ({placeholders}) AND status = 'pending' "
                    "AND next_attempt_at <= ? "
                    "ORDER BY next_attempt_at, id LIMIT 1",
                    (*events, now),
                )
                row = await cursor.fetchone()
                await cursor.close()
                if row is None:
                    await conn.execute("COMMIT")
                    return None
                attempts = int(row["attempts"]) + 1
                await conn.execute(
                    "UPDATE flameo_background_tasks "
                    "SET status = 'processing', worker_id = ?, claimed_at = ?, "
                    "attempts = ? WHERE id = ?",
                    (worker_id, now, attempts, row["id"]),
                )
                await conn.execute("COMMIT")
                return {
                    "id": row["id"],
                    "payload": row["payload"],
                    "attempts": attempts,
                }
            except BaseException:
                await conn.execute("ROLLBACK")
                raise

    async def _complete(self, task_id):
        conn = await self._ensure_conn()
        async with self._db_lock:
            await conn.execute("BEGIN IMMEDIATE")
            try:
                await conn.execute(
                    "DELETE FROM flameo_background_tasks WHERE id = ?",
                    (task_id,),
                )
                await conn.execute("COMMIT")
            except BaseException:
                await conn.execute("ROLLBACK")
                raise

    async def _fail(self, task_id, exc, attempts, non_retryable):
        conn = await self._ensure_conn()
        exhausted = non_retryable or attempts >= self.max_attempts
        now = time.time()
        async with self._db_lock:
            await conn.execute("BEGIN IMMEDIATE")
            try:
                if exhausted:
                    await conn.execute(
                        "UPDATE flameo_background_tasks "
                        "SET status = 'failed', worker_id = NULL, claimed_at = NULL, "
                        "error = ? WHERE id = ?",
                        (_format_exception(exc), task_id),
                    )
                else:
                    await conn.execute(
                        "UPDATE flameo_background_tasks "
                        "SET status = 'pending', worker_id = NULL, claimed_at = NULL, "
                        "next_attempt_at = ?, error = ? WHERE id = ?",
                        (now + retry_delay(attempts), _format_exception(exc), task_id),
                    )
                await conn.execute("COMMIT")
            except BaseException:
                await conn.execute("ROLLBACK")
                raise
        if not exhausted:
            self._notify.set()

    async def _safe_fail(self, task_id, exc, attempts, non_retryable):
        try:
            await self._fail(task_id, exc, attempts, non_retryable)
        except Exception as persist_exc:
            logger.error(
                "[flameo] could not persist background task failure\n"
                "  task_id=%s\n  error=%s: %s",
                task_id,
                type(persist_exc).__name__,
                persist_exc,
            )

    async def _safe_complete(self, task_id):
        try:
            await self._complete(task_id)
        except Exception as persist_exc:
            logger.error(
                "[flameo] could not delete completed background task\n"
                "  task_id=%s\n  error=%s: %s",
                task_id,
                type(persist_exc).__name__,
                persist_exc,
            )

    async def _heartbeat_loop(self, task_id, worker_id):
        conn = await self._ensure_conn()
        while not self._stopping.is_set():
            try:
                await asyncio.sleep(self.heartbeat_interval)
                async with self._db_lock:
                    await conn.execute(
                        "UPDATE flameo_background_tasks SET claimed_at = ? "
                        "WHERE id = ? AND status = 'processing' AND worker_id = ?",
                        (time.time(), task_id, worker_id),
                    )
            except asyncio.CancelledError:
                raise
            except Exception:
                return

    async def _sweep_stale(self):
        conn = await self._ensure_conn()
        cutoff = time.time() - self.claim_timeout
        async with self._db_lock:
            await conn.execute("BEGIN IMMEDIATE")
            try:
                await conn.execute(
                    "UPDATE flameo_background_tasks "
                    "SET status = 'pending', worker_id = NULL, claimed_at = NULL "
                    "WHERE status = 'processing' AND claimed_at < ?",
                    (cutoff,),
                )
                await conn.execute("COMMIT")
            except BaseException:
                await conn.execute("ROLLBACK")
                raise
        self._notify.set()

    async def _sweeper_loop(self):
        while not self._stopping.is_set():
            try:
                await asyncio.sleep(self.sweep_interval)
                await self._sweep_stale()
            except asyncio.CancelledError:
                raise
            except Exception:
                continue

    async def _wait_for_work(self):
        try:
            await asyncio.wait_for(self._notify.wait(), timeout=self.poll_interval)
        except asyncio.TimeoutError:
            pass

    async def _worker_loop(self, events, handler, task_timeout, worker_id,
                           verify=None):
        while not self._stopping.is_set():
            self._notify.clear()
            try:
                row = await self._claim(events, worker_id)
            except Exception:
                await asyncio.sleep(self.poll_interval)
                continue

            if row is None:
                await self._wait_for_work()
                continue

            try:
                payload = fastsimdjson.loads(row["payload"])
            except Exception as exc:
                log_task_failure(
                    {"id": row["id"]},
                    attempts=row["attempts"],
                    worker_id=worker_id,
                    exc=exc,
                    non_retryable=True,
                )
                await self._safe_fail(row["id"], exc, row["attempts"], True)
                continue

            # M6: verify the envelope signature before the handler runs
            # when the app was built with task_key=... . Unsigned or
            # tampered rows fail closed: marked failed, never executed.
            if verify is not None and not verify(payload):
                exc = ValueError("invalid background task envelope signature")
                log_task_failure(
                    {"id": row["id"]},
                    attempts=row["attempts"],
                    worker_id=worker_id,
                    exc=exc,
                    non_retryable=True,
                )
                await self._safe_fail(row["id"], exc, row["attempts"], True)
                continue

            heartbeat = asyncio.create_task(
                self._heartbeat_loop(row["id"], worker_id)
            )
            try:
                await _run_with_timeout(handler, payload, task_timeout)
            except TaskDefinitionError as exc:
                log_task_failure(
                    payload,
                    attempts=row["attempts"],
                    worker_id=worker_id,
                    exc=exc,
                    non_retryable=True,
                )
                await self._safe_fail(row["id"], exc, row["attempts"], True)
            except asyncio.TimeoutError as exc:
                log_task_failure(
                    payload,
                    attempts=row["attempts"],
                    worker_id=worker_id,
                    exc=TimeoutError(
                        f"task exceeded task_timeout={task_timeout}s"
                    ),
                    exhausted=row["attempts"] >= self.max_attempts,
                )
                await self._safe_fail(row["id"], exc, row["attempts"], False)
            except Exception as exc:
                log_task_failure(
                    payload,
                    attempts=row["attempts"],
                    worker_id=worker_id,
                    exc=exc,
                    exhausted=row["attempts"] >= self.max_attempts,
                )
                await self._safe_fail(row["id"], exc, row["attempts"], False)
            else:
                await self._safe_complete(row["id"])
            finally:
                heartbeat.cancel()
                await asyncio.gather(heartbeat, return_exceptions=True)

    async def start_consumers(self, events, handler, concurrency, task_timeout,
                              verify=None):
        await self.start()
        await self._sweep_stale()
        self._stopping = asyncio.Event()
        for _ in range(concurrency):
            worker_id = f"{os.getpid()}:{uuid.uuid4().hex}"
            self._worker_ids.add(worker_id)
            task = asyncio.create_task(
                self._worker_loop(events, handler, task_timeout, worker_id,
                                  verify)
            )
            self._worker_tasks.append(task)

    async def stop_consumers(self, timeout=DEFAULT_SHUTDOWN_TIMEOUT):
        if not self._worker_tasks:
            return
        self._stopping.set()
        self._notify.set()
        try:
            await asyncio.wait_for(
                asyncio.gather(*self._worker_tasks, return_exceptions=True),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            for task in self._worker_tasks:
                task.cancel()
            await asyncio.gather(*self._worker_tasks, return_exceptions=True)

        conn = self._conn
        if conn is not None and self._worker_ids:
            async with self._db_lock:
                await conn.execute("BEGIN IMMEDIATE")
                try:
                    placeholders = ",".join("?" for _ in self._worker_ids)
                    await conn.execute(
                        "UPDATE flameo_background_tasks "
                        "SET status = 'pending', worker_id = NULL, claimed_at = NULL "
                        f"WHERE status = 'processing' AND worker_id IN ({placeholders})",
                        tuple(self._worker_ids),
                    )
                    await conn.execute("COMMIT")
                except BaseException:
                    await conn.execute("ROLLBACK")
                    raise
            self._notify.set()

        self._worker_tasks = []
        self._worker_ids = set()

    async def close(self):
        await self.stop_consumers()
        if self._sweeper_task is not None:
            self._sweeper_task.cancel()
            await asyncio.gather(self._sweeper_task, return_exceptions=True)
            self._sweeper_task = None
        conn = self._conn
        self._conn = None
        self._closed = True
        if conn is not None:
            await conn.close()


class RabbitMQBroker:
    def __init__(self, *, url, durable, max_attempts, queue_prefix):
        self.url = url
        self.durable = durable
        self.max_attempts = max_attempts
        self.queue_prefix = queue_prefix
        self.shutdown_timeout = DEFAULT_SHUTDOWN_TIMEOUT
        self._connect_lock = asyncio.Lock()
        self._connection = None
        self._pub_channel = None
        self._consume_channel = None
        self._aio = None
        self._declared = set()
        self._consumer_queues = []
        self._inflight = set()
        self._semaphore = None
        self._stopping = asyncio.Event()
        self._closed = False

    @property
    def driver(self):
        return "rabbitmq"

    def _queue_name(self, event):
        return f"{self.queue_prefix}.{event}"

    def _retry_queue_name(self, event, attempt):
        return f"{self.queue_prefix}.{event}.retry.{attempt}"

    def _dead_queue_name(self, event):
        return f"{self.queue_prefix}.{event}.dead"

    async def start(self):
        async with self._connect_lock:
            if self._connection is not None and not self._connection.is_closed:
                return
            try:
                import aio_pika
            except ImportError:
                raise ValueError(
                    "[flameo] aio-pika is not installed. Install it with\n\n"
                    "pip install aio-pika."
                ) from None

            self._aio = aio_pika
            self._connection = await aio_pika.connect_robust(self.url)
            self._pub_channel = await self._connection.channel(publisher_confirms=True)
            self._consume_channel = await self._connection.channel()
            self._declared = set()
            self._stopping = asyncio.Event()
            print("[flameo] RabbitMQ has been connected successfully")

    async def _declare_topology(self, event):
        if event in self._declared:
            return await self._consume_channel.declare_queue(
                self._queue_name(event), durable=self.durable
            )
        main = await self._consume_channel.declare_queue(
            self._queue_name(event), durable=self.durable
        )
        for attempt in range(1, self.max_attempts):
            await self._consume_channel.declare_queue(
                self._retry_queue_name(event, attempt),
                durable=self.durable,
                arguments={
                    "x-message-ttl": int(retry_delay(attempt) * 1000),
                    "x-dead-letter-exchange": "",
                    "x-dead-letter-routing-key": self._queue_name(event),
                },
            )
        await self._consume_channel.declare_queue(
            self._dead_queue_name(event), durable=self.durable
        )
        self._declared.add(event)
        return main

    def _message(self, body, *, task_id, event, task_path, attempts):
        DeliveryMode = self._aio.DeliveryMode
        return self._aio.Message(
            body=body,
            content_type="application/json",
            delivery_mode=(
                DeliveryMode.PERSISTENT if self.durable else DeliveryMode.NOT_PERSISTENT
            ),
            message_id=task_id,
            type=event,
            headers={"x-flameo-attempts": attempts},
        )

    async def publish(self, event, task_id, task_path, body):
        await self.start()
        await self._declare_topology(event)
        message = self._message(
            body,
            task_id=task_id,
            event=event,
            task_path=task_path,
            attempts=1,
        )
        await self._pub_channel.default_exchange.publish(
            message,
            routing_key=self._queue_name(event),
            mandatory=True,
        )

    async def _publish_to_named_queue(self, queue_name, body, *, task_id, event, task_path, attempts):
        await self._pub_channel.default_exchange.publish(
            self._message(
                body,
                task_id=task_id,
                event=event,
                task_path=task_path,
                attempts=attempts,
            ),
            routing_key=queue_name,
            mandatory=True,
        )

    async def _route_failure(self, message, payload, attempts, exc, non_retryable):
        event = payload.get("event")
        task_id = payload.get("id")
        task_path = payload.get("task")
        exhausted = non_retryable or attempts >= self.max_attempts
        try:
            if exhausted:
                await self._publish_to_named_queue(
                    self._dead_queue_name(event),
                    message.body,
                    task_id=task_id,
                    event=event,
                    task_path=task_path,
                    attempts=attempts,
                )
            else:
                await self._publish_to_named_queue(
                    self._retry_queue_name(event, attempts),
                    message.body,
                    task_id=task_id,
                    event=event,
                    task_path=task_path,
                    attempts=attempts + 1,
                )
        except Exception:
            logger.error(
                "[flameo] failed to route background task retry/dead message\n"
                "  task_id=%s\n  event=%s\n  task=%s",
                task_id,
                event,
                task_path,
            )
            await message.nack(requeue=True)
            return
        await message.ack()

    async def _consume(self, message, handler, task_timeout, verify=None):
        task = asyncio.current_task()
        if task is not None:
            self._inflight.add(task)
        try:
            async with self._semaphore:
                try:
                    payload = fastsimdjson.loads(message.body)
                    if (
                        not isinstance(payload, dict)
                        or not payload.get("id")
                        or not payload.get("event")
                        or not payload.get("task")
                    ):
                        raise ValueError("payload is missing id/event/task")
                    attempts = int((message.headers or {}).get("x-flameo-attempts", 1))
                except Exception as exc:
                    logger.error(
                        "[flameo] invalid background task message: %s: %s",
                        type(exc).__name__,
                        exc,
                    )
                    await message.nack(requeue=False)
                    return

                # M6: the attempts header is publisher-controlled. Honest
                # publishers only ever send 1..max_attempts (initial
                # publish = 1, retry = attempts+1 <= max, dead-letter
                # keeps the value), so anything else is forged or buggy.
                # Dropping (not clamping) also keeps failure routing off
                # the undeclared _retry_queue_name(event, 0) path, which
                # used to nack(requeue=True) in a hot loop.
                if not 1 <= attempts <= self.max_attempts:
                    logger.error(
                        "[flameo] dropping background task message: "
                        "x-flameo-attempts=%r out of range (1..%d)",
                        attempts, self.max_attempts,
                    )
                    await message.nack(requeue=False)
                    return

                # M6: verify the envelope signature before anything runs
                # when the app was built with task_key=... . Unsigned or
                # tampered queue messages are dropped (fail closed).
                if verify is not None and not verify(payload):
                    logger.error(
                        "[flameo] dropping background task message with "
                        "invalid envelope signature: id=%s task=%s",
                        payload.get("id"), payload.get("task"),
                    )
                    await message.nack(requeue=False)
                    return

                try:
                    await _run_with_timeout(handler, payload, task_timeout)
                except TaskDefinitionError as exc:
                    log_task_failure(
                        payload,
                        attempts=attempts,
                        worker_id=f"{os.getpid()}:{self.queue_prefix}",
                        exc=exc,
                        non_retryable=True,
                    )
                    await self._route_failure(message, payload, attempts, exc, True)
                except asyncio.TimeoutError:
                    exc = TimeoutError(f"task exceeded task_timeout={task_timeout}s")
                    log_task_failure(
                        payload,
                        attempts=attempts,
                        worker_id=f"{os.getpid()}:{self.queue_prefix}",
                        exc=exc,
                        exhausted=attempts >= self.max_attempts,
                    )
                    await self._route_failure(message, payload, attempts, exc, False)
                except Exception as exc:
                    log_task_failure(
                        payload,
                        attempts=attempts,
                        worker_id=f"{os.getpid()}:{self.queue_prefix}",
                        exc=exc,
                        exhausted=attempts >= self.max_attempts,
                    )
                    await self._route_failure(message, payload, attempts, exc, False)
                else:
                    await message.ack()
        finally:
            if task is not None:
                self._inflight.discard(task)

    async def start_consumers(self, events, handler, concurrency, task_timeout,
                              verify=None):
        await self.start()
        self._stopping = asyncio.Event()
        self._semaphore = asyncio.Semaphore(concurrency)
        await self._consume_channel.set_qos(prefetch_count=concurrency)
        for event in events:
            queue = await self._declare_topology(event)

            async def _callback(message, _handler=handler):
                await self._consume(message, _handler, task_timeout, verify)

            tag = await queue.consume(_callback, no_ack=False)
            self._consumer_queues.append((queue, tag))

    async def stop_consumers(self, timeout=DEFAULT_SHUTDOWN_TIMEOUT):
        self._stopping.set()
        for queue, tag in self._consumer_queues:
            try:
                await queue.cancel(tag)
            except Exception:
                pass
        self._consumer_queues = []
        if self._inflight:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*list(self._inflight), return_exceptions=True),
                    timeout=timeout,
                )
            except asyncio.TimeoutError:
                pass
        self._inflight.clear()

    async def close(self):
        await self.stop_consumers()
        connection = self._connection
        self._connection = None
        self._pub_channel = None
        self._consume_channel = None
        self._closed = True
        if connection is not None:
            try:
                await connection.close()
            except Exception:
                pass


def build_broker(config):
    if config.get("driver") == "rabbitmq":
        return RabbitMQBroker(
            url=config["rabbitmq_url"],
            durable=config["durable"],
            max_attempts=config["max_attempts"],
            queue_prefix=config["queue_prefix"],
        )
    return SQLiteBroker(max_attempts=DEFAULT_MAX_ATTEMPTS)
