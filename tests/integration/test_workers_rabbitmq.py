import asyncio
import importlib
import os
import sys
import uuid

import pytest

pytestmark = pytest.mark.integration


def _rabbitmq_url():
    url = os.environ.get("FLAMEO_RABBITMQ_URL")
    if not url:
        pytest.skip("Set FLAMEO_RABBITMQ_URL to run RabbitMQ worker tests")
    return url


def _task_package(tmp_path, name):
    package = tmp_path / name
    package.mkdir()
    (package / "__init__.py").write_text("", encoding="utf-8")
    (package / "tasks.py").write_text(
        "from pathlib import Path\n"
        "\n"
        "async def append_task(path, value):\n"
        "    with Path(path).open('a', encoding='utf-8') as f:\n"
        "        f.write(value + '\\n')\n"
        "\n"
        "async def flaky_task(marker_path, output_path):\n"
        "    marker = Path(marker_path)\n"
        "    if not marker.exists():\n"
        "        marker.write_text('first', encoding='utf-8')\n"
        "        raise RuntimeError('retry me')\n"
        "    Path(output_path).write_text('done', encoding='utf-8')\n",
        encoding="utf-8",
    )
    sys.path.insert(0, str(tmp_path))
    importlib.invalidate_caches()
    try:
        module = importlib.import_module(f"{name}.tasks")
    finally:
        sys.path.remove(str(tmp_path))
    return module, package


async def _wait_for(predicate, timeout=15.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not predicate():
        if loop.time() >= deadline:
            raise AssertionError("condition was not met before timeout")
        await asyncio.sleep(0.05)


async def _stop_app(app):
    await app.stop_workers()
    await app._shutdown_task_broker__()


async def _delete_queues(url, prefix, event):
    import aio_pika

    connection = await aio_pika.connect_robust(url)
    try:
        channel = await connection.channel()
        names = [
            f"{prefix}.{event}",
            f"{prefix}.{event}.dead",
            *[f"{prefix}.{event}.retry.{n}" for n in (1, 2, 3, 4)],
        ]
        for name in names:
            try:
                await channel.queue_delete(name)
            except Exception:
                pass
    finally:
        await connection.close()


@pytest.mark.asyncio
async def test_two_rabbitmq_worker_apps_do_not_duplicate_tasks(
    app_factory, tmp_path, monkeypatch,
):
    url = _rabbitmq_url()
    monkeypatch.chdir(tmp_path)
    name = f"rmq_tasks_{uuid.uuid4().hex}"
    tasks_module, _ = _task_package(tmp_path, name)
    prefix = f"flameo.test.{uuid.uuid4().hex}"
    output = tmp_path / "consumed.txt"
    total = 12

    worker_config = {
        "rabbitmq_url": url,
        "durable": False,
        "max_attempts": 3,
        "queue_prefix": prefix,
    }
    first = app_factory(
        worker=True,
        worker_count=2,
        subscribe_to=["rmq_event"],
        worker_config=worker_config,
        task_modules=[tasks_module.__name__],
    )
    second = app_factory(
        worker=True,
        worker_count=2,
        subscribe_to=["rmq_event"],
        worker_config=worker_config,
        task_modules=[tasks_module.__name__],
    )
    publisher = app_factory(worker_config=worker_config)
    await first.start_workers()
    await second.start_workers()
    try:
        for index in range(total):
            publish = publisher._prepare_task__(
                tasks_module.append_task,
                (str(output), f"task-{index}"),
                {},
                "rmq_event",
            )
            await publish()
        await publisher._shutdown_task_broker__()

        await _wait_for(
            lambda: output.exists()
            and len(output.read_text(encoding="utf-8").splitlines()) >= total
        )
        lines = output.read_text(encoding="utf-8").splitlines()
        assert len(lines) == total
        assert len(set(lines)) == total
        assert set(lines) == {f"task-{index}" for index in range(total)}
    finally:
        await _stop_app(first)
        await _stop_app(second)
        await publisher._shutdown_task_broker__()
        await _delete_queues(url, prefix, "rmq_event")


@pytest.mark.asyncio
async def test_rabbitmq_retry_queue_runs_task_again(
    app_factory, tmp_path, monkeypatch,
):
    url = _rabbitmq_url()
    monkeypatch.chdir(tmp_path)
    name = f"rmq_tasks_{uuid.uuid4().hex}"
    tasks_module, _ = _task_package(tmp_path, name)
    prefix = f"flameo.test.{uuid.uuid4().hex}"
    marker = tmp_path / "marker.txt"
    output = tmp_path / "retried.txt"

    worker_config = {
        "rabbitmq_url": url,
        "durable": False,
        "max_attempts": 3,
        "queue_prefix": prefix,
    }
    app = app_factory(
        worker=True,
        worker_count=1,
        subscribe_to=["rmq_event"],
        worker_config=worker_config,
        task_modules=[tasks_module.__name__],
    )
    publisher = app_factory(worker_config=worker_config)
    await app.start_workers()
    try:
        publish = publisher._prepare_task__(
            tasks_module.flaky_task,
            (str(marker), str(output)),
            {},
            "rmq_event",
        )
        await publish()
        await publisher._shutdown_task_broker__()

        await _wait_for(lambda: output.exists(), timeout=15.0)
        assert output.read_text(encoding="utf-8") == "done"
    finally:
        await _stop_app(app)
        await publisher._shutdown_task_broker__()
        await _delete_queues(url, prefix, "rmq_event")
