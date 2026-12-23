from __future__ import annotations

import importlib
import sys
import uuid

import pytest

from flameo import Flameo
from flameo.workers import TaskDefinitionError, resolve_task


@pytest.fixture
def load_module(tmp_path, monkeypatch):
    loaded = []

    def load(source: str):
        name = f"flameo_task_mod_{uuid.uuid4().hex}"
        (tmp_path / f"{name}.py").write_text(source, encoding="utf-8")
        monkeypatch.syspath_prepend(str(tmp_path))
        importlib.invalidate_caches()
        module = importlib.import_module(name)
        loaded.append(name)
        return module

    yield load
    for name in loaded:
        sys.modules.pop(name, None)


def test_flameo_captures_constructor_module_and_task_modules():
    app = Flameo()
    assert __name__ in app._task_allowed_modules__

    app2 = Flameo(task_modules=["custom.tasks"])
    assert "custom.tasks" in app2._task_allowed_modules__


def test_add_router_allows_router_module_and_handler_modules(load_module):
    app = Flameo()
    module = load_module(
        "from flameo import Router\n"
        "router = Router()\n"
        "async def router_task(value):\n"
        "    return value\n"
        "async def handler(req, res):\n"
        "    pass\n"
        "@router.get('/r')\n"
        "async def router_handler(req, res):\n"
        "    pass\n"
    )
    assert module.__name__ not in app._task_allowed_modules__
    with pytest.raises(TaskDefinitionError, match="not allowed"):
        resolve_task(f"{module.__name__}:router_task", {}, allowed_modules=app._task_allowed_modules__)

    app.add_router("/api", module.router)
    assert module.__name__ in app._task_allowed_modules__
    assert (
        resolve_task(
            f"{module.__name__}:router_task",
            {},
            allowed_modules=app._task_allowed_modules__,
        )
        is module.router_task
    )
    assert (
        resolve_task(
            f"{module.__name__}:handler",
            {},
            allowed_modules=app._task_allowed_modules__,
        )
        is module.handler
    )


def test_unmounted_router_module_is_not_allowed(load_module):
    app = Flameo()
    module = load_module(
        "from flameo import Router\n"
        "router = Router()\n"
        "async def task():\n"
        "    pass\n"
    )
    assert module.__name__ not in app._task_allowed_modules__
    with pytest.raises(TaskDefinitionError, match="not allowed"):
        resolve_task(f"{module.__name__}:task", {}, allowed_modules=app._task_allowed_modules__)


def test_app_route_handler_module_is_allowed(load_module):
    app = Flameo()
    module = load_module(
        "async def app_handler(req, res):\n"
        "    pass\n"
        "async def app_task():\n"
        "    pass\n"
    )
    app.get("/h")(module.app_handler)
    assert module.__name__ in app._task_allowed_modules__
    assert (
        resolve_task(
            f"{module.__name__}:app_task",
            {},
            allowed_modules=app._task_allowed_modules__,
        )
        is module.app_task
    )


def test_task_modules_allows_separate_module(load_module):
    module = load_module(
        "async def task(value):\n"
        "    return value\n"
    )
    app = Flameo(task_modules=[module.__name__])
    assert (
        resolve_task(
            f"{module.__name__}:task",
            {},
            allowed_modules=app._task_allowed_modules__,
        )
        is module.task
    )
