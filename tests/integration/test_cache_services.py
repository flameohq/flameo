from __future__ import annotations

import json
import os
import uuid

import pytest

from flameo import CacheType


def _redis_url():
    url = os.environ.get("FLAMEO_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set FLAMEO_TEST_REDIS_URL to enable the Redis integration test")
    return url


@pytest.mark.integration
@pytest.mark.asyncio
async def test_redis_endpoint_cache_uses_jittered_millisecond_ttl(
    app_factory, asgi_client,
):
    url = _redis_url()
    app = app_factory(
        cache_config={
            "cache_type": CacheType.Redis,
            "max_connections": 2,
            "cache_url": url,
        },
        cache_key="redis-cache-integration-key-0123456789",
    )
    path = f"/redis-cache/{uuid.uuid4().hex}"
    key = f"flameo:epcache:GET:{path}"

    @app.cache(ttl=30)
    @app.get(path)
    async def cached(req, res):
        await res.json({"ok": True})

    await app.init_cache_pool()
    try:
        first = await asgi_client(app, path=path)
        second = await asgi_client(app, path=path)
        assert first["status"] == 200
        assert first["headers"]["x-flameo-cache"] == ["MISS"]
        assert second["status"] == 200
        assert second["headers"]["x-flameo-cache"] == ["HIT"]
        assert json.loads(second["body"]) == {"ok": True}
        assert await app.CACHE.exists(key)
        pttl = await app.CACHE.pttl(key)
        assert 28000 <= pttl <= 31000
    finally:
        try:
            await app.CACHE.delete(key)
        except Exception:
            pass
        await app.shutdown_cache_pool()
