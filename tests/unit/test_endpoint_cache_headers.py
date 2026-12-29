from __future__ import annotations

import json
import types
import warnings

import pytest

import flameo.endpoint_cache as ec
from flameo import Router
from flameo.endpoint_cache import (
    CacheCodec,
    EndpointCacheSpec,
    MemoryCacheStore,
    _encode_entry,
    _maybe_store,
    cached_invoke,
)


class _Response:
    def __init__(self):
        self._sent = False
        self._streamed = False
        self._streaming = False
        self._cache_capture__ = None
        self._header_map = {}
        self._app = types.SimpleNamespace(_base_header_map={})
        self.headers_set = {}
        self.body = None

    def setHeader(self, key, value):
        self.headers_set[key] = value

    async def _send_body(self, body, content_type, status):
        self.body = body


class _FakeRedis:
    def __init__(self):
        self.d = {}
        self.last_ex = None
        self.last_px = None

    async def set(self, key, value, ex=None, nx=False, px=None):
        self.last_ex = ex
        self.last_px = px
        if isinstance(value, str):
            value = value.encode("utf-8")
        self.d[key] = value
        return True

    async def get(self, key):
        return self.d.get(key)


def test_cache_headers_validation(app_factory):
    app = app_factory(cache_key="unit-test-cache-key-0123456789")
    with pytest.raises(TypeError, match="list of header names"):
        app.cache(ttl=10, headers="accept-language")
    with pytest.raises(TypeError, match="list of header names"):
        app.cache(ttl=10, headers={"accept-language": "en"})
    with pytest.raises(TypeError, match="header names must be strings"):
        app.cache(ttl=10, headers=[1])
    with pytest.raises(ValueError, match="invalid"):
        app.cache(ttl=10, headers=["bad header"])
    with pytest.raises(ValueError, match="invalid"):
        app.cache(ttl=10, headers=[""])

    @app.cache(
        ttl=10,
        headers=["Accept-Language", "accept-language", "AUTHORIZATION"],
    )
    def handler(req, res):
        pass

    assert handler.__flameo_cache_spec__.headers == (
        "accept-language",
        "authorization",
    )

    router = Router()
    with pytest.raises(TypeError, match="list of header names"):
        router.cache(ttl=10, headers="accept-language")


def test_cache_key_validation(app_factory):
    for bad in ("", "   ", b"", bytearray(), 123):
        with pytest.raises(ValueError, match="cache_key"):
            app_factory(cache_key=bad)

    app = app_factory(cache_key=b"bytes-key-0123456789")
    assert app._epcache_codec__ is not None
    assert app_factory()._epcache_codec__ is None


def test_redis_cache_warns_about_cache_key_and_password(app_factory):
    from flameo import CacheType

    redis_config = {
        "cache_type": CacheType.Redis,
        "max_connections": 1,
        "cache_url": "redis://localhost:6379/0",
    }
    with pytest.warns(UserWarning, match="strong password authentication in Redis") as caught:
        app = app_factory(cache_config=redis_config)

        @app.cache(ttl=30)
        @app.get("/a")
        async def a(req, res):
            pass

    message = str(caught[0].message)
    assert "We recommend you to use cache_key for encrypting cache entries" in message
    assert "Use strong password authentication in Redis if you don't already" in message

    with warnings.catch_warnings(record=True) as none_caught:
        warnings.simplefilter("always")
        secure = app_factory(cache_config=redis_config, cache_key="redis-key-0123456789")

        @secure.cache(ttl=30)
        @secure.get("/b")
        async def b(req, res):
            pass

    assert not [w for w in none_caught if "cache_key" in str(w.message)]


def test_router_redis_cache_warns_about_cache_key(app_factory):
    from flameo import CacheType

    redis_config = {
        "cache_type": CacheType.Redis,
        "max_connections": 1,
        "cache_url": "redis://localhost:6379/0",
    }
    router = Router()

    @router.cache(ttl=30)
    @router.get("/r")
    async def r(req, res):
        pass

    with pytest.warns(UserWarning, match="strong password authentication in Redis"):
        app_factory(cache_config=redis_config).use_router("/api", router)


def test_plaintext_cache_warning_once_and_none_with_key(app_factory):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        app = app_factory()

        @app.cache(ttl=10)
        @app.get("/a")
        async def a(req, res):
            pass

        @app.cache(ttl=10)
        @app.get("/b")
        async def b(req, res):
            pass

    unencrypted = [w for w in caught if "unencrypted" in str(w.message)]
    assert len(unencrypted) == 1
    assert "cache_key" in str(unencrypted[0].message)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        encrypted_app = app_factory(cache_key="another-test-key-0123456789")

        @encrypted_app.cache(ttl=10)
        @encrypted_app.get("/a")
        async def c(req, res):
            pass

    assert not [w for w in caught if "unencrypted" in str(w.message)]


def test_router_mount_emits_plaintext_cache_warning_once(app_factory):
    router = Router()

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")

        @router.cache(ttl=10)
        @router.get("/r")
        async def r(req, res):
            pass

        assert not [w for w in caught if "unencrypted" in str(w.message)]

        app = app_factory()
        app.use_router("/api", router)
        other = Router()

        @other.cache(ttl=10)
        @other.get("/o")
        async def o(req, res):
            pass

        app.use_router("/other", other)

    unencrypted = [w for w in caught if "unencrypted" in str(w.message)]
    assert len(unencrypted) == 1
    assert "@router.cache()" in str(unencrypted[0].message)

    encrypted_app = app_factory(cache_key="router-test-key-0123456789")
    router2 = Router()

    @router2.cache(ttl=10)
    @router2.get("/r")
    async def r2(req, res):
        pass

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        encrypted_app.use_router("/api", router2)
    assert not [w for w in caught if "unencrypted" in str(w.message)]


def test_cache_codec_roundtrip_aad_tamper_and_header_digest():
    codec = CacheCodec("master-key-one-0123456789")
    other = CacheCodec("master-key-two-0123456789")
    plaintext = b'{"s":200,"h":[],"ct":"text/plain","b":"aGk="}'

    token = codec.encrypt("cache-key-a", plaintext)
    assert isinstance(token, str)
    assert "aGk=" not in token
    assert codec.decrypt("cache-key-a", token) == plaintext
    assert codec.decrypt("cache-key-a", token.encode("ascii")) == plaintext
    assert codec.decrypt("cache-key-b", token) is None
    assert other.decrypt("cache-key-a", token) is None

    tampered = token[:-1] + ("A" if token[-1] != "A" else "B")
    assert codec.decrypt("cache-key-a", tampered) is None
    assert codec.decrypt("cache-key-a", "not-a-token") is None
    assert codec.decrypt("cache-key-a", "{}") is None
    assert codec.decrypt("cache-key-a", None) is None

    en = codec.header_digest(("authorization",), {"authorization": "Bearer a"})
    fr = codec.header_digest(("authorization",), {"authorization": "Bearer b"})
    missing = codec.header_digest(("authorization",), {})
    empty = codec.header_digest(("authorization",), {"authorization": ""})
    assert len(en) == 64
    assert len({en, fr, missing, empty}) == 4
    assert en != ec._header_digest(("authorization",), {"authorization": "Bearer a"})


def test_spec_key_for_with_headers():
    codec = CacheCodec("spec-key-0123456789abcdef")
    spec = EndpointCacheSpec(30, ("accept-language",))
    req_en = types.SimpleNamespace(
        method="GET", originalUrl="/x?y=1",
        headers={"accept-language": "en"},
    )
    req_fr = types.SimpleNamespace(
        method="GET", originalUrl="/x?y=1",
        headers={"accept-language": "fr"},
    )
    req_missing = types.SimpleNamespace(
        method="GET", originalUrl="/x?y=1", headers={},
    )
    req_empty = types.SimpleNamespace(
        method="GET", originalUrl="/x?y=1",
        headers={"accept-language": ""},
    )
    keys = {
        spec.key_for(req, codec) for req in (req_en, req_fr, req_missing, req_empty)
    }
    assert len(keys) == 4
    for key in keys:
        assert key.startswith("flameo:epcache:h:")
        assert key.endswith(":GET:/x?y=1")
        assert "en" not in key.split(":h:", 1)[1].split(":", 1)[0]
    assert spec.key_for(req_en) != spec.key_for(req_en, codec)
    assert EndpointCacheSpec(30).key_for(req_en) == "flameo:epcache:GET:/x?y=1"


@pytest.mark.asyncio
async def test_headers_vary_cached_responses_asgi(app_factory, asgi_client):
    app = app_factory(cache_key="asgi-headers-key-0123456789")
    calls = {"n": 0}

    @app.cache(ttl=30, headers=["Accept-Language"])
    @app.get("/items")
    async def items(req, res):
        calls["n"] += 1
        await res.json({
            "n": calls["n"],
            "lang": req.headers.get("accept-language"),
        })

    en1 = await asgi_client(
        app, path="/items", headers={"Accept-Language": "en"},
    )
    en2 = await asgi_client(
        app, path="/items",
        headers={"Accept-Language": "en", "X-Other": "ignored"},
    )
    fr = await asgi_client(
        app, path="/items", headers={"Accept-Language": "fr"},
    )
    missing = await asgi_client(app, path="/items")
    empty = await asgi_client(
        app, path="/items", headers={"Accept-Language": ""},
    )
    query = await asgi_client(
        app, path="/items", query=b"page=2",
        headers={"Accept-Language": "en"},
    )

    assert en1["headers"]["x-flameo-cache"] == ["MISS"]
    assert en2["headers"]["x-flameo-cache"] == ["HIT"]
    assert json.loads(en2["body"]) == {"n": 1, "lang": "en"}
    assert fr["headers"]["x-flameo-cache"] == ["MISS"]
    assert json.loads(fr["body"])["n"] == 2
    assert missing["headers"]["x-flameo-cache"] == ["MISS"]
    assert json.loads(missing["body"])["n"] == 3
    assert empty["headers"]["x-flameo-cache"] == ["MISS"]
    assert json.loads(empty["body"]) == {"n": 4, "lang": ""}
    assert query["headers"]["x-flameo-cache"] == ["MISS"]
    assert json.loads(query["body"])["n"] == 5


@pytest.mark.asyncio
async def test_headers_vary_cached_responses_rsgi(app_factory, rsgi_client):
    app = app_factory(cache_key="rsgi-headers-key-0123456789")
    calls = {"n": 0}

    @app.cache(ttl=30, headers=["accept-language"])
    @app.get("/items")
    async def items(req, res):
        calls["n"] += 1
        await res.json({"n": calls["n"]})

    en1 = await rsgi_client(
        app, path="/items", headers={"accept-language": "en"},
    )
    en2 = await rsgi_client(
        app, path="/items", headers={"accept-language": "en"},
    )
    fr = await rsgi_client(
        app, path="/items", headers={"accept-language": "fr"},
    )
    assert en1["headers"]["x-flameo-cache"] == ["MISS"]
    assert en2["headers"]["x-flameo-cache"] == ["HIT"]
    assert json.loads(en2["body"])["n"] == 1
    assert fr["headers"]["x-flameo-cache"] == ["MISS"]
    assert json.loads(fr["body"])["n"] == 2


@pytest.mark.asyncio
async def test_router_cache_headers(app_factory, asgi_client):
    app = app_factory(cache_key="router-headers-key-0123456789")
    router = Router()
    calls = {"n": 0}

    @router.cache(ttl=30, headers=["x-tenant"])
    @router.get("/items")
    async def items(req, res):
        calls["n"] += 1
        await res.json({"n": calls["n"], "tenant": req.headers.get("x-tenant")})

    app.use_router("/api", router)
    a1 = await asgi_client(app, path="/api/items", headers={"x-tenant": "a"})
    a2 = await asgi_client(app, path="/api/items", headers={"x-tenant": "a"})
    b1 = await asgi_client(app, path="/api/items", headers={"x-tenant": "b"})
    assert a1["headers"]["x-flameo-cache"] == ["MISS"]
    assert a2["headers"]["x-flameo-cache"] == ["HIT"]
    assert json.loads(a2["body"]) == {"n": 1, "tenant": "a"}
    assert b1["headers"]["x-flameo-cache"] == ["MISS"]
    assert json.loads(b1["body"]) == {"n": 2, "tenant": "b"}


@pytest.mark.asyncio
async def test_memory_store_entries_are_encrypted(app_factory, asgi_client):
    app = app_factory(cache_key="memory-encryption-key-0123456789")
    secret_body = "TOPSECRETBODYVALUE0123456789"
    secret_header = "TOPSECRETHEADERVALUE0123456789"
    tenant = "TENANTALPHA0123456789"

    @app.cache(ttl=30, headers=["x-tenant"])
    @app.get("/secret")
    async def secret(req, res):
        res.setHeader("X-Secret", secret_header)
        await res.json({"value": secret_body, "tenant": req.headers.get("x-tenant")})

    first = await asgi_client(app, path="/secret", headers={"x-tenant": tenant})
    assert first["status"] == 200
    assert first["headers"]["x-flameo-cache"] == ["MISS"]

    data = app._response_memory_cache._data
    assert len(data) == 1
    key, slot = next(iter(data.items()))
    payload = slot[1]
    assert isinstance(payload, str)
    assert secret_body not in payload
    assert secret_header not in payload
    assert tenant not in payload
    assert tenant not in key
    with pytest.raises(Exception):
        json.loads(payload)

    second = await asgi_client(app, path="/secret", headers={"x-tenant": tenant})
    assert second["headers"]["x-flameo-cache"] == ["HIT"]
    assert json.loads(second["body"])["value"] == secret_body
    assert second["headers"]["x-secret"] == [secret_header]


@pytest.mark.asyncio
async def test_redis_path_encrypts_and_decrypts_bytes(app_factory, asgi_client):
    app = app_factory(cache_key="redis-encryption-key-0123456789")
    fake = _FakeRedis()
    app.CACHE = fake
    secret_body = "REDISSECRETBODY0123456789"

    @app.cache(ttl=30)
    @app.get("/redis")
    async def redis_route(req, res):
        await res.json({"value": secret_body})

    first = await asgi_client(app, path="/redis")
    second = await asgi_client(app, path="/redis")
    assert first["headers"]["x-flameo-cache"] == ["MISS"]
    assert second["headers"]["x-flameo-cache"] == ["HIT"]
    assert json.loads(second["body"])["value"] == secret_body
    assert fake.last_ex is None
    assert 30000 <= fake.last_px <= 31000
    stored = next(iter(fake.d.values()))
    assert isinstance(stored, bytes)
    assert secret_body.encode() not in stored


@pytest.mark.asyncio
async def test_wrong_codec_treats_entry_as_miss():
    spec = EndpointCacheSpec(30)
    store = MemoryCacheStore()
    codec1 = CacheCodec("codec-one-0123456789abcdef")
    codec2 = CacheCodec("codec-two-0123456789abcdef")
    key = "flameo:epcache:GET:/x"
    capture = {
        "status": 200,
        "headers": [("x-a", "1")],
        "ct": "application/json",
        "body": b'{"ok":true}',
    }

    class R:
        _sent = True
        _streamed = False
        _streaming = False

    await _maybe_store(spec, store, key, capture, R(), codec=codec1)
    assert await store.get(key) is not None

    called = []

    async def invoke():
        called.append(True)
        return "ran"

    out = await cached_invoke(spec, store, key, _Response(), invoke, codec=codec2)
    assert out == "ran"
    assert called == [True]

    called.clear()
    out2 = await cached_invoke(spec, store, key, _Response(), invoke, codec=codec1)
    assert out2 is None
    assert called == []


@pytest.mark.asyncio
async def test_non_get_head_cache_is_disabled_with_warning(app_factory, asgi_client):
    app = app_factory(cache_key="method-guard-key-0123456789")
    calls = {"post_above": 0, "post_below": 0, "head": 0}

    with pytest.warns(UserWarning, match="disabled for HTTP methods"):
        @app.cache(ttl=30)
        @app.post("/post-above")
        async def post_above(req, res):
            calls["post_above"] += 1
            await res.json({"n": calls["post_above"]})

    with pytest.warns(UserWarning, match="disabled for HTTP methods"):
        @app.post("/post-below")
        @app.cache(ttl=30)
        async def post_below(req, res):
            calls["post_below"] += 1
            await res.json({"n": calls["post_below"]})

    a1 = await asgi_client(app, method="POST", path="/post-above")
    a2 = await asgi_client(app, method="POST", path="/post-above")
    b1 = await asgi_client(app, method="POST", path="/post-below")
    b2 = await asgi_client(app, method="POST", path="/post-below")
    assert json.loads(a1["body"])["n"] == 1
    assert json.loads(a2["body"])["n"] == 2
    assert json.loads(b1["body"])["n"] == 1
    assert json.loads(b2["body"])["n"] == 2
    for response in (a1, a2, b1, b2):
        assert "x-flameo-cache" not in response["headers"]
    assert app._response_memory_cache._data == {}

    @app.head("/head")
    @app.cache(ttl=30)
    async def head_route(req, res):
        calls["head"] += 1
        await res.json({"n": calls["head"]})

    h1 = await asgi_client(app, method="HEAD", path="/head")
    h2 = await asgi_client(app, method="HEAD", path="/head")
    assert h1["headers"]["x-flameo-cache"] == ["MISS"]
    assert h2["headers"]["x-flameo-cache"] == ["HIT"]
    assert len(app._response_memory_cache._data) == 1


@pytest.mark.asyncio
async def test_router_non_get_cache_is_disabled_with_warning(app_factory, asgi_client):
    app = app_factory(cache_key="router-method-key-0123456789")
    router = Router()
    calls = {"n": 0}

    with pytest.warns(UserWarning, match="disabled for HTTP methods"):
        @router.cache(ttl=30)
        @router.put("/item")
        async def put_item(req, res):
            calls["n"] += 1
            await res.json({"n": calls["n"]})

    with pytest.warns(UserWarning, match="disabled for HTTP methods"):
        @router.patch("/item")
        @router.cache(ttl=30)
        async def patch_item(req, res):
            calls["n"] += 1
            await res.json({"n": calls["n"]})

    app.use_router("/api", router)
    p1 = await asgi_client(app, method="PUT", path="/api/item")
    p2 = await asgi_client(app, method="PUT", path="/api/item")
    q1 = await asgi_client(app, method="PATCH", path="/api/item")
    q2 = await asgi_client(app, method="PATCH", path="/api/item")
    assert json.loads(p1["body"])["n"] == 1
    assert json.loads(p2["body"])["n"] == 2
    assert json.loads(q1["body"])["n"] == 3
    assert json.loads(q2["body"])["n"] == 4
    for response in (p1, p2, q1, q2):
        assert "x-flameo-cache" not in response["headers"]
    assert app._response_memory_cache._data == {}


@pytest.mark.asyncio
async def test_plaintext_mode_stores_parseable_entries(app_factory, asgi_client):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        app = app_factory()

        @app.cache(ttl=30)
        @app.get("/plain")
        async def plain(req, res):
            await res.json({"value": "PLAINBODY0123456789"})

        first = await asgi_client(app, path="/plain")
        second = await asgi_client(app, path="/plain")

    assert first["headers"]["x-flameo-cache"] == ["MISS"]
    assert second["headers"]["x-flameo-cache"] == ["HIT"]
    stored = next(iter(app._response_memory_cache._data.values()))[1]
    raw = stored.decode("utf-8") if isinstance(stored, (bytes, bytearray)) else stored
    decoded = json.loads(raw)
    assert decoded["s"] == 200
    assert set(decoded) == {"s", "h", "ct", "b"}
