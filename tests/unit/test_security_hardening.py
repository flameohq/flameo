import json
import os
from types import SimpleNamespace

import pytest

import flameo.cycles as cycles
from flameo import Flameo
from flameo.cors import make_cors_middleware
from flameo.cycles import Request
from flameo.parser import RequestParser, cleanup_request_temp_files, parse_multipart_body_streaming
from flameo.flameo import File


async def _chunks(data):
    yield data


class _Res:
    def __init__(self):
        self.headers = {}
        self.sent = None

    def setHeader(self, key, value):
        self.headers[key] = value

    async def send(self, body, status=None):
        self.sent = (body, status)


class _Req:
    def __init__(self, method="GET", headers=None):
        self.method = method
        self.headers = headers or {}


@pytest.fixture
def parser_tmp(monkeypatch, tmp_path):
    import flameo.parser as parser
    monkeypatch.setattr(parser, "TEMP_DIR", tmp_path)
    yield tmp_path


@pytest.fixture
def clean_tracked():
    yield


@pytest.fixture
def fake_symlink(monkeypatch):
    realpath = os.path.realpath
    mapping = {}

    def fake(path):
        return mapping.get(os.path.normpath(str(path)), realpath(path))

    monkeypatch.setattr(os.path, "realpath", fake)
    return mapping


async def test_upload_to_rejects_escaping_names(tmp_path, clean_tracked):
    dest = tmp_path / "uploads"
    dest.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    names = (
        "../escaped.txt",
        "sub/../../escaped.txt",
        str(outside / "absolute.txt"),
    )
    if os.name == "nt":
        names += ("..\\escaped.txt",)
    for name in names:
        with pytest.raises(ValueError, match="inside the upload directory"):
            await File(file_content=b"x", filename="a.txt").upload_to(str(dest), name=name)
    assert not (tmp_path / "escaped.txt").exists()
    assert not (outside / "absolute.txt").exists()
    assert list(dest.iterdir()) == []


async def test_upload_to_rejects_client_filename_traversal(tmp_path, clean_tracked):
    dest = tmp_path / "uploads"
    dest.mkdir()
    with pytest.raises(ValueError, match="inside the upload directory"):
        await File(file_content=b"x", filename="../../evil.txt").upload_to(str(dest))
    assert list(dest.iterdir()) == []


def test_multipart_parser_sanitizes_client_filename(parser_tmp, clean_tracked):
    for raw in ("../../evil.txt", "..\\..\\evil.txt", "C:\\secret\\evil.txt"):
        body = (
            b'--B\r\nContent-Disposition: form-data; name="f"; filename="'
            + raw.encode()
            + b'"\r\nContent-Type: text/plain\r\n\r\nhi\r\n--B--\r\n'
        )
        _, files = RequestParser.parse_multipart_body(
            "multipart/form-data; boundary=B", body
        )
        assert files["f"].filename == "evil.txt"


async def test_streaming_multipart_sanitizes_client_filename(parser_tmp, clean_tracked):
    body = (
        b'--B\r\nContent-Disposition: form-data; name="f"; filename="../../evil.txt"\r\n'
        b"\r\nhi\r\n--B--\r\n"
    )
    _, files, paths = await parse_multipart_body_streaming(
        "multipart/form-data; boundary=B", _chunks(body)
    )
    try:
        assert files["f"].filename == "evil.txt"
    finally:
        await cleanup_request_temp_files(paths)


async def test_trusted_proxy_ignores_client_spoofed_forwarded_prefix():
    async def receive():
        return {"type": "http.disconnect"}

    scope = {
        "type": "http", "method": "GET", "path": "/",
        "query_string": b"", "server": ("srv", 80), "client": ("10.0.0.1", 1234),
        "headers": [
            (b"x-forwarded-for", b"9.9.9.9, 1.2.3.4"),
            (b"x-forwarded-proto", b"http, https"),
        ],
    }
    req = Request(scope, receive, 1024, ["10.0.0.1"])
    assert req.ip == "1.2.3.4"
    assert req.secure is True
    assert req.protocol == "https"


def test_trust_ip_accepts_only_an_ip_list():
    assert Flameo(trust_ip=["10.0.0.1", "::1"]).trust_ip == frozenset({"10.0.0.1", "::1"})
    with pytest.raises(ValueError, match="trust_ip"):
        Flameo(trust_ip=True)
    with pytest.raises(ValueError, match="trust_ip"):
        Flameo(trust_ip="10.0.0.1")
    with pytest.raises(ValueError, match="invalid IP"):
        Flameo(trust_ip=["not-an-ip"])


def test_cors_rejects_wildcard_with_credentials():
    with pytest.raises(ValueError, match="credentials"):
        make_cors_middleware(None, credentials=True)
    with pytest.raises(ValueError, match="credentials"):
        make_cors_middleware(None, origins="*", credentials=True)


async def test_cors_preflight_does_not_reflect_disallowed_headers():
    mw = make_cors_middleware(
        None, origins=["https://a.example"], headers=["Content-Type"]
    )
    denied = _Res()
    await mw(
        _Req("OPTIONS", {
            "origin": "https://a.example",
            "access-control-request-headers": "X-Token",
        }),
        denied,
    )
    assert denied.headers["Access-Control-Allow-Headers"] == "Content-Type"

    allowed = _Res()
    await mw(
        _Req("OPTIONS", {
            "origin": "https://a.example",
            "access-control-request-headers": "Content-Type",
        }),
        allowed,
    )
    assert allowed.headers["Access-Control-Allow-Headers"] == "Content-Type"


async def _register_ip_route(app):
    @app.get("/ip")
    async def ip(req, res):
        await res.json({
            "ip": req.ip,
            "ips": req.ips,
            "secure": req.secure,
            "protocol": req.protocol,
        })


async def test_ip_from_rsgi_scope_string_client():
    class Proto:
        def response_bytes(self, *, status, headers, body):
            self.response = (status, headers, body)

    app = Flameo()

    @app.get("/ip")
    async def ip(req, res):
        await res.json({"ip": req.ip})

    scope = SimpleNamespace(
        method="GET", path="/ip", query_string=b"", headers={},
        scheme="http", server="srv:80", client="203.0.113.5:1234",
    )
    proto = Proto()
    await app.__rsgi__(scope, proto)
    assert json.loads(proto.response[2]) == {"ip": "203.0.113.5"}


async def test_forwarded_headers_ignored_by_default(app_factory, asgi_client):
    app = app_factory()
    await _register_ip_route(app)
    result = await asgi_client(
        app,
        path="/ip",
        headers={"X-Forwarded-For": "1.2.3.4", "X-Forwarded-Proto": "https"},
    )
    assert json.loads(result["body"]) == {
        "ip": "127.0.0.1", "ips": [], "secure": False, "protocol": "http",
    }


async def test_forwarded_headers_honored_when_trusted(app_factory, asgi_client):
    app = app_factory(trust_ip=["127.0.0.1"])
    await _register_ip_route(app)
    result = await asgi_client(
        app,
        path="/ip",
        headers={"X-Forwarded-For": "1.2.3.4", "X-Forwarded-Proto": "https"},
    )
    assert json.loads(result["body"]) == {
        "ip": "1.2.3.4", "ips": ["1.2.3.4"], "secure": True, "protocol": "https",
    }


async def test_forwarded_headers_honored_only_from_trusted_proxy():
    async def receive():
        return {"type": "http.disconnect"}

    def request(client):
        scope = {
            "type": "http", "method": "GET", "path": "/",
            "query_string": b"", "server": ("srv", 80), "client": client,
            "headers": [(b"x-forwarded-for", b"1.2.3.4")],
        }
        return Request(scope, receive, 1024, ["10.0.0.1"])

    trusted = request(("10.0.0.1", 1234))
    assert trusted.ip == "1.2.3.4"
    assert trusted.ips == ["1.2.3.4"]
    untrusted = request(("127.0.0.1", 1234))
    assert untrusted.ip == "127.0.0.1"
    assert untrusted.ips == []


async def test_use_static_rejects_symlink_outside_root(
    app_factory, asgi_client, tmp_path, fake_symlink
):
    root = tmp_path / "public"
    root.mkdir()
    secret = tmp_path / "secret.txt"
    secret.write_text("top secret")
    link = root / "leak.txt"
    link.write_text("placeholder")
    fake_symlink[os.path.normpath(str(link))] = str(secret)

    app = app_factory()
    app.use_static("/assets", str(root))
    result = await asgi_client(app, path="/assets/leak.txt")
    assert result["status"] == 403
    assert b"top secret" not in result["body"]


async def test_serve_static_rejects_symlink_outside_root(
    app_factory, asgi_client, tmp_path, fake_symlink
):
    root = tmp_path / "public"
    root.mkdir()
    secret = tmp_path / "secret.txt"
    secret.write_text("top secret")
    link = root / "leak.txt"
    link.write_text("placeholder")
    fake_symlink[os.path.normpath(str(link))] = str(secret)

    app = app_factory()
    app.serve_static("/legacy", str(root))
    result = await asgi_client(app, path="/legacy/leak.txt")
    assert result["status"] == 403
    assert b"top secret" not in result["body"]


def test_resolve_static_file_rejects_symlink_swapped_after_open(
    tmp_path, fake_symlink
):
    sub = tmp_path / "sub"
    sub.mkdir()
    target = sub / "file.txt"
    target.write_text("ok", encoding="utf-8")
    handle, _stat, err = cycles._resolve_static_file(str(sub), "file.txt")[1:]
    assert err is None
    handle.close()

    secret = tmp_path.parent / (tmp_path.name + ".secret")
    secret.write_text("secret", encoding="utf-8")
    fake_symlink[os.path.normpath(str(target))] = str(secret)
    assert cycles._resolve_static_file(str(sub), "file.txt")[3] == "escape"


async def test_default_not_found_escapes_method_and_path(app_factory, asgi_client):
    app = app_factory()
    result = await asgi_client(app, path='/<script>alert("x")</script>')
    assert result["status"] == 404
    assert b"<script>" not in result["body"]
    assert b"&lt;script&gt;" in result["body"]
    assert b"&quot;x&quot;" in result["body"]

    plain = await asgi_client(app, path="/missing")
    assert plain["status"] == 404
    assert b"Cannot GET /missing" in plain["body"]


@pytest.mark.asyncio
async def test_cache_hit_keeps_fresh_middleware_headers(app_factory, asgi_client):
    app = app_factory(cache_key="m5-cache-key-0123456789abcdef")
    state = {"mw": 0, "handler": 0}

    async def headers_middleware(req, res):
        state["mw"] += 1
        res.setHeader("X-Request-Id", f"rid-{state['mw']}")
        res.setHeader("X-Shared", "mw")
        res.setHeader("X-Override", "mw")

    app.use(headers_middleware)

    @app.cache(ttl=30)
    @app.get("/cached-headers")
    async def cached_headers(req, res):
        state["handler"] += 1
        res.setHeader("X-Handler", "handler")
        res.setHeader("X-Override", "handler")
        await res.send("body")

    first = await asgi_client(app, path="/cached-headers")
    second = await asgi_client(app, path="/cached-headers")
    assert first["headers"]["x-flameo-cache"] == ["MISS"]
    assert second["headers"]["x-flameo-cache"] == ["HIT"]
    assert state == {"mw": 2, "handler": 1}
    assert first["headers"]["x-request-id"] == ["rid-1"]
    assert second["headers"]["x-request-id"] == ["rid-2"]
    assert second["headers"]["x-shared"] == ["mw"]
    assert second["headers"]["x-handler"] == ["handler"]
    assert second["headers"]["x-override"] == ["handler"]


@pytest.mark.asyncio
async def test_replay_rsgi_merges_current_headers():
    from flameo.endpoint_cache import _replay_entry

    entry = (200, [("x-handler", "1")], "text/plain", b"body")
    sent = {}

    class FakeRes:
        def __init__(self):
            self._hdr = [("x-mw", "fresh"), ("x-shared", "mw")]

        def setHeader(self, key, value):
            kl = key.lower()
            self._hdr = [(k, v) for k, v in self._hdr if k != kl]
            self._hdr.append((kl, value))

        async def _send_body(self, body, content_type, status):
            sent.update(body=body, status=status)

    res = FakeRes()
    await _replay_entry(res, entry)
    headers = dict(res._hdr)
    assert headers["x-mw"] == "fresh"
    assert headers["x-shared"] == "mw"
    assert headers["x-handler"] == "1"
    assert headers["x-flameo-cache"] == "HIT"
    assert sent == {"body": b"body", "status": 200}


def test_content_disposition_helper_strips_unsafe_characters():
    header = cycles._content_disposition(
        "attachment", 'bad"name\r\nX-Evil: 1\\résumé.pdf',
    )
    assert b"\r" not in header
    assert b"\n" not in header
    text = header.decode("latin-1")
    assert text.startswith('attachment; filename="')
    fallback = text.split('filename="', 1)[1].split('"', 1)[0]
    assert '"' not in fallback
    assert "\\" not in fallback
    assert "/" not in fallback
    assert fallback == "r?sum?.pdf"
    assert "filename*=UTF-8''r%C3%A9sum%C3%A9.pdf" in text


@pytest.mark.asyncio
async def test_export_sanitizes_content_disposition_and_headers(
    app_factory, asgi_client,
):
    from flameo.cycles import RSGIResponse, Response

    app = app_factory()

    @app.get("/export")
    async def export_route(req, res):
        await res.export(
            b"payload",
            'evil"\r\nX-Injected: 1.txt',
            headers={"X-Extra": "1"},
        )

    result = await asgi_client(app, path="/export")
    assert result["status"] == 200
    assert "x-injected" not in result["headers"]
    content_disposition = result["headers"]["content-disposition"][0]
    assert "\r" not in content_disposition
    assert "\n" not in content_disposition
    assert content_disposition.startswith("attachment; filename=")
    assert "filename*=UTF-8''" in content_disposition
    assert result["headers"]["x-extra"] == ["1"]
    assert result["body"] == b"payload"

    asgi_res = Response(None, app=app)
    with pytest.raises(ValueError, match="control"):
        await asgi_res.export(b"x", "a.txt", headers={"X-Bad": "a\r\nb"})

    rsgi_res = RSGIResponse(app=app)
    await rsgi_res.export(b"x", 'a"b.txt', headers={"X-Ok": "1"})
    headers = dict(rsgi_res._hdr)
    assert headers["x-ok"] == "1"
    assert headers["content-disposition"].startswith('attachment; filename="ab.txt"')
    with pytest.raises(ValueError, match="control"):
        await RSGIResponse(app=app).export(
            b"x", "a.txt", headers={"X-Bad": "a\r\nb"},
        )


def test_header_validation_rejects_bad_names_and_values(app_factory):
    from flameo.cycles import RSGIResponse, Response

    app = app_factory()
    for res in (Response(None, app=app), RSGIResponse(app=app)):
        with pytest.raises(ValueError, match="invalid header name"):
            res.setHeader("Bad Header", "x")
        with pytest.raises(ValueError, match="control"):
            res.setHeader("X-Test", "a\r\nb")
        with pytest.raises(ValueError, match="control"):
            res.setHeader("X-Test", "a\x00b")
        res.setHeader("X-Ok", "value")


def test_cookie_validation_and_encode_value(app_factory):
    from flameo.cycles import RSGIResponse, Response

    app = app_factory()
    for res in (Response(None, app=app), RSGIResponse(app=app)):
        with pytest.raises(ValueError, match="invalid cookie name"):
            res.cookie("bad name", "x")
        with pytest.raises(ValueError, match="cookie value"):
            res.cookie("a", "x; Domain=evil.com")
        with pytest.raises(ValueError, match="cookie value"):
            res.cookie("a", "x\r\nSet-Cookie: evil=1")
        with pytest.raises(ValueError, match="cookie path"):
            res.cookie("a", "x", path="/; Domain=evil")
        with pytest.raises(ValueError, match="cookie domain"):
            res.cookie("a", "x", domain="example.com; Path=/")
        with pytest.raises(ValueError, match="cookie expires"):
            res.cookie("a", "x", expires="soon\r\nX: y")
        with pytest.raises(ValueError, match="sameSite"):
            res.cookie("a", "x", sameSite="lax; Domain=evil")
        res.cookie("a", "hello world;x", encode_value=True)
        if hasattr(res, "_header_map"):
            value = res._header_map[b"set-cookie"][0].decode()
        else:
            value = dict(res._hdr)["set-cookie"]
        assert "a=hello%20world%3Bx" in value

    asgi_res = Response(None, app=app)
    with pytest.raises(ValueError, match="invalid cookie name"):
        asgi_res.clearCookie("bad name")
    with pytest.raises(ValueError, match="cookie path"):
        asgi_res.clearCookie("ok", path="/; x")

    multi = Response(
        None, app=app,
        req=SimpleNamespace(cookies={"good": "1", "bad name": "2"}),
    )
    multi.clearAllCookies()
    chunks = multi._header_map[b"set-cookie"]
    assert len(chunks) == 1
    assert b"good=" in chunks[0]


@pytest.mark.asyncio
async def test_body_load_propagates_cancellation():
    import asyncio

    class CancellingReceive:
        async def __call__(self):
            raise asyncio.CancelledError

    async def check(content_type):
        scope = {
            "type": "http",
            "method": "POST",
            "path": "/",
            "query_string": b"",
            "headers": [(b"content-type", content_type.encode())],
            "server": ("testserver", 80),
            "client": ("127.0.0.1", 1234),
        }
        req = Request(scope, CancellingReceive(), 1024)
        with pytest.raises(asyncio.CancelledError):
            await req.body

    await check("application/json")
    await check("multipart/form-data; boundary=xyz")


@pytest.mark.asyncio
async def test_oversized_body_returns_413(app_factory, asgi_client, rsgi_client):
    app = app_factory(max_body_size=16)

    @app.post("/big")
    async def big(req, res):
        await req.body
        await res.send("never")

    result = await asgi_client(
        app, method="POST", path="/big", body=b"x" * 32,
        headers={"content-type": "application/json"},
    )
    assert result["status"] == 413
    assert b"exceeds maximum size" in result["body"]

    declared = await asgi_client(
        app, method="POST", path="/big", body=b"",
        headers={"content-length": "9999"},
    )
    assert declared["status"] == 413

    rsgi_result = await rsgi_client(
        app, method="POST", path="/big", body=b"x" * 32,
    )
    assert rsgi_result["status"] == 413


@pytest.mark.asyncio
async def test_oversized_pydantic_body_returns_413(app_factory, asgi_client):
    from pydantic import BaseModel

    class Item(BaseModel):
        name: str

    app = app_factory(max_body_size=64)

    @app.post("/model")
    async def model(item: Item, res):
        await res.json({"name": item.name})

    result = await asgi_client(
        app, method="POST", path="/model",
        body=b'{"name":"' + b"x" * 80 + b'"}',
        headers={"content-type": "application/json"},
    )
    assert result["status"] == 413
    assert b"exceeds maximum size" in result["body"]

    malformed = await asgi_client(
        app, method="POST", path="/model", body=b"{not-json",
        headers={"content-type": "application/json"},
    )
    assert malformed["status"] == 422
    assert b"Could not parse request body" in malformed["body"]
    assert b"Expecting" not in malformed["body"]


@pytest.mark.asyncio
async def test_route_middleware_short_circuit_stops_handler(app_factory, asgi_client):
    from flameo import Router

    app = app_factory(cache_key="m15-cache-key-0123456789abcdef")
    calls = []

    async def deny(req, res):
        calls.append("deny")
        await res.status(401).send("denied")

    async def later(req, res):
        calls.append("later")

    @app.get("/guarded", middlewares=[deny, later])
    async def guarded(req, res):
        calls.append("handler")
        await res.send("secret")

    result = await asgi_client(app, path="/guarded")
    assert result["status"] == 401
    assert result["body"] == b"denied"
    assert calls == ["deny"]

    cached_calls = []

    async def cached_deny(req, res):
        cached_calls.append("deny")
        await res.status(403).send("forbidden")

    async def cached_later(req, res):
        cached_calls.append("later")

    @app.cache(ttl=30)
    @app.get("/cached-guarded", middlewares=[cached_deny, cached_later])
    async def cached_guarded(req, res):
        cached_calls.append("handler")
        await res.send("secret")

    cached_result = await asgi_client(app, path="/cached-guarded")
    assert cached_result["status"] == 403
    assert cached_result["body"] == b"forbidden"
    assert cached_calls == ["deny"]
    assert app._response_memory_cache._data == {}

    router = Router()
    router_calls = []

    async def router_deny(req, res):
        router_calls.append("deny")
        await res.status(401).send("router denied")

    @router.get("/guarded", middlewares=[router_deny])
    async def router_guarded(req, res):
        router_calls.append("handler")
        await res.send("secret")

    app.use_router("/api", router)
    router_result = await asgi_client(app, path="/api/guarded")
    assert router_result["status"] == 401
    assert router_result["body"] == b"router denied"
    assert router_calls == ["deny"]


@pytest.mark.asyncio
async def test_asgi_send_body_ignores_second_send(app_factory):
    from flameo.cycles import Response

    events = []

    async def send(event):
        events.append(event)

    res = Response(send, app=app_factory())
    await res.send("first")
    await res._send_body(b"second", b"text/plain", 200)
    starts = [event for event in events if event["type"] == "http.response.start"]
    assert len(starts) == 1
    assert starts[0]["status"] == 200


@pytest.mark.asyncio
async def test_serve_static_requires_prefix_boundary_and_handles_commonpath(
    app_factory, asgi_client, tmp_path, monkeypatch,
):
    root = tmp_path / "public"
    root.mkdir()
    (root / "secret.txt").write_text("secret", encoding="utf-8")

    app = app_factory()
    app.serve_static("/legacy", str(root))

    outside = await asgi_client(app, path="/legacyfoo/secret.txt")
    assert outside["status"] == 404
    assert outside["body"] != b"secret"

    def bad_commonpath(paths):
        raise ValueError("different drives")

    monkeypatch.setattr(os.path, "commonpath", bad_commonpath)
    malformed = await asgi_client(app, path="/legacy/secret.txt")
    assert malformed["status"] == 403
    assert malformed["body"] != b"secret"


@pytest.mark.asyncio
async def test_non_http_scopes_are_rejected(app_factory):
    app = app_factory()
    events = []

    async def send(event):
        events.append(event)

    await app({"type": "websocket"}, None, send)
    assert events[-1]["type"] == "websocket.close"
    assert events[-1]["code"] == 1008

    with pytest.raises(ValueError, match="unsupported ASGI scope type"):
        await app({"type": "custom"}, None, send)


@pytest.mark.asyncio
async def test_lifespan_failure_events(app_factory):
    app = app_factory()

    @app.startup
    async def failing_startup():
        raise RuntimeError("startup boom")

    events = []

    async def receive_startup():
        return {"type": "lifespan.startup"}

    async def send(event):
        events.append(event)

    await app.lifespan({}, receive_startup, send)
    failures = [
        event for event in events
        if event["type"] == "lifespan.startup.failed"
    ]
    assert len(failures) == 1
    assert "startup boom" in failures[0]["message"]

    other = app_factory()

    async def failing_shutdown():
        raise RuntimeError("shutdown boom")

    other.shutdown_db_pool = failing_shutdown
    shutdown_events = []

    async def receive_shutdown():
        return {"type": "lifespan.shutdown"}

    async def send_shutdown(event):
        shutdown_events.append(event)

    await other.lifespan({}, receive_shutdown, send_shutdown)
    failures = [
        event for event in shutdown_events
        if event["type"] == "lifespan.shutdown.failed"
    ]
    assert len(failures) == 1
    assert "shutdown boom" in failures[0]["message"]


@pytest.mark.asyncio
async def test_nosniff_default_on_all_response_shapes(app_factory, asgi_client, rsgi_client):
    app = app_factory()

    @app.get("/send")
    async def send_route(req, res):
        await res.send("ok")

    @app.get("/json")
    async def json_route(req, res):
        await res.json({"ok": True})

    @app.get("/export")
    async def export_route(req, res):
        await res.export(b"data", "a.txt")

    for path in ("/send", "/json", "/export", "/missing"):
        result = await asgi_client(app, path=path)
        assert result["headers"]["x-content-type-options"] == ["nosniff"]

    rsgi_result = await rsgi_client(app, path="/json")
    assert rsgi_result["headers"]["x-content-type-options"] == ["nosniff"]


def test_duplicate_request_headers_are_combined_or_first_wins():
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/",
        "query_string": b"",
        "headers": [
            (b"cookie", b"a=1"),
            (b"cookie", b"b=2"),
            (b"authorization", b"Bearer first"),
            (b"authorization", b"Bearer second"),
            (b"accept-language", b"en"),
            (b"accept-language", b"fr"),
            (b"x-custom", b"one"),
            (b"x-custom", b"two"),
        ],
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 1234),
    }
    headers = Request(scope, None, 1024).headers
    assert headers["cookie"] == "a=1; b=2"
    assert headers["authorization"] == "Bearer first"
    assert headers["accept-language"] == "en, fr"
    assert headers["x-custom"] == "two"
