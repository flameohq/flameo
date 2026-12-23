from __future__ import annotations

import os
from types import SimpleNamespace
from urllib.parse import quote

import pytest

import flameo.cycles as cycles
import flameo.templates as templates
from flameo.cycles import Response, RSGIResponse


def _query(name):
    return b"path=" + quote(str(name), safe="").encode("ascii")


@pytest.fixture
def fake_symlink(monkeypatch):
    realpath = os.path.realpath
    mapping = {}

    def fake(path):
        return mapping.get(os.path.normpath(str(path)), realpath(path))

    monkeypatch.setattr(os.path, "realpath", fake)
    return mapping


def _add_file_route(app, mode="sendFile"):
    @app.get("/file")
    async def file_route(req, res):
        path = req.query.get("path")
        if mode == "download":
            await res.download(path, req.query.get("filename"))
        else:
            await res.sendFile(path)

    return app


def test_allow_file_directory_validation_and_aliases(app_factory, tmp_path):
    root = tmp_path / "allowed"
    root.mkdir()
    exact = root / "one.txt"
    exact.write_text("one", encoding="utf-8")

    app = app_factory()
    with pytest.raises(TypeError):
        app.allow_file_directory(str(root))
    with pytest.raises(TypeError):
        app.allow_file_directory([123])
    with pytest.raises(ValueError):
        app.allow_file_directory([""])
    with pytest.raises(ValueError):
        app.allow_file_directory(["missing"])
    with pytest.raises(ValueError):
        app.allow_file_directory([str(root) + "\x00bad"])
    with pytest.raises(ValueError):
        app.allow_file_directory([os.path.abspath(os.sep)])

    app.allow_file_dir([str(root)])
    assert str(root) in app._allowed_file_dirs__
    app.allow_file_directory([str(exact)])
    assert str(exact) in app._allowed_file_targets__


@pytest.mark.asyncio
async def test_send_file_and_download_allowlist_subtree_and_exact(
    app_factory, asgi_client, rsgi_client, tmp_path
):
    root = tmp_path / "allowed"
    sub = root / "sub"
    sub.mkdir(parents=True)
    target = sub / "ok.txt"
    target.write_text("ok", encoding="utf-8")
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")

    app = _add_file_route(app_factory())
    denied = await asgi_client(app, path="/file", query=_query(target))
    assert denied["status"] == 403
    assert denied["body"] == b"Access denied"

    app.allow_file_directory([str(root)])
    sent = await asgi_client(app, path="/file", query=_query(target))
    assert sent["status"] == 200
    assert sent["body"] == b"ok"

    rsgi = _add_file_route(app_factory(), mode="download")
    rsgi.allow_file_directory([str(root)])
    result = await rsgi_client(rsgi, path="/file", query=_query(target))
    assert result["status"] == 200
    assert result["body"] == b"ok"
    assert "attachment" in result["headers"]["content-disposition"][0]

    assert (await asgi_client(app, path="/file", query=_query(outside)))["status"] == 403

    exact_app = _add_file_route(app_factory())
    exact_app.allow_file_directory([str(target)])
    assert (await asgi_client(exact_app, path="/file", query=_query(target)))["status"] == 200
    other = sub / "other.txt"
    other.write_text("other", encoding="utf-8")
    assert (await asgi_client(exact_app, path="/file", query=_query(other)))["status"] == 403


@pytest.mark.asyncio
async def test_allowlist_relative_to_captured_app_root(
    app_factory, asgi_client, tmp_path, monkeypatch
):
    repo = tmp_path / "project"
    reports = repo / "reports"
    reports.mkdir(parents=True)
    (reports / "q1.txt").write_text("q1", encoding="utf-8")
    monkeypatch.chdir(repo)
    app = _add_file_route(app_factory())
    app.allow_file_directory(["reports"])
    monkeypatch.chdir(tmp_path)
    result = await asgi_client(app, path="/file", query=_query("reports/q1.txt"))
    assert result["status"] == 200
    assert result["body"] == b"q1"


@pytest.mark.asyncio
async def test_send_file_rejects_traversal_and_nul_paths(
    app_factory, asgi_client, tmp_path
):
    root = tmp_path / "allowed"
    sub = root / "sub"
    sub.mkdir(parents=True)
    (root / "ok.txt").write_text("ok", encoding="utf-8")
    (root / "sub" / "nested.txt").write_text("nested", encoding="utf-8")
    outside = tmp_path / "secret.txt"
    outside.write_text("secret", encoding="utf-8")

    app = _add_file_route(app_factory())
    app.allow_file_directory([str(root)])

    cases = [
        _query("../secret.txt"),
        _query("..\\secret.txt"),
        _query("sub/../ok.txt"),
        _query(str(outside)),
        _query("ok.txt\x00.jpg"),
    ]
    for query in cases:
        result = await asgi_client(app, path="/file", query=query)
        assert result["status"] == 403, query
        assert b"secret" not in result["body"]

    double_encoded = await asgi_client(
        app, path="/file", query=b"path=%252e%252e%252fsecret.txt",
    )
    assert double_encoded["status"] in (403, 404)
    assert b"secret" not in double_encoded["body"]

    nested = await asgi_client(
        app, path="/file", query=_query(sub / "nested.txt"),
    )
    assert nested["status"] == 200
    assert nested["body"] == b"nested"


def test_resolve_allowed_path_does_not_decode_again(tmp_path):
    from flameo import Flameo

    root = tmp_path / "allowed"
    root.mkdir()
    app = Flameo()
    app.allow_file_directory([str(root)])
    encoded_name = os.path.join(str(root), "%2e%2e%2fsecret.txt")
    resolved, err = cycles._resolve_allowed_path(app, encoded_name)
    assert err is None
    assert cycles._is_path_within(resolved, root)
    assert resolved.endswith("%2e%2e%2fsecret.txt")


@pytest.mark.asyncio
async def test_send_file_rejects_symlink_escape_and_swap(
    app_factory, asgi_client, tmp_path, fake_symlink
):
    root = tmp_path / "allowed"
    root.mkdir()
    target = root / "leak.txt"
    target.write_text("placeholder", encoding="utf-8")
    pinned = root / "pinned.txt"
    pinned.write_text("pinned", encoding="utf-8")
    secret = tmp_path / "secret.txt"
    secret.write_text("top secret", encoding="utf-8")

    app = _add_file_route(app_factory())
    app.allow_file_directory([str(root)])
    exact_app = _add_file_route(app_factory())
    exact_app.allow_file_directory([str(pinned)])
    fake_symlink[os.path.normpath(str(target))] = str(secret)
    fake_symlink[os.path.normpath(str(pinned))] = str(secret)

    result = await asgi_client(app, path="/file", query=_query(target))
    assert result["status"] == 403
    assert b"top secret" not in result["body"]

    swapped = await asgi_client(exact_app, path="/file", query=_query(pinned))
    assert swapped["status"] == 403
    assert b"top secret" not in swapped["body"]


@pytest.mark.asyncio
async def test_attachment_header_setter_and_chaining(
    app_factory, asgi_client, tmp_path
):
    app = app_factory()
    res = Response(None, app=app)
    assert res.attachment("report.pdf") is res
    headers = res._header_map
    assert headers[b"content-disposition"].startswith(
        b'attachment; filename="report.pdf"'
    )
    assert headers[b"content-type"] == b"application/pdf"

    bare = Response(None, app=app)
    assert bare.attachment() is bare
    assert bare._header_map[b"content-disposition"] == b"attachment"
    assert b"content-type" not in bare._header_map

    custom = Response(None, app=app)
    custom.setHeader("Content-Type", "application/custom")
    custom.attachment("x.pdf")
    assert custom._header_map[b"content-type"] == b"application/custom"

    safe = Response(None, app=app)
    safe.attachment("../../evil\\name.txt")
    disposition = safe._header_map[b"content-disposition"]
    assert b'filename="name.txt"' in disposition
    assert b".." not in disposition
    assert safe._header_map[b"content-type"] == b"text/plain"

    with pytest.raises(TypeError):
        res.attachment(123)

    rsgi = RSGIResponse(app=app)
    assert rsgi.attachment("report.pdf") is rsgi
    rsgi_headers = dict(rsgi._hdr)
    assert rsgi_headers["content-type"] == "application/pdf"
    assert rsgi_headers["content-disposition"].startswith(
        'attachment; filename="report.pdf"'
    )

    sent = Response(None, app=app)
    sent._sent = True
    sent.attachment("ignored.pdf")
    assert sent._header_map is None


@pytest.mark.asyncio
async def test_attachment_with_send_file_send_and_explicit_header(
    app_factory, asgi_client, tmp_path
):
    root = tmp_path / "allowed"
    root.mkdir()
    target = root / "data.pdf"
    target.write_bytes(b"%PDF-data")
    (root / "other.txt").write_text("other", encoding="utf-8")

    app = app_factory()
    app.allow_file_directory([str(root)])

    @app.get("/attached")
    async def attached(req, res):
        res.attachment(req.query.get("name"))
        await res.sendFile(req.query["path"])

    @app.get("/attached-bytes")
    async def attached_bytes(req, res):
        res.attachment("report.pdf")
        await res.send(b"payload")

    @app.get("/explicit")
    async def explicit(req, res):
        res.attachment("report.pdf")
        res.setHeader("Content-Disposition", 'inline; filename="custom.txt"')
        await res.sendFile(req.query["path"])

    attached_result = await asgi_client(
        app, path="/attached", query=_query(target),
    )
    assert attached_result["status"] == 200
    disposition = attached_result["headers"]["content-disposition"][0]
    assert 'attachment; filename="data.pdf"' in disposition
    assert "application/pdf" == attached_result["headers"]["content-type"][0]

    renamed = await asgi_client(
        app, path="/attached",
        query=_query(target) + b"&name=renamed.txt",
    )
    assert 'filename="renamed.txt"' in renamed["headers"]["content-disposition"][0]

    bytes_result = await asgi_client(app, path="/attached-bytes")
    assert bytes_result["headers"]["content-type"] == ["application/pdf"]
    assert "attachment; filename=" in bytes_result["headers"]["content-disposition"][0]
    assert bytes_result["body"] == b"payload"

    explicit_result = await asgi_client(
        app, path="/explicit", query=_query(target),
    )
    assert explicit_result["headers"]["content-disposition"] == [
        'inline; filename="custom.txt"'
    ]

    @app.get("/attached-denied")
    async def attached_denied(req, res):
        res.attachment("other.txt")
        await res.sendFile(req.query["path"])

    outside = tmp_path / "outside.txt"
    outside.write_text("outside", encoding="utf-8")
    denied = await asgi_client(
        app, path="/attached-denied", query=_query(outside),
    )
    assert denied["status"] == 403

    fixture_app = app_factory()
    fixture_app.allow_file_directory([str(root)])

    @fixture_app.get("/download-traversal")
    async def download_traversal(req, res):
        await res.download(req.query["path"], filename="../../evil.txt")

    download = await asgi_client(
        fixture_app, path="/download-traversal", query=_query(target),
    )
    assert 'filename="evil.txt"' in download["headers"]["content-disposition"][0]
    assert ".." not in download["headers"]["content-disposition"][0]


@pytest.mark.asyncio
@pytest.mark.parametrize("mount", ["use_static", "serve_static"])
async def test_static_dotfiles_methods_and_head(
    app_factory, asgi_client, tmp_path, monkeypatch, mount
):
    root = tmp_path / "public"
    root.mkdir()
    (root / "visible.txt").write_text("visible", encoding="utf-8")
    (root / ".secret").write_text("hidden", encoding="utf-8")

    app = app_factory()
    getattr(app, mount)("/assets", str(root))

    blocked = await asgi_client(app, path="/assets/.secret")
    assert blocked["status"] == 404
    assert b"hidden" not in blocked["body"]
    assert (await asgi_client(app, "POST", path="/assets/visible.txt"))["status"] == 404
    assert (await asgi_client(app, path="/assetsfoo/visible.txt"))["status"] == 404

    real_read = cycles._read_open_file
    monkeypatch.setattr(
        cycles, "_read_open_file",
        lambda _handle: (_ for _ in ()).throw(AssertionError("HEAD read body")),
    )
    head = await asgi_client(app, "HEAD", path="/assets/visible.txt")
    assert head["status"] == 200
    assert head["body"] == b""
    assert head["headers"]["content-length"] == ["7"]
    monkeypatch.setattr(cycles, "_read_open_file", real_read)

    allowed_app = app_factory()
    getattr(allowed_app, mount)(
        "/assets", str(root), allow_dotfiles=True,
    )
    allowed = await asgi_client(allowed_app, path="/assets/.secret")
    assert allowed["status"] == 200
    assert allowed["body"] == b"hidden"


@pytest.mark.asyncio
async def test_use_static_non_get_falls_through_to_route(
    app_factory, asgi_client, tmp_path
):
    root = tmp_path / "public"
    root.mkdir()
    (root / "file.txt").write_text("static", encoding="utf-8")
    app = app_factory()
    app.use_static("/assets", str(root))

    @app.post("/assets/file.txt")
    async def post_file(req, res):
        await res.send("route")

    result = await asgi_client(app, "POST", path="/assets/file.txt")
    assert result["status"] == 200
    assert result["body"] == b"route"


@pytest.mark.asyncio
async def test_static_rejects_backslash_parent_and_hidden_symlink_target(
    app_factory, asgi_client, tmp_path, fake_symlink
):
    root = tmp_path / "public"
    root.mkdir()
    (root / "ok.txt").write_text("ok", encoding="utf-8")
    (root / "sub").mkdir()
    (root / "sub" / "nested.txt").write_text("nested", encoding="utf-8")
    secret = tmp_path / "secret.txt"
    secret.write_text("secret", encoding="utf-8")
    hidden = root / ".hidden"
    hidden.write_text("hidden", encoding="utf-8")
    visible = root / "visible.txt"
    visible.write_text("placeholder", encoding="utf-8")
    fake_symlink[os.path.normpath(str(visible))] = str(hidden)

    app = app_factory()
    app.use_static("/assets", str(root))

    assert (await asgi_client(app, path="/assets/..\\secret.txt"))["status"] == 403
    assert (await asgi_client(app, path="/assets/sub/../ok.txt"))["status"] == 403
    for encoded_path in (
        "/assets/%2e%2e%2fsecret.txt",
        "/assets/%2e%2e%5csecret.txt",
        "/assets/%252e%252e%252fsecret.txt",
    ):
        encoded = await asgi_client(app, path=encoded_path)
        assert encoded["status"] in (403, 404)
        assert b"secret" not in encoded["body"]
    hidden_result = await asgi_client(app, path="/assets/visible.txt")
    assert hidden_result["status"] == 404
    assert b"hidden" not in hidden_result["body"]
    assert (await asgi_client(app, path="/assets/sub/nested.txt"))["status"] == 200


@pytest.mark.asyncio
async def test_send_file_head_does_not_read(
    app_factory, tmp_path, monkeypatch
):
    root = tmp_path / "allowed"
    root.mkdir()
    target = root / "file.txt"
    target.write_text("payload", encoding="utf-8")
    app = app_factory()
    app.allow_file_directory([str(root)])
    monkeypatch.setattr(
        cycles, "_read_open_file",
        lambda _handle: (_ for _ in ()).throw(AssertionError("HEAD read body")),
    )
    events = []

    async def send(event):
        events.append(event)

    res = Response(
        send, app=app, req=SimpleNamespace(method="HEAD", headers={}),
    )
    await res.sendFile(str(target))
    start = next(e for e in events if e["type"] == "http.response.start")
    assert start["status"] == 200
    assert dict(start["headers"])[b"content-length"] == b"7"
    assert b"".join(e.get("body", b"") for e in events) == b""

    rsgi = RSGIResponse(
        app=app, req=SimpleNamespace(method="HEAD", headers={}),
    )
    await rsgi.sendFile(str(target))
    assert dict(rsgi._hdr)["content-length"] == "7"
    assert rsgi._body == b""


def test_template_loader_blocks_traversal_and_symlink_escape(
    tmp_path, fake_symlink
):
    from jinja2 import TemplateNotFound

    root = tmp_path / "templates"
    (root / "sub").mkdir(parents=True)
    (root / "ok.html").write_text("ok", encoding="utf-8")
    (root / "sub" / "part.html").write_text("part", encoding="utf-8")
    (root / "page.html").write_text(
        '{% include "sub/part.html" %}', encoding="utf-8",
    )
    secret = tmp_path / "secret.html"
    secret.write_text("secret", encoding="utf-8")
    leak = root / "leak.html"
    leak.write_text("placeholder", encoding="utf-8")
    fake_symlink[os.path.normpath(str(leak))] = str(secret)

    env = templates.build_environment(str(root))
    assert env.get_template("ok.html").render() == "ok"
    assert env.get_template("page.html").render() == "part"
    for name in ("../secret.html", "..\\secret.html", str(secret), "leak.html"):
        with pytest.raises(TemplateNotFound):
            env.get_template(name)


@pytest.mark.asyncio
async def test_use_template_relative_to_app_root_and_contained_render(
    app_factory, asgi_client, tmp_path, monkeypatch
):
    project = tmp_path / "project"
    templates_dir = project / "templates"
    templates_dir.mkdir(parents=True)
    (templates_dir / "hello.html").write_text("Hello", encoding="utf-8")
    monkeypatch.chdir(project)
    app = app_factory()
    app.use_template("templates")

    @app.get("/render")
    async def render_route(req, res):
        await res.render("hello.html")

    result = await asgi_client(app, path="/render")
    assert result["status"] == 200
    assert result["body"] == b"Hello"


@pytest.mark.asyncio
async def test_upload_path_rejects_internal_parent_and_nul(tmp_path):
    from flameo.flameo import File

    dest = tmp_path / "uploads"
    dest.mkdir()
    for name in ("sub/../inside.txt", "bad\x00name.txt"):
        with pytest.raises(ValueError, match="inside the upload directory"):
            await File(file_content=b"x", filename="a.txt").upload_to(
                str(dest), name=name,
            )
    assert list(dest.iterdir()) == []
