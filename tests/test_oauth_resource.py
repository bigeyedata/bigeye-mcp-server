"""OAuth resource-server middleware: routing, challenges, tokeninfo validation."""
import pytest
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

from oauth_resource import (
    OAuthResourceMiddleware,
    TokenInfoCache,
    TokenInfoUnavailable,
)
from request_credentials import current_credentials

BASE = "https://mcpgateway.bigeye.com"
RES = f"{BASE}/mcp/app"
META = f"{BASE}/.well-known/oauth-protected-resource/mcp/app"


async def echo(request):
    creds = current_credentials.get(None)
    return JSONResponse({"path": request.url.path, "creds": creds})


def make_client(fetcher, cache=None):
    app = Starlette(routes=[Route("/mcp", echo, methods=["GET", "POST"])])
    app.add_middleware(
        OAuthResourceMiddleware,
        instances={"app": "https://app.bigeye.com"},
        base_url=BASE,
        fetcher=fetcher,
        cache=cache,
    )
    return TestClient(app, follow_redirects=False)


def good(info=None):
    calls = []

    async def fetcher(base, token):
        calls.append((base, token))
        return info or {"active": True, "resource": RES, "scope": "bigeye:mcp"}

    fetcher.calls = calls
    return fetcher


def test_no_token_401_with_challenge():
    r = make_client(good()).post("/mcp/app")
    assert r.status_code == 401
    h = r.headers["www-authenticate"]
    assert h == f'Bearer scope="bigeye:mcp offline_access", resource_metadata="{META}"'


def test_metadata_document():
    r = make_client(good()).get("/.well-known/oauth-protected-resource/mcp/app")
    assert r.status_code == 200
    assert r.json() == {
        "resource": RES,
        "authorization_servers": ["https://app.bigeye.com"],
        "scopes_supported": ["bigeye:mcp"],  # offline_access is never advertised
        "bearer_methods_supported": ["header"],
    }


def test_unknown_instance_404():
    c = make_client(good())
    assert c.post("/mcp/nope", headers={"Authorization": "Bearer t"}).status_code == 404
    assert c.get("/.well-known/oauth-protected-resource/mcp/nope").status_code == 404


def test_valid_token_rewrites_path_and_sets_bearer_creds():
    f = good()
    r = make_client(f).post("/mcp/app", headers={"Authorization": "Bearer tok"})
    assert r.status_code == 200
    body = r.json()
    assert body["path"] == "/mcp"
    assert body["creds"]["api_key"] == "tok"
    assert body["creds"]["auth_scheme"] == "bearer"
    assert body["creds"]["url"] == "https://app.bigeye.com"
    assert f.calls == [("https://app.bigeye.com", "tok")]


def test_trailing_slash_also_routes_without_redirect():
    r = make_client(good()).post("/mcp/app/", headers={"Authorization": "Bearer tok"})
    assert r.status_code == 200 and r.json()["path"] == "/mcp"


def test_inactive_wrong_audience_and_rejected_tokens_401():
    for info in (
        {"active": False, "resource": RES, "scope": "bigeye:mcp"},
        {"active": True, "resource": f"{BASE}/mcp/staging", "scope": "bigeye:mcp"},
    ):
        r = make_client(good(info)).post("/mcp/app", headers={"Authorization": "Bearer t"})
        assert r.status_code == 401
        assert 'error="invalid_token"' in r.headers["www-authenticate"]

    async def rejects(base, token):
        return None

    r = make_client(rejects).post("/mcp/app", headers={"Authorization": "Bearer t"})
    assert r.status_code == 401


def test_missing_scope_is_403_insufficient_scope():
    f = good({"active": True, "resource": RES, "scope": "other"})
    r = make_client(f).post("/mcp/app", headers={"Authorization": "Bearer t"})
    assert r.status_code == 403
    h = r.headers["www-authenticate"]
    assert 'error="insufficient_scope"' in h and 'scope="bigeye:mcp offline_access"' in h
    assert f"resource_metadata=\"{META}\"" in h


def test_tokeninfo_outage_is_503_not_401():
    async def down(base, token):
        raise TokenInfoUnavailable()

    r = make_client(down).post("/mcp/app", headers={"Authorization": "Bearer t"})
    assert r.status_code == 503
    assert "www-authenticate" not in r.headers


def test_result_cached_and_token_not_stored():
    f = good()
    cache = TokenInfoCache()
    c = make_client(f, cache)
    for _ in range(3):
        assert c.post("/mcp/app", headers={"Authorization": "Bearer secret"}).status_code == 200
    assert len(f.calls) == 1
    assert "secret" not in repr(cache._items)


def test_token_in_query_string_ignored():
    r = make_client(good()).post("/mcp/app?access_token=tok")
    assert r.status_code == 401


def test_other_paths_pass_through_untouched():
    r = make_client(good()).post("/mcp", headers={"Authorization": "apikey k"})
    assert r.status_code == 200 and r.json()["creds"] is None


@pytest.mark.asyncio
async def test_api_client_scheme_header(monkeypatch):
    import bigeye_api

    seen = {}

    class FakeResp:
        status_code = 200
        text = "{}"
        def json(self): return {}
        def raise_for_status(self): pass

    class FakeClient:
        def __init__(self, *a, **k): pass
        async def __aenter__(self): return self
        async def __aexit__(self, *a): pass
        async def get(self, url, headers=None, params=None):
            seen["auth"] = headers["Authorization"]
            return FakeResp()

    monkeypatch.setattr(bigeye_api.httpx, "AsyncClient", FakeClient)
    for scheme, expect in (("apikey", "apikey k"), ("bearer", "Bearer k")):
        c = bigeye_api.BigeyeAPIClient("https://x", "k", 1, auth_scheme=scheme)
        await c.make_request("/p")
        assert seen["auth"] == expect


def test_bad_instances_env_falls_back(monkeypatch):
    from oauth_resource import load_instances

    for bad in (
        "not json", "[1,2]", '{"a": "ftp://x"}', "{}",
        '{"a": "http://app.bigeye.com"}',            # plaintext to a non-loopback host
        '{"a": "http://localhost.evil.com"}',        # lookalike host
        '{"a": "https://user:pw@app.bigeye.com"}',   # credentials in the URL
        '{"a": "https://app.bigeye.com?x=1"}',       # query
        '{"a": "https://app.bigeye.com#frag"}',      # fragment
        '{"a": "https://app.bigeye.com/prefix"}',    # path would mis-target tokeninfo
        '{"a": "https://app.bigeye.com:notaport"}',  # invalid port
        '{"a": "https://app.bigeye.com:99999"}',     # out-of-range port
        '{"app": "https://app.bigeye.com", "b": "http://10.0.0.5"}',  # one bad entry rejects the map
    ):
        monkeypatch.setenv("BIGEYE_INSTANCES", bad)
        assert load_instances() == {"app": "https://app.bigeye.com"}
    monkeypatch.setenv("BIGEYE_INSTANCES", '{"x": "https://x.example.com/"}')
    assert load_instances() == {"x": "https://x.example.com"}
    # Plain http is fine for loopback, for local development.
    monkeypatch.setenv("BIGEYE_INSTANCES", '{"a": "http://localhost:8080", "b": "http://127.0.0.1:9", "c": "http://[::1]:9", "d": "https://x.example.com:8443"}')
    assert set(load_instances()) == {"a", "b", "c", "d"}
