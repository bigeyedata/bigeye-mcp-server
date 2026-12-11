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


# ---- workspace resolution ----
from oauth_resource import resolve_default_workspace, workspaces_from_tokeninfo

WS2 = [{"id": 1, "name": "One"}, {"id": 2, "name": "Two"}]


def test_resolve_default_workspace_rules():
    assert resolve_default_workspace(WS2, 2) == 2          # stored default
    assert resolve_default_workspace(WS2, 99) is None       # stale default, several workspaces
    assert resolve_default_workspace(WS2, None) is None
    assert resolve_default_workspace(WS2[:1], None) == 1    # single workspace shortcut
    assert resolve_default_workspace(WS2[:1], 99) == 1      # stale default, falls to single
    assert resolve_default_workspace([], 5) is None


def test_workspaces_from_tokeninfo_tolerates_junk():
    info = {"workspaces": [{"id": "3", "name": "C"}, {"name": "no id"}, "x"]}
    assert workspaces_from_tokeninfo(info) == [{"id": 3, "name": "C"}]


def _ws_client(pref, workspaces):
    async def fetcher(base, token):
        return {"active": True, "resource": RES, "scope": "bigeye:mcp", "workspaces": workspaces}

    async def default(base, token):
        return pref

    app = Starlette(routes=[Route("/mcp", echo, methods=["POST"])])
    app.add_middleware(
        OAuthResourceMiddleware,
        instances={"app": "https://app.bigeye.com"},
        base_url=BASE,
        fetcher=fetcher,
        default_fetcher=default,
    )
    return TestClient(app)


def test_middleware_sets_stored_default_and_workspaces():
    r = _ws_client(2, WS2).post("/mcp/app", headers={"Authorization": "Bearer t"})
    assert r.json()["creds"]["workspace_id"] == 2
    assert r.json()["creds"]["workspaces"] == WS2


def test_middleware_no_default_with_multiple_workspaces():
    r = _ws_client(None, WS2).post("/mcp/app", headers={"Authorization": "Bearer t"})
    assert r.json()["creds"]["workspace_id"] is None


def test_client_message_lists_workspaces_for_bearer():
    import bigeye_api

    c = bigeye_api.BigeyeAPIClient("https://x", "k", None, per_request=True,
                                   auth_scheme="bearer", workspaces=WS2)
    with pytest.raises(ValueError) as e:
        c._resolve_workspace_id()
    msg = str(e.value)
    assert "1: One" in msg and "2: Two" in msg and "switch_workspace" in msg


def test_explicit_workspace_wins_and_selects_header():
    import bigeye_api

    c = bigeye_api.BigeyeAPIClient("https://x", "k", 1, per_request=True,
                                   auth_scheme="bearer", workspaces=WS2)
    assert c._resolve_workspace_id(2) == 2
    assert c.workspace_id == 2


@pytest.mark.asyncio
async def test_every_workspace_tool_accepts_workspace_id_and_override_reaches_client():
    import server

    tools = {t.name: t for t in await server.mcp.list_tools()}
    assert "workspace_id" in tools["list_issues"].inputSchema["properties"]
    assert "workspace_id" in tools["get_issue"].inputSchema["properties"]
    assert "workspace_id" not in tools["list_workspaces"].inputSchema["properties"]
    assert "workspace_id" not in tools["get_current_user"].inputSchema["properties"]

    seen = {}

    async def fake_fetch(self, **kw):
        seen["ws"] = self.workspace_id
        return {"issues": []}

    import bigeye_api
    orig = bigeye_api.BigeyeAPIClient.fetch_issues
    bigeye_api.BigeyeAPIClient.fetch_issues = fake_fetch
    token = current_credentials.set({"api_key": "t", "workspace_id": 1, "url": "https://x",
                                     "auth_scheme": "bearer", "workspaces": WS2})
    try:
        await server.mcp.call_tool("list_issues", {"workspace_id": 2})
        assert seen["ws"] == 2
        await server.mcp.call_tool("list_issues", {})
        assert seen["ws"] == 1
    finally:
        current_credentials.reset(token)
        bigeye_api.BigeyeAPIClient.fetch_issues = orig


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
    monkeypatch.setenv("BIGEYE_INSTANCES", '{"a": "http://localhost:8080", "b": "http://127.0.0.1:9", "c": "http://[::1]:9"}')
    assert set(load_instances()) == {"a", "b", "c"}


@pytest.mark.asyncio
async def test_stateful_lineage_tools_do_not_offer_workspace_id():
    import server

    tools = {t.name: t for t in await server.mcp.list_tools()}
    for name in ("lineage_track_data_access", "lineage_get_tracking_status",
                 "lineage_commit_agent", "lineage_clear_tracked_assets",
                 "lineage_cleanup_agent_edges"):
        assert "workspace_id" not in tools[name].inputSchema["properties"], name
    # Client-only lineage tools can still target a workspace.
    assert "workspace_id" in tools["lineage_explore_catalog"].inputSchema["properties"]


def test_bare_mcp_tool_form_behaves_like_the_sdk():
    """Our wrapper must not change how FastMCP treats the bare ``@mcp.tool`` form."""
    import server

    async def native_probe(x: int) -> int:
        return x

    async def wrapped_probe(x: int) -> int:
        return x

    try:
        server._register_tool(native_probe)
        native_rejects = False
    except TypeError:
        native_rejects = True  # mcp 1.x: "Did you forget to call it? Use @tool()"

    if native_rejects:
        with pytest.raises(TypeError):
            server.mcp.tool(wrapped_probe)
    else:
        server.mcp.tool(wrapped_probe)
        tool = server.mcp._tool_manager.get_tool("wrapped_probe")
        assert "workspace_id" in tool.parameters["properties"]
        server.mcp._tool_manager._tools.pop("wrapped_probe", None)
    server.mcp._tool_manager._tools.pop("native_probe", None)


@pytest.mark.asyncio
async def test_nested_tool_call_keeps_the_outer_workspace_override():
    import server, bigeye_api

    seen = {}

    async def fake_fetch(self, **kw):
        seen["ws"] = self.workspace_id
        return {"issues": []}

    orig = bigeye_api.BigeyeAPIClient.fetch_issues
    bigeye_api.BigeyeAPIClient.fetch_issues = fake_fetch
    token = current_credentials.set({"api_key": "t", "workspace_id": 1, "url": "https://x",
                                     "auth_scheme": "bearer", "workspaces": WS2})
    try:
        async def outer_tool():
            # An outer tool calling a wrapped tool directly, with no workspace argument.
            return await server.list_issues()

        wrapped = server._with_workspace_param(outer_tool)
        await wrapped(workspace_id=2)
        assert seen["ws"] == 2          # outer override preserved through the nested call
        await server.mcp.call_tool("list_issues", {})
        assert seen["ws"] == 1          # and it does not leak into the next request
    finally:
        current_credentials.reset(token)
        bigeye_api.BigeyeAPIClient.fetch_issues = orig


@pytest.mark.asyncio
async def test_list_workspaces_propagates_api_key_auth_errors(monkeypatch):
    import server, bigeye_api

    async def failing(self):
        return {"error": True, "status_code": 503, "message": ""}

    monkeypatch.setattr(bigeye_api.BigeyeAPIClient, "fetch_current_user", failing)
    token = current_credentials.set({"api_key": "k", "workspace_id": 1, "url": "https://x"})
    try:
        result = await server.list_workspaces()
        assert result.get("error") is True
        assert "workspaces" not in result
    finally:
        current_credentials.reset(token)


@pytest.mark.asyncio
async def test_oauth_user_without_default_gets_workspace_message_for_every_wrapped_tool(monkeypatch):
    """Tools whose client methods never resolve a workspace must not send a headerless request."""
    import server, bigeye_api

    calls = []

    async def spy(self, *a, **k):
        calls.append(a)
        return {}

    monkeypatch.setattr(bigeye_api.BigeyeAPIClient, "make_request", spy)
    token = current_credentials.set({"api_key": "t", "workspace_id": None, "url": "https://x",
                                     "auth_scheme": "bearer", "workspaces": WS2})
    try:
        for name, args in (("list_dimensions", {}), ("get_lineage_graph", {"node_id": 1}),
                           ("list_issues", {})):
            out = await server.mcp.call_tool(name, args)
            assert "No workspace selected" in str(out) and "2: Two" in str(out), name
        assert calls == []
        # An explicit workspace_id still goes through.
        await server.mcp.call_tool("list_dimensions", {"workspace_id": 2})
        assert calls
    finally:
        current_credentials.reset(token)
