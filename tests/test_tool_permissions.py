"""Hiding tools a Limited-access OAuth token can't use."""
import re

import mcp.types as types
import pytest
from starlette.testclient import TestClient

import server
from oauth_resource import OAuthResourceMiddleware
from request_credentials import current_credentials
from tool_permissions import (
    TOOL_PERMISSIONS,
    is_tool_allowed,
    permissions_from_tokeninfo,
    with_implied,
)

BASE = "https://mcpgateway.bigeye.com"
ALL_TOOLS = set(TOOL_PERMISSIONS)
OPEN_TOOLS = {name for name, needs in TOOL_PERMISSIONS.items() if not needs}
MISSING = object()


@pytest.fixture(scope="module")
def list_tools_over_http():
    """List tools through the real middleware and MCP app, one token per tokeninfo."""
    tokens = {}

    async def fetcher(base, token):
        info = {"active": True, "resource": f"{BASE}/mcp/app", "scope": "bigeye:mcp"}
        if tokens[token] is not MISSING:
            info["permissions"] = tokens[token]
        return info

    app = OAuthResourceMiddleware(
        server.mcp.streamable_http_app(),
        instances={"app": "https://app.bigeye.com"},
        base_url=BASE,
        fetcher=fetcher,
    )

    with TestClient(app, base_url="http://localhost:8080") as client:

        def list_tools(permissions):
            token = f"{len(tokens):043d}"
            tokens[token] = permissions
            r = client.post(
                "/mcp/app",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json, text/event-stream",
                },
                json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
            )
            assert r.status_code == 200, r.text
            return set(re.findall(r'"name":"(\w+)","description"', r.text))

        yield list_tools


async def _call_list_handler():
    handler = server.mcp._mcp_server.request_handlers[types.ListToolsRequest]
    return {t.name for t in (await handler(None)).root.tools}


@pytest.mark.asyncio
async def test_every_tool_is_mapped():
    """Add new tools to TOOL_PERMISSIONS, and drop removed ones."""
    assert {t.name for t in await server.mcp.list_tools()} == ALL_TOOLS


def test_permission_keys_are_well_formed():
    for name, needs in TOOL_PERMISSIONS.items():
        assert isinstance(needs, tuple), name  # a bare string would be read letter by letter
        for need in needs:
            for key in (need,) if isinstance(need, str) else need:
                assert re.fullmatch(r"[A-Z_]+:(VIEW|MANAGE|DELETE|RUN|ASSIGN)", key), (name, key)


@pytest.mark.parametrize("permissions", [None, MISSING], ids=["null", "missing field"])
def test_full_access_lists_every_tool(list_tools_over_http, permissions):
    assert list_tools_over_http(permissions) == ALL_TOOLS


def test_limited_access_lists_only_covered_tools(list_tools_over_http):
    issue_reads = {"list_issues", "get_issue", "search_issues", "list_related_issues",
                   "get_resolution_steps"}
    issue_writes = {"create_incident", "update_issue", "delete_incident_members"}

    assert list_tools_over_http(["ISSUE:VIEW"]) == OPEN_TOOLS | issue_reads
    # Manage implies View.
    assert list_tools_over_http(["ISSUE:MANAGE"]) == OPEN_TOOLS | issue_reads | issue_writes
    assert list_tools_over_http([]) == OPEN_TOOLS


def test_tool_spanning_areas_needs_all_of_them():
    def allowed(name, *permissions):
        return is_tool_allowed(name, with_implied(permissions))

    assert not allowed("get_issue_lineage_trace", "ISSUE:VIEW", "LINEAGE:VIEW")
    assert allowed("get_issue_lineage_trace", "ISSUE:VIEW", "LINEAGE:VIEW", "DATA_ASSET:VIEW")
    # Tagging needs Assign plus View on any one taggable kind.
    assert not allowed("tag_entity", "WORKSPACE_TAG:ASSIGN")
    assert not allowed("tag_entity", "METRIC:VIEW")
    assert allowed("tag_entity", "WORKSPACE_TAG:ASSIGN", "METRIC:VIEW")


def test_implied_permissions_match_datawatch():
    for action in ("MANAGE", "REFRESH", "DELETE", "RUN", "BACKFILL", "ASSIGN"):
        assert with_implied([f"METRIC:{action}"]) == {f"METRIC:{action}", "METRIC:VIEW"}
    assert with_implied(["AI_AGENT:INGEST"]) == {"AI_AGENT:INGEST"}
    assert with_implied(["SQL_RULE:DOWNLOAD"]) == {"SQL_RULE:DOWNLOAD", "SQL_RULE:PREVIEW"}
    assert "METRIC_TEMPLATE:DELETE" in with_implied(["GLOBAL_METRIC_TEMPLATE:DELETE"])
    assert with_implied(["METRIC:VIEW"]) == {"METRIC:VIEW"}


def test_permissions_from_tokeninfo_tolerates_junk():
    assert permissions_from_tokeninfo({"permissions": "ISSUE:VIEW"}) is None
    assert permissions_from_tokeninfo({"permissions": ["ISSUE:VIEW", 3, None]}) == ["ISSUE:VIEW"]


@pytest.mark.asyncio
async def test_api_key_and_stdio_requests_list_every_tool():
    assert await _call_list_handler() == ALL_TOOLS  # stdio: no request credentials
    token = current_credentials.set({"api_key": "k", "workspace_id": 1, "url": None})
    try:
        assert await _call_list_handler() == ALL_TOOLS
    finally:
        current_credentials.reset(token)


@pytest.mark.asyncio
async def test_limited_listing_leaves_the_shared_tool_cache_complete():
    token = current_credentials.set({"api_key": "t", "workspace_id": 1, "url": None,
                                     "auth_scheme": "bearer", "permissions": []})
    try:
        assert await _call_list_handler() == OPEN_TOOLS
    finally:
        current_credentials.reset(token)
    assert set(server.mcp._mcp_server._tool_cache) == ALL_TOOLS
