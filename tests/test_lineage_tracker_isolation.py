"""Lineage trackers must never be shared between identities over HTTP."""
import os

# server.py validates env at import time; HTTP mode needs no deployment credentials.
os.environ.setdefault("MCP_TRANSPORT", "streamable-http")
os.environ.setdefault("BIGEYE_TELEMETRY", "false")

import server  # noqa: E402
from request_credentials import current_credentials


def _tracker_for(api_key, workspace_id=1):
    token = current_credentials.set(
        {"api_key": api_key, "workspace_id": workspace_id, "url": "https://app.bigeye.com"}
    )
    try:
        return server.get_lineage_tracker()
    finally:
        current_credentials.reset(token)


def test_distinct_identities_get_distinct_trackers():
    a = _tracker_for("key-a")
    b = _tracker_for("key-b")
    assert a is not b
    a.track_asset_access(["DB.SCHEMA.ORDERS"])
    assert a.get_tracked_assets()["total_tables"] == 1
    assert b.get_tracked_assets()["total_tables"] == 0


def test_same_identity_reuses_tracker():
    assert _tracker_for("key-a") is _tracker_for("key-a")


def test_no_workspace_returns_none():
    assert _tracker_for("key-c", workspace_id=None) is None


def test_eviction_never_drops_trackers_with_pending_assets(monkeypatch):
    monkeypatch.setattr(server, "_MAX_REQUEST_TRACKERS", 3)
    server._request_lineage_trackers.clear()
    pending = _tracker_for("key-pending")
    pending.track_asset_access(["DB.SCHEMA.ORDERS"])
    for i in range(6):
        _tracker_for(f"key-idle-{i}")
    assert _tracker_for("key-pending") is pending
    assert pending.get_tracked_assets()["total_tables"] == 1
    assert len(server._request_lineage_trackers) <= 3


def test_full_cache_of_pending_trackers_is_bounded_and_keeps_state(monkeypatch):
    monkeypatch.setattr(server, "_MAX_REQUEST_TRACKERS", 2)
    server._request_lineage_trackers.clear()
    a = _tracker_for("key-a")
    a.track_asset_access(["DB.S.A"])
    b = _tracker_for("key-b")
    b.track_asset_access(["DB.S.B"])
    # Cache is full of pending state: a new identity is rejected, nothing is evicted.
    assert _tracker_for("key-c") is None
    assert len(server._request_lineage_trackers) == 2
    assert _tracker_for("key-a") is a and a.get_tracked_assets()["total_tables"] == 1
    assert _tracker_for("key-b") is b and b.get_tracked_assets()["total_tables"] == 1


def test_new_tracker_is_not_evicted_when_cache_is_full(monkeypatch):
    monkeypatch.setattr(server, "_MAX_REQUEST_TRACKERS", 2)
    server._request_lineage_trackers.clear()
    a = _tracker_for("key-a")
    a.track_asset_access(["DB.S.A"])
    _tracker_for("key-idle")  # idle, evictable
    new = _tracker_for("key-new")
    assert new is not None
    new.track_asset_access(["DB.S.N"])
    # The next request for the same identity must see the same tracker and state.
    assert _tracker_for("key-new") is new
    assert new.get_tracked_assets()["total_tables"] == 1
    assert _tracker_for("key-a") is a


# --- OAuth: key on the stable user id, not the (rotating) bearer token ---------------

def _oauth_tracker(user_id, token, workspace_id=1, url="https://app.bigeye.com"):
    creds = {
        "api_key": token,
        "workspace_id": workspace_id,
        "url": url,
        "auth_scheme": "bearer",
    }
    if user_id is not None:
        creds["user_id"] = user_id
    ctx = current_credentials.set(creds)
    try:
        return server.get_lineage_tracker()
    finally:
        current_credentials.reset(ctx)


def test_same_oauth_user_with_rotated_token_keeps_same_tracker():
    server._request_lineage_trackers.clear()
    first = _oauth_tracker("user-1", "access-token-1")
    first.track_asset_access(["DB.S.ORDERS"])
    refreshed = _oauth_tracker("user-1", "access-token-2")
    assert refreshed is first
    assert refreshed.get_tracked_assets()["total_tables"] == 1


def test_different_oauth_users_get_different_trackers():
    server._request_lineage_trackers.clear()
    a = _oauth_tracker("user-1", "tok")
    b = _oauth_tracker("user-2", "tok")  # even an identical token string must not merge users
    assert a is not b


def test_oauth_tracker_is_scoped_to_instance_and_workspace():
    server._request_lineage_trackers.clear()
    base = _oauth_tracker("user-1", "t")
    assert _oauth_tracker("user-1", "t", workspace_id=2) is not base
    assert _oauth_tracker("user-1", "t", url="https://staging.bigeye.com") is not base


def test_oauth_without_user_id_falls_back_to_credential_key():
    server._request_lineage_trackers.clear()
    a = _oauth_tracker(None, "tok-a")
    assert _oauth_tracker(None, "tok-a") is a
    assert _oauth_tracker(None, "tok-b") is not a


def test_oauth_and_apikey_requests_never_share_a_tracker():
    server._request_lineage_trackers.clear()
    assert _oauth_tracker("same", "same") is not _tracker_for("same")


def test_middleware_puts_tokeninfo_sub_in_request_credentials():
    from starlette.applications import Starlette
    from starlette.responses import JSONResponse
    from starlette.routing import Route
    from starlette.testclient import TestClient

    from oauth_resource import OAuthResourceMiddleware

    base = "https://mcpgateway.bigeye.com"

    async def echo(request):
        return JSONResponse({"creds": current_credentials.get(None)})

    def client(info):
        async def fetcher(_base, _token):
            return info

        app = Starlette(routes=[Route("/mcp", echo, methods=["POST"])])
        app.add_middleware(
            OAuthResourceMiddleware,
            instances={"app": "https://app.bigeye.com"},
            base_url=base,
            fetcher=fetcher,
        )
        return TestClient(app, follow_redirects=False)

    info = {"active": True, "resource": f"{base}/mcp/app", "scope": "bigeye:mcp", "sub": "42"}
    r = client(info).post("/mcp/app", headers={"Authorization": "Bearer " + "t" * 43})
    assert r.json()["creds"]["user_id"] == "42"

    del info["sub"]
    r = client(info).post("/mcp/app", headers={"Authorization": "Bearer " + "t" * 43})
    assert "user_id" not in r.json()["creds"]


def test_oauth_without_user_id_never_shares_with_an_equal_apikey():
    """The no-`sub` fallback must use the oauth namespace, not the apikey one."""
    server._request_lineage_trackers.clear()
    apikey_tracker = _tracker_for("same-string")
    apikey_tracker.track_asset_access(["DB.S.ORDERS"])
    bearer_tracker = _oauth_tracker(None, "same-string")
    assert bearer_tracker is not apikey_tracker
    assert bearer_tracker.get_tracked_assets()["total_tables"] == 0
    # and neither side evicts or merges the other
    assert _tracker_for("same-string") is apikey_tracker
    assert _oauth_tracker(None, "same-string") is bearer_tracker


def test_user_id_identity_never_collides_with_a_tokenless_fallback():
    """A user with sub="1" in workspace 1 vs a no-sub bearer token whose value is "1":
    the two key forms put different fields in the same positions, so they need
    separate namespaces."""
    server._request_lineage_trackers.clear()
    by_user = _oauth_tracker("1", "irrelevant", workspace_id=1)
    by_token = _oauth_tracker(None, "1", workspace_id=1)
    assert by_user is not by_token
    by_user.track_asset_access(["DB.S.ORDERS"])
    assert by_token.get_tracked_assets()["total_tables"] == 0
