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
