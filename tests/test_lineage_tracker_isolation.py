"""Lineage trackers must never be shared between identities over HTTP."""
import server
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
