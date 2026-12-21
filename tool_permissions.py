"""Hide tools that a Limited-access OAuth token can't use.

A user can approve an OAuth client with only some of their permissions. tokeninfo then
returns the approved ``DOMAIN:ACTION`` pairs, and tools needing anything else are left out
of ``tools/list`` so the model doesn't keep calling them and getting 403s.

This is a usability filter, not a security boundary: datawatch enforces the permissions,
and calling a hidden tool by name still goes through to it.
"""

from typing import Dict, FrozenSet, Iterable, List, Optional, Tuple, Union

import mcp.types as types

from request_credentials import current_credentials

# One permission, or a tuple of alternatives of which any one is enough.
Requirement = Union[str, Tuple[str, ...]]

_ISSUE_VIEW = ("ISSUE:VIEW",)
_ISSUE_MANAGE = ("ISSUE:MANAGE",)
_ASSET_VIEW = ("DATA_ASSET:VIEW",)
# datawatch's requireLineageBridge checks Data Asset View alongside every lineage action.
_LINEAGE_VIEW = ("LINEAGE:VIEW", "DATA_ASSET:VIEW")
_LINEAGE_MANAGE = ("LINEAGE:MANAGE", "DATA_ASSET:VIEW")
_METRICS_ON_TABLE = ("METRIC:VIEW", "DATA_ASSET:VIEW")
# Tagging also needs View on the tagged entity, whose domain depends on the call's
# arguments, so View on any taggable kind is enough to offer the tool.
_ANY_TAGGABLE_VIEW = (
    "DATA_ASSET:VIEW",
    "METRIC:VIEW",
    "SQL_RULE:VIEW",
    "JOIN_RULE:VIEW",
    "DELTA:VIEW",
    "COLLECTION:VIEW",
)

# What each tool needs: every requirement in its tuple. These mirror the checks datawatch
# makes on the endpoints the tool calls, so update them when a tool calls a new endpoint.
# An empty tuple means datawatch asks for no permission beyond workspace membership.
TOOL_PERMISSIONS: Dict[str, Tuple[Requirement, ...]] = {
    # Session and workspace
    "list_resources": (),
    "get_health_status": (),
    "get_current_user": (),
    "list_workspaces": (),
    "switch_workspace": (),
    # Issues
    "list_issues": _ISSUE_VIEW,
    "get_issue": _ISSUE_VIEW,
    "search_issues": _ISSUE_VIEW,
    "list_related_issues": _ISSUE_VIEW,
    "get_resolution_steps": _ISSUE_VIEW,
    "list_table_issues": ("ISSUE:VIEW", "DATA_ASSET:VIEW"),
    "create_incident": _ISSUE_MANAGE,
    "update_issue": _ISSUE_MANAGE,
    "delete_incident_members": _ISSUE_MANAGE,
    # Catalog
    "search_schemas": _ASSET_VIEW,
    "search_tables": _ASSET_VIEW,
    "search_columns": _ASSET_VIEW,
    "list_data_sources": _ASSET_VIEW,
    "lineage_explore_catalog": _ASSET_VIEW,
    "list_collections": ("COLLECTION:VIEW",),
    "get_dataset_health_summary": ("DATA_ASSET:VIEW", "METRIC:VIEW", "ISSUE:VIEW"),
    # AI agents
    "get_ai_agent_trust_hub": ("AI_AGENT:VIEW",),
    # Lineage
    "get_lineage_graph": _LINEAGE_VIEW,
    "get_lineage_node": _LINEAGE_VIEW,
    "search_lineage_nodes": _LINEAGE_VIEW,
    "get_upstream_root_causes": _LINEAGE_VIEW,
    "get_downstream_impact": _LINEAGE_VIEW,
    "list_lineage_node_issues": (*_LINEAGE_VIEW, "ISSUE:VIEW"),
    "list_report_upstream_issues": (*_LINEAGE_VIEW, "ISSUE:VIEW"),
    "get_issue_lineage_trace": (*_LINEAGE_VIEW, "ISSUE:VIEW"),
    "lineage_delete_node": ("LINEAGE:DELETE", "DATA_ASSET:VIEW"),
    # Agent lineage tracking. Only the commit reaches datawatch, but tracking is useless
    # without it, so the whole flow is offered or hidden together.
    "lineage_track_data_access": _LINEAGE_MANAGE,
    "lineage_get_tracking_status": _LINEAGE_MANAGE,
    "lineage_commit_agent": _LINEAGE_MANAGE,
    "lineage_clear_tracked_assets": _LINEAGE_MANAGE,
    # Creates the agent's node when it doesn't exist yet, hence Manage as well as Delete.
    "lineage_cleanup_agent_edges": (*_LINEAGE_MANAGE, "LINEAGE:DELETE"),
    # Profiling
    "get_table_profile": ("PROFILE:VIEW",),
    "get_profile_job_status": ("PROFILE:VIEW",),
    "create_profile_job": ("PROFILE:RUN",),
    # Dimensions (reads are open to everyone in the company)
    "list_dimensions": (),
    "get_dimension": (),
    "create_dimension": ("DIMENSION:MANAGE",),
    "update_dimension": ("DIMENSION:MANAGE",),
    "delete_dimension": ("DIMENSION:DELETE",),
    "get_table_dimension_coverage": _METRICS_ON_TABLE,
    "get_column_dimension_coverage": _METRICS_ON_TABLE,
    # Metrics
    "list_table_level_metrics": (),
    "list_table_metrics": _METRICS_ON_TABLE,
    "create_metric": ("METRIC:MANAGE", "DATA_ASSET:VIEW"),
    # Tags (listing them needs only workspace membership)
    "list_tags": (),
    "create_tag": ("WORKSPACE_TAG:MANAGE",),
    "update_tag": ("WORKSPACE_TAG:MANAGE",),
    "delete_tag": ("WORKSPACE_TAG:DELETE",),
    "tag_entity": ("WORKSPACE_TAG:ASSIGN", _ANY_TAGGABLE_VIEW),
    "untag_entity": ("WORKSPACE_TAG:ASSIGN", _ANY_TAGGABLE_VIEW),
    "list_entity_tags": (_ANY_TAGGABLE_VIEW,),
    # Glossary. Without Data Asset View, datawatch returns a term's links as empty.
    "list_glossary_terms": ("GLOSSARY_TERM:VIEW",),
    "create_glossary_term": ("GLOSSARY_TERM:MANAGE",),
    "update_glossary_term": ("GLOSSARY_TERM:MANAGE",),
    "delete_glossary_term": ("GLOSSARY_TERM:DELETE",),
    "link_glossary_term_to_entity": ("GLOSSARY_TERM:ASSIGN", "DATA_ASSET:VIEW"),
    "unlink_glossary_term_from_entity": ("GLOSSARY_TERM:ASSIGN", "DATA_ASSET:VIEW"),
    "get_glossary_term_links": ("GLOSSARY_TERM:VIEW", "DATA_ASSET:VIEW"),
    "get_entity_glossary_terms": ("GLOSSARY_TERM:VIEW", "DATA_ASSET:VIEW"),
    # Sensitive data scanning
    "list_data_classes": ("DATA_CLASS:VIEW",),
    "get_scan_findings": ("SCAN_JOB:VIEW",),
    "get_table_sensitivity_findings": ("SCAN_JOB:VIEW", "DATA_ASSET:VIEW"),
}

_ACTIONS_IMPLYING_VIEW = {"MANAGE", "REFRESH", "DELETE", "RUN", "BACKFILL", "ASSIGN"}


def with_implied(permissions: Iterable[str]) -> FrozenSet[str]:
    """The permissions plus whatever they imply. Mirrors datawatch's ImpliedPermissions.

    datawatch skips implied pairs that aren't valid on their domain (there is no
    DIMENSION:VIEW, say). They are harmless here because no tool asks for one.
    """
    held = set(permissions)
    for permission in list(held):
        domain, _, action = permission.partition(":")
        if domain == "GLOBAL_METRIC_TEMPLATE":
            held.add(f"METRIC_TEMPLATE:{action}")
        if action in _ACTIONS_IMPLYING_VIEW:
            held.add(f"{domain}:VIEW")
        elif action == "DOWNLOAD":
            held.add(f"{domain}:PREVIEW")
    return frozenset(held)


def permissions_from_tokeninfo(info: dict) -> Optional[List[str]]:
    """The token's approved permissions, or None for Full access.

    The field is null or absent for Full access, and absent on datawatch versions that
    predate Limited access. Anything else that isn't a list also counts as Full: showing
    too many tools costs a 403, while hiding them would break the session.
    """
    permissions = info.get("permissions")
    if not isinstance(permissions, list):
        return None
    return [p for p in permissions if isinstance(p, str)]


def is_tool_allowed(name: str, held: FrozenSet[str]) -> bool:
    """Whether ``held`` (already expanded by with_implied) covers the tool's requirements.

    A tool missing from the map is shown; a test keeps the map complete.
    """
    return all(
        requirement in held
        if isinstance(requirement, str)
        else not held.isdisjoint(requirement)
        for requirement in TOOL_PERMISSIONS.get(name, ())
    )


def install_tool_filter(mcp) -> None:
    """Filter ``tools/list`` responses by the current request's token permissions.

    This wraps the low-level handler rather than ``FastMCP.list_tools`` because that
    handler also rebuilds a tool cache shared by all requests, which must stay complete
    whichever user listed tools last.
    """
    handlers = mcp._mcp_server.request_handlers
    list_all = handlers[types.ListToolsRequest]

    async def list_permitted(req):
        response = await list_all(req)
        creds = current_credentials.get(None)
        permissions = creds.get("permissions") if creds else None
        if permissions is None:
            return response
        held = with_implied(permissions)
        result = response.root
        tools = [t for t in result.tools if is_tool_allowed(t.name, held)]
        return types.ServerResult(result.model_copy(update={"tools": tools}))

    handlers[types.ListToolsRequest] = list_permitted
