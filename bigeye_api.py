"""
Bigeye API Client

This module provides functions to interact with the Bigeye API.
"""

import httpx
import os
import sys
from typing import Dict, Any, Optional, List

from telemetry import SERVER_VERSION, trace_propagation_headers

DEBUG = os.environ.get("BIGEYE_DEBUG", "").lower() in ("true", "1", "yes")

def no_workspace_message(workspaces: Optional[List[Dict[str, Any]]]) -> str:
    """Tell the model how to pick a workspace when an OAuth user has none selected."""
    listing = "; ".join(f"{w['id']}: {w['name']}" for w in workspaces or [])
    return (
        "No workspace selected. Your workspaces: "
        + (listing or "none")
        + ". Ask the user which one to use, then pass workspace_id to the tool "
        "or call switch_workspace to set a default."
    )


class BigeyeAPIClient:
    """Client for interacting with the Bigeye API."""
    
    def __init__(self, api_url: str = "https://staging.bigeye.com", api_key: Optional[str] = None, workspace_id: Optional[int] = None, per_request: bool = False, auth_scheme: str = "apikey", workspaces: Optional[List[Dict[str, Any]]] = None):
        """Initialize the Bigeye API client.

        Args:
            api_url: The URL of the Bigeye API
            api_key: The API key for authentication
            workspace_id: The workspace ID to use for API requests
            per_request: True when the client was built from per-request HTTP
                credentials (headers); False for the env-configured global client.
                Only affects the error message when no workspace ID is available.
        """
        self.api_url = api_url
        self.api_key = api_key
        self.workspace_id = workspace_id
        self.per_request = per_request
        # "apikey" for Bigeye PATs, "bearer" for OAuth access tokens
        self.auth_scheme = auth_scheme
        self.workspaces = workspaces or []

    def _resolve_workspace_id(self, workspace_id: Optional[int] = None) -> int:
        """Resolve the workspace ID for a request: an explicit argument wins,
        otherwise fall back to the client's workspace (per-request header or env).
        Raises a transport-specific error if neither is set."""
        ws = workspace_id if workspace_id is not None else self.workspace_id
        if not ws and self.auth_scheme == "bearer":
            raise ValueError(no_workspace_message(self.workspaces))
        if not ws:
            hint = (
                "Send a valid integer in the x-bigeye-workspace-id request header."
                if self.per_request
                else "Set the BIGEYE_WORKSPACE_ID environment variable."
            )
            raise ValueError(f"Workspace ID not configured. {hint}")
        # An explicit per-call workspace also selects the x-bigeye-workspace-id header.
        # Safe to mutate: per-request clients are built fresh for every request.
        if self.per_request and workspace_id is not None:
            self.workspace_id = int(ws)
        return int(ws)

    async def make_request(
        self, 
        path: str, 
        method: str = "GET", 
        params: Optional[Dict[str, Any]] = None,
        json_data: Optional[Dict[str, Any]] = None,
        timeout: float = 120.0
    ) -> Dict[str, Any]:
        """Make a request to the Bigeye API.
        
        Args:
            path: The API endpoint path
            method: The HTTP method (GET, POST, etc.)
            params: Query parameters
            json_data: JSON data for POST requests
            timeout: Request timeout in seconds (default: 60 seconds)
            
        Returns:
            The API response as a dictionary
        """
        url = f"{self.api_url}{path}"
        
        headers = {}
        if self.api_key:
            # PATs use the "apikey" scheme; only OAuth access tokens use Bearer
            scheme = "Bearer" if self.auth_scheme == "bearer" else "apikey"
            headers["Authorization"] = f"{scheme} {self.api_key}"
        
        # Add workspace_id as a header if configured
        if self.workspace_id:
            headers["x-bigeye-workspace-id"] = str(self.workspace_id)

        # Identify MCP-originated traffic via the User-Agent so it shows up in the
        # Bigeye backend's existing access logs with no server-side changes. Always
        # sent (not gated by telemetry) -- it's origin identification, no analytics.
        headers["User-Agent"] = f"bigeye-mcp-server/{SERVER_VERSION}"

        # Propagate the current tool call's Datadog trace context so this request
        # joins the backend's APM trace (backend already runs ddtrace). Returns {}
        # outside an instrumented tool call or when telemetry is disabled.
        headers.update(trace_propagation_headers())

        # Verbose logging for ALL requests
        print(f"\n[BIGEYE API VERBOSE] === REQUEST DETAILS ===", file=sys.stderr)
        print(f"[BIGEYE API VERBOSE] Method: {method}", file=sys.stderr)
        print(f"[BIGEYE API VERBOSE] URL: {url}", file=sys.stderr)
        print(f"[BIGEYE API VERBOSE] Headers: { {k: v for k, v in headers.items() if k.lower() != 'authorization'} }", file=sys.stderr)
        print(f"[BIGEYE API VERBOSE] Query params: {params}", file=sys.stderr)
        if DEBUG:
            print(f"[BIGEYE API VERBOSE] JSON body: {json_data}", file=sys.stderr)
        
        # If we have params, construct the full URL with query string
        if params:
            from urllib.parse import urlencode
            query_string = urlencode(params)
            full_url = f"{url}?{query_string}"
            print(f"[BIGEYE API VERBOSE] Full URL with params: {full_url}", file=sys.stderr)
        
        # Create httpx client with timeout
        async with httpx.AsyncClient(timeout=timeout) as client:
            try:
                if method == "GET":
                    response = await client.get(url, headers=headers, params=params)
                elif method == "POST":
                    # For search endpoint, add extra debugging
                    if "/api/v1/search" in url:
                        print(f"[BIGEYE API VERBOSE] SEARCH ENDPOINT DETECTED", file=sys.stderr)
                        import json as json_module
                        if json_data:
                            json_str = json_module.dumps(json_data, indent=2)
                            print(f"[BIGEYE API VERBOSE] JSON being sent:\n{json_str}", file=sys.stderr)
                        if params:
                            print(f"[BIGEYE API VERBOSE] Query params being sent: {params}", file=sys.stderr)
                    
                    response = await client.post(url, headers=headers, params=params, json=json_data)
                elif method == "PUT":
                    response = await client.put(url, headers=headers, json=json_data or params)
                elif method == "DELETE":
                    # httpx's .delete() has no json= parameter, so a DELETE with a body
                    # (e.g. unlink_glossary_term_entities) must go through .request().
                    response = await client.request(
                        "DELETE", url, headers=headers, params=params, json=json_data
                    )
                else:
                    raise ValueError(f"Unsupported method: {method}")
                
                print(f"[BIGEYE API VERBOSE] Response status: {response.status_code}", file=sys.stderr)
                
                # Always log the raw response text for debugging
                raw_response = response.text
                if DEBUG:
                    print(f"[BIGEYE API VERBOSE] Raw response body: {raw_response[:1000]}..." if len(raw_response) > 1000 else f"[BIGEYE API VERBOSE] Raw response body: {raw_response}", file=sys.stderr)
                
                try:
                    if response.status_code >= 400:
                        print(f"[BIGEYE API VERBOSE] ERROR RESPONSE DETECTED", file=sys.stderr)
                        error_response = {
                            "error": True,
                            "status_code": response.status_code,
                            "message": response.text
                        }
                        if DEBUG:
                            print(f"[BIGEYE API VERBOSE] Returning error: {error_response}", file=sys.stderr)
                        return error_response
                    
                    result = response.json()
                    # Print first few items of response for debugging
                    if DEBUG:
                        print(f"[BIGEYE API DEBUG] Response preview: {str(result)[:200]}...", file=sys.stderr)
                    return result
                except Exception as e:
                    # Return text if not JSON
                    print(f"[BIGEYE API DEBUG] Exception parsing response: {str(e)}", file=sys.stderr)
                    return {
                        "raw_response": response.text,
                        "status_code": response.status_code
                    }
            except httpx.TimeoutException:
                print(f"[BIGEYE API DEBUG] Request timed out after {timeout} seconds", file=sys.stderr)
                return {
                    "error": True,
                    "message": f"Request timed out after {timeout} seconds"
                }
            except Exception as e:
                print(f"[BIGEYE API DEBUG] Request exception: {str(e)}", file=sys.stderr)
                return {
                    "error": True,
                    "message": f"Request failed: {str(e)}"
                }
    
    async def check_health(self) -> Dict[str, Any]:
        """Check the health of the Bigeye API."""
        try:
            result = await self.make_request("/health")
            return {
                "status": "healthy" if result.get("raw_response") == "OK" else "unhealthy",
                "response": result
            }
        except Exception as e:
            return {
                "status": "error",
                "message": str(e)
            }

    async def fetch_related_issues(
        self,
        starting_issue_id: int
    ) -> Dict[str, Any]:
        """Fetch related issues for an issue. This will include upstream and downstream issues.

        Args:
            starting_issue_id: The issues for which to get the related issues

        Returns:
            Dictionary containing the related issues
        """
        print(f"[BIGEYE API DEBUG] Fetching related issues for issue {starting_issue_id}", file=sys.stderr)

        return await self.make_request(
            f"/api/v1/issues/{starting_issue_id}/suggested-merge",
            method="GET"
        )
            
    async def fetch_current_user(self) -> Dict[str, Any]:
        """Fetch the currently authenticated user from the /auth endpoint.

        Returns the UserAuth payload, which includes the integer user ``id``,
        ``email``, ``name``, ``companyId``, and the list of accessible workspaces.
        Use the returned ``id`` to filter issues by assignee via fetch_issues().

        Returns:
            Dictionary containing the current user's authentication/profile info
        """
        return await self.make_request("/auth", method="GET")

    async def fetch_issues(
        self,
        workspace_id: Optional[int] = None,
        currentStatus: Optional[List[str]] = None,
        schemaNames: Optional[List[str]] = None,
        assigneeIds: Optional[List[int]] = None,
        collection_ids: Optional[List[int]] = None,
        page_size: Optional[int] = None,
        page_cursor: Optional[str] = None,
        include_full_history: bool = False,
        compact: bool = False,
        max_issues: Optional[int] = None
    ) -> Dict[str, Any]:
        """Fetch issues from the Bigeye API.

        Args:
            workspace_id: The ID of the workspace to fetch issues from
            currentStatus: Optional list of issue statuses to filter by
                (e.g., ["ISSUE_STATUS_NEW", "ISSUE_STATUS_ACKNOWLEDGED"])
            schemaNames: Optional list of schema names to filter issues by
            assigneeIds: Optional list of integer user IDs to filter issues by assignee.
                Use fetch_current_user() to resolve the current user's ID.
            collection_ids: Optional list of Bigeye collection IDs to filter issues by.
                Resolve collection names to IDs with fetch_collections() first.
                NOTE: the underlying API field is `slaIds` (collections were formerly
                called SLAs); that mapping is contained to the payload block below.
            page_size: Optional number of issues to return per page
            page_cursor: Cursor for pagination
            include_full_history: If False, strips out historical metric runs to reduce data size
            compact: If True, returns only minimal fields (id, name, status, table, schema).
                    When an issue has an assignee, the output also includes `assignee`
                    (name/email) and `assigneeId` (integer ID) — useful for verifying
                    assignee filtering. Use this for listing issues, then fetch details
                    for specific issues.
            max_issues: Maximum number of issues to return. If there are more issues,
                       the response will include truncation info. Helps prevent context overload.

        Returns:
            Dictionary containing the issues
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload = {
            "workspaceId": workspace_id
        }

        print(f"[BIGEYE API DEBUG] Fetching issues for workspace ID: {workspace_id}", file=sys.stderr)
        print(f"[BIGEYE API DEBUG] compact={compact}, max_issues={max_issues}", file=sys.stderr)

        # Only add page_size if explicitly set
        if page_size is not None:
            payload["pageSize"] = page_size

        if currentStatus:
            payload["currentStatus"] = currentStatus

        if schemaNames:
            payload["schemaNames"] = schemaNames

        if assigneeIds:
            payload["assigneeIds"] = assigneeIds

        # Collection filter. The API field is `slaIds` for legacy reasons: collections
        # were formerly called "SLAs" and the field was never renamed. We expose the
        # modern term ("collection") everywhere else and contain the legacy name to
        # this single line.
        if collection_ids:
            payload["slaIds"] = collection_ids

        if page_cursor:
            payload["pageCursor"] = page_cursor

        result = await self.make_request(
            "/api/v1/issues/fetch",
            method="POST",
            json_data=payload
        )

        # Handle both "issues" (plural) and "issue" (singular) response formats
        # The API sometimes returns "issue" as the key instead of "issues"
        if "issue" in result and "issues" not in result:
            all_issues = result.get("issue", [])
            issues_key = "issue"
        elif "issues" in result:
            all_issues = result.get("issues", [])
            issues_key = "issues"
        else:
            return result

        total_count = len(all_issues)
        truncated = False

        # Apply max_issues limit if specified
        if max_issues is not None and len(all_issues) > max_issues:
            all_issues = all_issues[:max_issues]
            truncated = True

        # Compact mode: return only minimal identifying fields
        if compact:
            compact_issues = []
            for issue in all_issues:
                # Extract table/schema/warehouse from metricMetadata if not at top level
                metadata = issue.get("metricMetadata", {})

                compact_issue = {
                    "id": issue.get("id"),
                    "name": issue.get("name"),
                    "currentStatus": issue.get("currentStatus"),
                    "priority": issue.get("priority"),
                    "summary": issue.get("summary"),
                    "description": issue.get("description"),
                    # Try top-level fields first, then fall back to metricMetadata
                    "tableName": issue.get("tableName") or metadata.get("datasetName"),
                    "columnName": issue.get("columnName") or metadata.get("fieldName"),
                    "schemaName": issue.get("schemaName") or metadata.get("schemaName"),
                    "warehouseName": issue.get("warehouseName") or metadata.get("warehouseName"),
                    "isIncident": issue.get("issueType") == "ISSUE_TYPE_INCIDENT" or issue.get("isIncident", False),
                    "alertCount": issue.get("alertCount"),
                }
                # Include assignee id/name if present
                assignee = issue.get("assignee")
                if assignee:
                    compact_issue["assignee"] = assignee.get("name") or assignee.get("email")
                    compact_issue["assigneeId"] = assignee.get("id")
                compact_issues.append(compact_issue)

            # Normalize to always use "issues" key in output
            result["issues"] = compact_issues
            # Remove the original key if it was "issue"
            if issues_key == "issue":
                del result["issue"]
            result["responseMode"] = "compact"
            result["hint"] = "Use get_issue_details(issue_id) to fetch full details for a specific issue"

        # Standard mode: strip out events/metric runs but keep essential fields
        elif not include_full_history:
            filtered_issues = []
            for issue in all_issues:
                # Extract from metricMetadata if available
                metadata = issue.get("metricMetadata", {})

                # Create a new dict with ONLY essential fields
                filtered_issue = {
                    "id": issue.get("id"),
                    "name": issue.get("name"),
                    "currentStatus": issue.get("currentStatus"),
                    "priority": issue.get("priority"),
                    "summary": issue.get("summary"),
                    "description": issue.get("description"),
                    "tableName": issue.get("tableName") or metadata.get("datasetName"),
                    "columnName": issue.get("columnName") or metadata.get("fieldName"),
                    "schemaName": issue.get("schemaName") or metadata.get("schemaName"),
                    "warehouseName": issue.get("warehouseName") or metadata.get("warehouseName"),
                    "isIncident": issue.get("issueType") == "ISSUE_TYPE_INCIDENT" or issue.get("isIncident", False),
                    "alertCount": issue.get("alertCount"),
                    "openedTimeSeconds": issue.get("openedTimeSeconds"),
                }

                # Add assignee name/id if present
                assignee = issue.get("assignee")
                if assignee:
                    filtered_issue["assignee"] = assignee.get("name") or assignee.get("email")
                    filtered_issue["assigneeId"] = assignee.get("id")

                # Add only the most recent event summary if events exist
                events = issue.get("events", [])
                if events and len(events) > 0:
                    most_recent_event = events[0]
                    # Get description from metricEvent if present
                    metric_event = most_recent_event.get("metricEvent", {})
                    filtered_issue["lastEvent"] = {
                        "timestamp": most_recent_event.get("timestamp"),
                        "description": metric_event.get("description") if metric_event else None
                    }

                filtered_issues.append(filtered_issue)

            # Normalize to always use "issues" key in output
            result["issues"] = filtered_issues
            if issues_key == "issue":
                del result["issue"]
            result["responseMode"] = "standard"
        else:
            result["responseMode"] = "full"

        # Add truncation metadata if we limited the results
        if truncated:
            result["truncated"] = True
            result["totalAvailable"] = total_count
            result["returnedCount"] = len(result["issues"])
            result["truncationNote"] = f"Response limited to {max_issues} issues. Use pagination or filters to see more."

        return result

    async def fetch_single_issue(
        self,
        issue_id: int
    ) -> Dict[str, Any]:
        """Fetch detailed information for a single issue by its ID.

        This endpoint returns the complete issue data including full event history,
        metric details, and all metadata. Use this when you need complete details
        for a specific issue after identifying it from a list.

        Args:
            issue_id: The internal database ID of the issue to fetch

        Returns:
            Dictionary containing the full issue details
        """
        print(f"[BIGEYE API DEBUG] Fetching single issue with ID: {issue_id}", file=sys.stderr)

        return await self.make_request(
            f"/api/v1/issues/{issue_id}",
            method="GET"
        )

    async def search_issues_by_name(
        self,
        name_query: str,
        statuses: Optional[List[str]] = None,
        exact_match: bool = False,
        workspace_id: Optional[int] = None
    ) -> Dict[str, Any]:
        """Search for issues by their name field (display name/reference).

        IMPORTANT: Issues have both an 'id' (internal database ID) and a 'name' (display reference).
        When users say "incident 10921" or "issue 10921", they're referring to the 'name' field,
        not the internal 'id' field.

        Args:
            name_query: The name (or partial name) to search for
            statuses: Optional list of issue statuses to filter by
            exact_match: If True, only return exact name matches. If False (default),
                        returns partial matches (case-insensitive)
            workspace_id: The ID of the workspace to search in

        Returns:
            Dictionary containing matching issues with essential metadata
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        print(f"[BIGEYE API DEBUG] Searching for issues with name containing: {name_query}", file=sys.stderr)

        # Fetch all issues with the given status filters
        # Note: We do client-side filtering by name since the API doesn't support name filtering
        result = await self.fetch_issues(
            workspace_id=workspace_id,
            currentStatus=statuses,
            page_size=100,  # Fetch more to increase chances of finding the issue
            include_full_history=False
        )

        # Filter issues by name
        if "issues" in result:
            matching_issues = []

            for issue in result.get("issues", []):
                issue_name = issue.get("name", "")

                if exact_match:
                    # Exact match (case-insensitive)
                    if issue_name.lower() == name_query.lower():
                        matching_issues.append(issue)
                else:
                    # Partial match (case-insensitive)
                    if name_query.lower() in issue_name.lower():
                        matching_issues.append(issue)

            print(f"[BIGEYE API DEBUG] Found {len(matching_issues)} issues matching '{name_query}'", file=sys.stderr)

            # Return the filtered results
            result["issues"] = matching_issues
            result["totalCount"] = len(matching_issues)
            result["searchQuery"] = name_query
            result["exactMatch"] = exact_match

        return result

    async def merge_issues(
        self,
        issue_ids: List[int],
        workspace_id: Optional[int] = None,
        existing_incident_id: Optional[int] = None,
        incident_name: Optional[str] = None
    ) -> Dict[str, Any]:
        """Merge multiple issues into a single incident.

        Args:
            issue_ids: List of issue IDs to merge
            workspace_id: The ID of the workspace containing the issues
            existing_incident_id: Optional ID of an existing incident to merge issues into
            incident_name: Optional name for the incident (new or existing)

        Returns:
            Dictionary containing the merge response with the created/updated incident
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        # Build the where clause with issue IDs and workspace ID
        where_clause = {
            "ids": issue_ids,
            "workspaceId": workspace_id
        }
        
        # Build the full request payload
        payload = {
            "where": where_clause
        }
        
        # Add existing incident ID if provided
        if existing_incident_id is not None:
            payload["existingIncident"] = existing_incident_id
        
        # Add incident name if provided
        if incident_name is not None:
            payload["incidentName"] = incident_name
        
        return await self.make_request(
            "/api/v1/issues/merge",
            method="POST",
            json_data=payload
        )

    async def get_upstream_issues_for_report(
        self,
        report_id: int
    ) -> Dict[str, Any]:
        """Get upstream issues for a BI report (like a Tableau workbook)

        Args:
            report_id: The ID of the BI report to get upstream issues for

        Returns:
            Dictionary containing the upstream issues of the desired report
        """
        return await self.make_request(
            f"/api/v2/lineage/nodes/{report_id}/upstream-issues",
            method="GET"
        )

    async def get_profile_for_table(
        self,
        table_id: int
    ) -> Dict[str, Any]:
        """Get profile report for a table

        Args:
            report_id: The ID of the BI report to get upstream issues for

        Returns:
            Dictionary containing the profile report of the desired table
        """
        return await self.make_request(
            f"/api/v2/tables/{table_id}/profile",
            method="GET"
        )

    async def get_profile_workflow_status_for_table(
        self,
        table_id: int
    ) -> Dict[str, Any]:
        """Get profile report workflow status for a given table

        Args:
            report_id: The ID of the table to queue profiling workflow status for

        Returns:
            Dictionary containing the workflow ID and status of the queued job
        """
        return await self.make_request(
            f"/api/v2/tables/{table_id}/profile/status",
            method="GET"
        )

    async def queue_table_profile(
        self,
        table_id: int
    ) -> Dict[str, Any]:
        """Queue a profiling job for a given table

        Args:
            table_id: The ID of the table to queue profiling for

        Returns:
            Dictionary containing the workflow ID of the queued job
        """

        payload = {}
        sampleSelection = {}
        sampleSelection["sampleMethod"] = "SAMPLE_METHOD_STRONGLY_RANDOM_SAMPLE"
        payload["sampleSelection"] = sampleSelection
        payload["tableId"] = table_id

        return await self.make_request(
            f"/api/v2/tables/{table_id}/profile/queue",
            method="POST",
            json_data=payload
        )
        
    async def get_issue_resolution_steps(
        self,
        issue_id: int
    ) -> Dict[str, Any]:
        """Get resolution steps for an issue or incident.
        
        Args:
            issue_id: The ID of the issue or incident to get resolution steps for
            
        Returns:
            Dictionary containing the resolution steps for the issue
        """
        return await self.make_request(
            f"/api/v1/issues/resolution/{issue_id}",
            method="POST"
        )
        
    async def update_issue(
        self,
        issue_id: int,
        new_status: Optional[str] = None,
        closing_label: Optional[str] = None,
        priority: Optional[str] = None,
        message: Optional[str] = None
    ) -> Dict[str, Any]:
        """Update an issue with status, priority, and/or add a timeline message.
        
        Args:
            issue_id: The ID of the issue to update
            new_status: New status - ISSUE_STATUS_NEW, ISSUE_STATUS_ACKNOWLEDGED, 
                       ISSUE_STATUS_CLOSED, ISSUE_STATUS_MONITORING, ISSUE_STATUS_MERGED
            closing_label: Required when new_status is ISSUE_STATUS_CLOSED - 
                          METRIC_RUN_LABEL_TRUE_NEGATIVE, METRIC_RUN_LABEL_FALSE_NEGATIVE,
                          METRIC_RUN_LABEL_TRUE_POSITIVE, METRIC_RUN_LABEL_FALSE_POSITIVE
            priority: New priority - ISSUE_PRIORITY_LOW, ISSUE_PRIORITY_MED, ISSUE_PRIORITY_HIGH
            message: Timeline message to add to the issue
            
        Returns:
            Dictionary containing the API response
        """
        payload = {}
        
        # Add status update if provided
        if new_status is not None:
            status_update = {"newStatus": new_status}

            # Add closing label if status is ISSUE_STATUS_CLOSED
            if new_status == "ISSUE_STATUS_CLOSED":
                if not closing_label:
                    raise ValueError("closing_label is required when new_status is ISSUE_STATUS_CLOSED")
                status_update["closingLabel"] = closing_label
                
            payload["statusUpdate"] = status_update


        # Add priority update if provided
        if priority is not None:
            payload["priorityUpdate"] = {"issuePriority": priority}
        
        # Add message update if provided
        if message is not None:
            payload["messageUpdate"] = {"message": message}
        
        # Ensure at least one update type is provided
        if not payload:
            raise ValueError("At least one update (new_status, priority, or message) must be provided")
        
        return await self.make_request(
            f"/api/v1/issues/{issue_id}",
            method="PUT",
            json_data=payload
        )
        
    async def unmerge_issues(
        self,
        workspace_id: Optional[int] = None,
        issue_ids: Optional[List[int]] = None,
        parent_issue_ids: Optional[List[int]] = None,
        assignee_id: Optional[int] = None,
        new_status: Optional[str] = None
    ) -> Dict[str, Any]:
        """Unmerge issues from incidents.
        
        This function removes issues from incidents they've been merged into.
        You can specify issues to unmerge either by their IDs or by the incident ID they're part of.
        
        Args:
            issue_ids: Optional list of specific issue IDs to unmerge
            parent_issue_ids: Optional list of incident IDs to unmerge all issues from
            workspace_id: The ID of the workspace containing the issues
            assignee_id: Optional ID of user to assign the unmerged issues to
            new_status: Optional new status for unmerged issues 
                       (e.g., "ISSUE_STATUS_NEW", "ISSUE_STATUS_ACKNOWLEDGED")
            
        Returns:
            Dictionary containing the unmerge response
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        # Build the where clause
        where_clause = {
            "workspaceId": workspace_id
        }
        
        # Add issue IDs if provided
        if issue_ids:
            where_clause["ids"] = issue_ids
        
        # Add parent issue IDs if provided  
        if parent_issue_ids:
            where_clause["parentIssueIds"] = parent_issue_ids
        
        # Ensure at least one selection method is provided
        if not issue_ids and not parent_issue_ids:
            raise ValueError("Either issue_ids or parent_issue_ids must be provided")
        
        # Build the full request payload
        payload = {
            "where": where_clause
        }
        
        # Add assignee if provided
        if assignee_id is not None:
            payload["assignee"] = assignee_id
        
        # Add status if provided
        if new_status is not None:
            payload["status"] = new_status
        
        return await self.make_request(
            "/api/v1/issues/unmerge",
            method="POST",
            json_data=payload
        )
        
    async def get_lineage_graph(
        self,
        node_id: int,
        direction: str = "bidirectional",
        max_depth: Optional[int] = None,
        include_issues: bool = True
    ) -> Dict[str, Any]:
        """Get lineage graph for a data node.
        
        Args:
            node_id: The ID of the lineage node to get graph for
            direction: Direction to traverse - "upstream", "downstream", or "bidirectional"
            max_depth: Maximum depth to traverse (if not specified, uses API default)
            include_issues: Whether to include issue counts in the response
            
        Returns:
            Dictionary containing the lineage graph with nodes and relationships
        """
        params = {}
        
        # Map direction values to what the Java API expects
        if direction == "upstream":
            params["direction"] = "UPSTREAM"
        elif direction == "downstream":
            params["direction"] = "DOWNSTREAM"
        elif direction == "bidirectional":
            params["direction"] = "ALL"
        else:
            raise ValueError("direction must be 'upstream', 'downstream', or 'bidirectional'")
        
        # Use 'depth' parameter name as expected by Java API
        if max_depth is not None:
            params["depth"] = max_depth
            
        # Note: The Java API doesn't appear to have an includeIssues parameter
        # Issue counts are included by default in the response
        
        return await self.make_request(
            f"/api/v2/lineage/nodes/{node_id}/graph",
            method="GET",
            params=params
        )
        
    async def get_lineage_node(
        self,
        node_id: int
    ) -> Dict[str, Any]:
        """Get details for a specific lineage node.
        
        Args:
            node_id: The ID of the lineage node to get details for
            
        Returns:
            Dictionary containing the lineage node details
        """
        return await self.make_request(
            f"/api/v2/lineage/nodes/{node_id}",
            method="GET"
        )
        
    async def get_lineage_node_issues(
        self,
        node_id: int
    ) -> Dict[str, Any]:
        """Get all issues affecting a specific lineage node.
        
        Args:
            node_id: The ID of the lineage node to get issues for
            
        Returns:
            Dictionary containing issues for the lineage node
        """
        return await self.make_request(
            f"/api/v2/lineage/nodes/{node_id}/issues",
            method="GET"
        )
        
    async def get_upstream_applicable_metrics(
        self,
        node_id: int
    ) -> Dict[str, Any]:
        """Get applicable metric types for upstream analysis of a lineage node.
        
        Args:
            node_id: The ID of the lineage node
            
        Returns:
            Dictionary containing applicable upstream metric types
        """
        return await self.make_request(
            f"/api/v2/lineage/nodes/{node_id}/upstream-applicable-metric-types",
            method="GET"
        )
        
    async def create_lineage_node(
        self,
        node_name: str,
        node_container_name: str,
        node_type: str = "DATA_NODE_TYPE_CUSTOM",
        workspace_id: Optional[int] = None,
        rebuild_graph: bool = True
    ) -> Dict[str, Any]:
        """Create a custom lineage node.
        
        Args:
            node_name: Name of the node (e.g., "AI Agent - Claude")
            node_container_name: Container name for the node (e.g., "MCP Server", "Python")
            node_type: Type of node (default: "DATA_NODE_TYPE_CUSTOM")
            workspace_id: Optional workspace ID
            rebuild_graph: Whether to rebuild the lineage graph after creating the node
            
        Returns:
            Dictionary containing the created node details
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload = {
            "nodeType": node_type,
            "nodeName": node_name,
            "nodeContainerName": node_container_name,
            "rebuildGraph": rebuild_graph
        }

        if workspace_id is not None:
            payload["workspaceId"] = workspace_id
            
        return await self.make_request(
            "/api/v2/lineage/nodes",
            method="POST",
            json_data=payload
        )
        
    async def create_lineage_edge(
        self,
        upstream_node_id: int,
        downstream_node_id: int,
        relationship_type: str = "RELATIONSHIP_TYPE_LINEAGE",
        rebuild_graph: bool = True
    ) -> Dict[str, Any]:
        """Create a lineage edge between two nodes.
        
        Args:
            upstream_node_id: ID of the upstream node (data source)
            downstream_node_id: ID of the downstream node (data consumer)
            relationship_type: Type of relationship (default: "RELATIONSHIP_TYPE_LINEAGE")
            rebuild_graph: Whether to rebuild the lineage graph after creating the edge
            
        Returns:
            Dictionary containing the created edge details
        """
        payload = {
            "upstreamDataNodeId": upstream_node_id,
            "downstreamDataNodeId": downstream_node_id,
            "relationshipType": relationship_type,
            "rebuildGraph": rebuild_graph
        }
        
        return await self.make_request(
            "/api/v2/lineage/edges",
            method="POST",
            json_data=payload
        )
        
    async def find_lineage_node_by_name(
        self,
        node_name: str,
        node_type: Optional[str] = None
    ) -> Dict[str, Any]:
        """Find a lineage node by name.
           Note: do not include asterisks to search.
           The server includes wildcards automatically.
        
        Args:
            node_name: Name of the node to find
            node_type: Optional node type to filter by
            
        Returns:
            Dictionary containing matching nodes
        """
        params = {
            "nodeName": node_name
        }
        
        if node_type:
            params["nodeType"] = node_type
            
        result = await self.make_request(
            "/api/v2/lineage/nodes/search",
            method="GET",
            params=params
        )
        
        # If we get a 404, try without node type as fallback
        if result.get("error") and result.get("status_code") == 404 and node_type:
            print(f"[BIGEYE API DEBUG] Retrying search without node type filter", file=sys.stderr)
            params = {"nodeName": node_name}
            result = await self.make_request(
                "/api/v2/lineage/nodes/search",
                method="GET",
                params=params
            )
            
        return result
        
    async def get_lineage_node_by_entity_id(
        self,
        entity_id: int
    ) -> Dict[str, Any]:
        """Get a lineage node by its entity ID.
        
        Args:
            entity_id: The entity ID of the node
            
        Returns:
            Dictionary containing the node details
        """
        # Try to get nodes for this entity
        result = await self.make_request(
            f"/api/v2/lineage/nodes/entity/{entity_id}",
            method="GET"
        )
        
        # If that endpoint doesn't exist, try search
        if result.get("error") and result.get("status_code") == 404:
            # Search for nodes without name filter
            all_nodes = await self.make_request(
                "/api/v2/lineage/nodes",
                method="GET"
            )
            
            if not all_nodes.get("error"):
                nodes = all_nodes.get("nodes", [])
                for node in nodes:
                    if node.get("nodeEntityId") == entity_id:
                        return {"nodes": [node]}
                        
        return result
        
    async def find_table_lineage_node(
        self,
        database: str,
        schema: str,
        table: str
    ) -> Dict[str, Any]:
        """Find a lineage node for a specific table.
        
        Args:
            database: Database name
            schema: Schema name
            table: Table name
            
        Returns:
            Dictionary containing the table's lineage node if found
        """
        # Try different name formats that Bigeye might use
        name_formats = [
            f"{database}.{schema}.{table}",  # Standard 3-part name
            f"{schema}.{table}",              # 2-part name (schema.table)
            f"{table}",                       # Just table name
            f"SNOWFLAKE.{database}.{schema}.{table}",  # With warehouse prefix
        ]
        
        print(f"[BIGEYE API DEBUG] Trying to find table with formats: {name_formats}", file=sys.stderr)
        
        # Try each format
        for name_format in name_formats:
            full_table_name = name_format.upper()
            print(f"[BIGEYE API DEBUG] Searching for table: {full_table_name}", file=sys.stderr)
            
            result = await self.make_request(
                "/api/v2/lineage/nodes/search",
                method="GET",
                params={
                    "nodeName": full_table_name,
                    "nodeType": "DATA_NODE_TYPE_TABLE"
                }
            )
            
            # Check if we found the table
            if result and not result.get("error"):
                nodes = result.get("nodes", [])
                if nodes:
                    print(f"[BIGEYE API DEBUG] Found table with format: {full_table_name}", file=sys.stderr)
                    return result
        
        # If none of the formats worked, return the last error
        print(f"[BIGEYE API DEBUG] Table not found with any format", file=sys.stderr)
        return result
        
    async def search_lineage_nodes_by_pattern(
        self,
        pattern: str,
        node_type: Optional[str] = None
    ) -> Dict[str, Any]:
        """Search for lineage nodes by pattern without strict matching.
        
        Args:
            pattern: Search pattern for node names
            node_type: Optional node type filter
            
        Returns:
            Dictionary containing matching nodes
        """
        params = {
            "nodeName": pattern.upper()
        }
        
        if node_type:
            params["nodeType"] = node_type
            
        print(f"[BIGEYE API DEBUG] Searching nodes with pattern: {pattern}, type: {node_type}", file=sys.stderr)
        
        return await self.make_request(
            "/api/v2/lineage/nodes/search",
            method="GET",
            params=params
        )
        
    async def find_column_lineage_node(
        self,
        database: str,
        schema: str,
        table: str,
        column: str
    ) -> Dict[str, Any]:
        """Find a lineage node for a specific column.
        
        Args:
            database: Database name
            schema: Schema name
            table: Table name
            column: Column name
            
        Returns:
            Dictionary containing the column's lineage node if found
        """
        # Search for the column using its fully qualified name
        full_column_name = f"{database}.{schema}.{table}.{column}".upper()
        
        return await self.make_request(
            "/api/v2/lineage/nodes/search",
            method="GET",
            params={
                "nodeName": full_column_name,
                "nodeType": "DATA_NODE_TYPE_COLUMN"
            }
        )
        
    async def get_lineage_edges_for_node(
        self,
        node_id: int,
        direction: str = "both"
    ) -> Dict[str, Any]:
        """Get all lineage edges connected to a node.
        
        Args:
            node_id: The lineage node ID
            direction: Direction to search ("upstream", "downstream", or "both")
            
        Returns:
            Dictionary containing edges connected to the node
        """
        # Note: This endpoint might not exist in the current Bigeye API
        # If it doesn't exist, we might need to use get_lineage_graph and extract edges
        try:
            # First try a direct edge endpoint if it exists
            return await self.make_request(
                f"/api/v2/lineage/nodes/{node_id}/edges",
                method="GET",
                params={"direction": direction}
            )
        except Exception:
            # Fallback: Use lineage graph and extract edges
            graph = await self.get_lineage_graph(
                node_id=node_id,
                direction=direction,
                max_depth=1
            )
            
            # Extract edges from the graph
            edges = []
            if graph and "nodes" in graph:
                for node_data in graph["nodes"].values():
                    if "upstreamEdges" in node_data:
                        edges.extend(node_data["upstreamEdges"])
                    if "downstreamEdges" in node_data:
                        edges.extend(node_data["downstreamEdges"])
                        
            return {"edges": edges}
            
    async def delete_lineage_edge(
        self,
        edge_id: int
    ) -> Dict[str, Any]:
        """Delete a lineage edge.
        
        Args:
            edge_id: The ID of the edge to delete
            
        Returns:
            Dictionary containing deletion status
        """
        return await self.make_request(
            f"/api/v2/lineage/edges/{edge_id}",
            method="DELETE"
        )
        
    async def get_catalog_tables(
        self,
        workspace_id: Optional[int] = None,
        schema_name: Optional[str] = None,
        warehouse_name: Optional[str] = None,
        page_size: int = 100
    ) -> Dict[str, Any]:
        """Get tables from Bigeye's catalog.

        Args:
            workspace_id: The workspace ID
            schema_name: Optional schema name to filter by
            warehouse_name: Optional warehouse name to filter by
            page_size: Number of results per page

        Returns:
            Dictionary containing catalog tables
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload = {
            "workspaceId": workspace_id,
            "pageSize": page_size
        }
        
        if schema_name:
            payload["schemaName"] = schema_name
            
        if warehouse_name:
            payload["warehouseName"] = warehouse_name
            
        return await self.make_request(
            "/api/v1/catalog/tables",
            method="POST",
            json_data=payload
        )
        
    async def get_issues_for_table(
        self,
        table_name: str,
        warehouse_name: Optional[str] = None,
        schema_name: Optional[str] = None,
        currentStatus: Optional[List[str]] = None,
        workspace_id: Optional[int] = None
    ) -> Dict[str, Any]:
        """Get issues for a specific table.

        Args:
            table_name: Table name to filter by
            warehouse_name: Optional warehouse name
            schema_name: Optional schema name
            currentStatus: Optional list of issue statuses
            workspace_id: The workspace ID

        Returns:
            Dictionary containing issues for the table
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        # First, try to find the table in the catalog
        catalog_result = await self.get_catalog_tables(
            workspace_id=workspace_id,
            schema_name=schema_name,
            warehouse_name=warehouse_name,
            page_size=100
        )
        
        if catalog_result.get("error"):
            return catalog_result
            
        tables = catalog_result.get("tables", [])
        
        # Find the matching table
        matching_table = None
        for table in tables:
            if table.get("tableName", "").upper() == table_name.upper():
                matching_table = table
                break
                
        if not matching_table:
            return {
                "error": True,
                "message": f"Table {table_name} not found in catalog"
            }
            
        # Get the table's ID and schema
        table_id = matching_table.get("id")
        table_schema = matching_table.get("schemaName")
        
        print(f"[BIGEYE API DEBUG] Found table {table_name} with ID {table_id} in schema {table_schema}", file=sys.stderr)
        
        # Now fetch issues for this specific schema/table
        payload = {
            "workspaceId": workspace_id
        }
        
        if table_schema:
            payload["schemaNames"] = [table_schema]
            
        if currentStatus:
            payload["currentStatus"] = currentStatus
            
        # Fetch all issues for the schema
        issues_result = await self.make_request(
            "/api/v1/issues/fetch",
            method="POST",
            json_data=payload
        )
        
        if issues_result.get("error"):
            return issues_result
            
        all_issues = issues_result.get("issues", [])
        
        # Strip out excessive historical data from issues - create new filtered issues
        filtered_issues = []
        essential_fields = [
            "id", "name", "currentStatus", "priority", "description",
            "tableName", "columnName", "schemaName", "warehouseName",
            "createdAt", "updatedAt", "lastEventTime", "assignee",
            "owner", "labels", "tags", "isIncident", "parentIssueId",
            "alertId", "metricId", "tableId", "columnId"
        ]
        
        for issue in all_issues:
            # Create a new dict with ONLY essential fields
            filtered_issue = {}
            
            # Copy only essential fields that exist
            for field in essential_fields:
                if field in issue:
                    filtered_issue[field] = issue[field]
            
            # Add simplified metric info if present
            if "metric" in issue and issue["metric"]:
                filtered_issue["metric"] = {
                    "id": issue["metric"].get("id"),
                    "name": issue["metric"].get("name"),
                    "type": issue["metric"].get("type"),
                    "metricType": issue["metric"].get("metricType")
                }
            
            # Add only the most recent event summary if events exist
            if "events" in issue and issue["events"] and len(issue["events"]) > 0:
                most_recent_event = issue["events"][0]
                filtered_issue["lastEvent"] = {
                    "type": most_recent_event.get("type"),
                    "timestamp": most_recent_event.get("timestamp"),
                    "message": most_recent_event.get("message")
                }
            
            filtered_issues.append(filtered_issue)
        
        # Use filtered issues from here on
        all_issues = filtered_issues
        
        # Filter to only issues for this specific table
        table_issues = []
        for issue in all_issues:
            # Check if issue is related to this table
            metric = issue.get("metric", {})
            if metric:
                metric_table = metric.get("tableName", "")
                if metric_table.upper() == table_name.upper():
                    table_issues.append(issue)
                    
        return {
            "table": table_name,
            "schema": table_schema,
            "total_issues": len(table_issues),
            "issues": table_issues
        }
        
    async def get_table_metrics(
        self,
        workspace_id: Optional[int] = None,
        table_ids: Optional[List[int]] = None,
        schema_ids: Optional[List[int]] = None,
        source_ids: Optional[List[int]] = None,
        column_ids: Optional[List[int]] = None,
        search: Optional[str] = None,
        page_size: int = 100,
    ) -> Dict[str, Any]:
        """Search metric configurations filtered by IDs.

        Args:
            workspace_id: The workspace ID
            table_ids: Optional list of table IDs to filter by
            schema_ids: Optional list of schema IDs to filter by
            source_ids: Optional list of source (warehouse) IDs to filter by
            column_ids: Optional list of column IDs to filter by
            search: Optional search string
            page_size: Number of results per page (default 100)

        Returns:
            Dictionary containing metrics matching the filters
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        params: Dict[str, Any] = {
            "workspaceId": workspace_id,
            "pageSize": page_size,
        }

        if table_ids:
            params["tableIds"] = table_ids
        if schema_ids:
            params["schemaIds"] = schema_ids
        if source_ids:
            params["sourceIds"] = source_ids
        if column_ids:
            params["columnIds"] = column_ids
        if search:
            params["search"] = search

        result = await self.make_request(
            "/api/v1/metrics",
            method="GET",
            params=params
        )
        # API may return a bare list instead of {"metrics": [...]}
        if isinstance(result, list):
            result = {"metrics": result}
        return result

    async def get_metric_info(
        self,
        workspace_id: Optional[int] = None,
        table_ids: Optional[List[int]] = None,
        warehouse_ids: Optional[List[int]] = None,
        page_size: int = 1000,
    ) -> Dict[str, Any]:
        """Fetch metric info (configuration + latest run state) via GET /api/v1/metrics/info.

        Unlike GET /api/v1/metrics (configurations only), each entry here also
        carries the metric's health: `status` (METRIC_RUN_STATUS_*),
        `metricMetadata.currentMetricStatus` (METRIC_STATUS_HEALTHY/ALERTING),
        `latestMetricRuns` (last run time + observed value), and `activeIssue`.

        API quirks (verified against demo stack):
        - The warehouse filter param is `warehouseIds`; `sourceIds` is silently
          ignored on this endpoint (unlike GET /api/v1/metrics).
        - There is no server-side schema filter — schemaIds/schemaName params are
          ignored. Filter client-side on metricMetadata.schemaName.

        Args:
            workspace_id: The workspace ID
            table_ids: Optional list of table IDs to filter by
            warehouse_ids: Optional list of warehouse (source) IDs to filter by
            page_size: Number of results per page (default 1000)

        Returns:
            Dictionary with "metrics" list and "paginationInfo"
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        params: Dict[str, Any] = {
            "workspaceId": workspace_id,
            "pageSize": page_size,
        }

        if table_ids:
            params["tableIds"] = table_ids
        if warehouse_ids:
            params["warehouseIds"] = warehouse_ids

        result = await self.make_request(
            "/api/v1/metrics/info",
            method="GET",
            params=params
        )
        if isinstance(result, list):
            result = {"metrics": result}
        return result

    async def get_sources(
        self,
        workspace_id: Optional[int] = None
    ) -> Dict[str, Any]:
        """Get all data sources (warehouses) connected to the workspace.

        Args:
            workspace_id: The workspace ID

        Returns:
            Dictionary containing list of data sources
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        return await self.make_request(
            f"/api/v1/workspaces/{workspace_id}/sources",
            method="GET"
        )

    async def fetch_collections(self) -> Dict[str, Any]:
        """Fetch all collections in the workspace.

        Collections are curated groups of metrics (data products, domains, etc.).
        Use this to resolve a collection name to its ID for issue filtering via
        fetch_issues(collection_ids=[...]).

        The workspace is taken from the x-bigeye-workspace-id header that
        make_request() injects, matching the rest of the client.

        Returns:
            Dictionary containing the list of collections, each with id, name,
            description, and metricIds.
        """
        return await self.make_request(
            "/api/v1/collections",
            method="GET"
        )

    async def list_ai_agents(
        self,
        workspace_id: Optional[int] = None
    ) -> Dict[str, Any]:
        """List AI agents registered in the workspace.

        Returns each agent's identity, platform, status, trust scores
        (quality/sensitivity/governance), and connected catalog sources.

        Args:
            workspace_id: The workspace ID

        Returns:
            Dictionary containing the list of AI agents (key "aiAgents")
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        return await self.make_request(
            "/api/v1/ai-agents/list",
            method="POST",
            json_data={"workspaceId": workspace_id}
        )

    async def get_ai_agent(
        self,
        agent_id: int
    ) -> Dict[str, Any]:
        """Get a single AI agent by its numeric Bigeye id.

        Args:
            agent_id: The Bigeye id of the AI agent

        Returns:
            Dictionary containing the AI agent's identity, platform, status,
            trust scores, and connected catalog sources
        """
        return await self.make_request(
            f"/api/v1/ai-agents/{agent_id}",
            method="GET"
        )

    async def list_agent_conversations(
        self,
        agent_external_id: Optional[str] = None,
        workspace_id: Optional[int] = None
    ) -> Dict[str, Any]:
        """List AI agent conversations in the workspace.

        Each conversation carries its cost, token usage, the user who ran it
        (if known), and a summary of the tables it accessed along with their
        sensitivity, monitoring, and issue status.

        Args:
            agent_external_id: Optional external id of an agent, as reported
                by its platform. Narrows the results to that agent's
                conversations; omit for every conversation in the workspace.
            workspace_id: The workspace ID

        Returns:
            Dictionary containing the list of conversations (key
            "agentConversations")
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload: Dict[str, Any] = {"workspaceId": workspace_id}
        if agent_external_id:
            payload["agentExternalId"] = agent_external_id
        return await self.make_request(
            "/api/v1/agent-conversations/list",
            method="POST",
            json_data=payload
        )

    async def get_agent_conversation(
        self,
        conversation_id: int
    ) -> Dict[str, Any]:
        """Get a single AI agent conversation by its numeric Bigeye id.

        Args:
            conversation_id: The Bigeye id of the conversation

        Returns:
            Dictionary containing the conversation's cost, token usage, user,
            and accessed-data summary
        """
        return await self.make_request(
            f"/api/v1/agent-conversations/{conversation_id}",
            method="GET"
        )

    async def get_access_decision_summary(
        self,
        agent_external_id: Optional[str] = None,
        workspace_id: Optional[int] = None
    ) -> Dict[str, Any]:
        """Get the aggregate table/column access summary for AI agents in the workspace.

        Returns one row per table or column that an AI agent has accessed,
        with the access count, number of distinct agents that touched it,
        monitor and finding counts, max sensitivity, and certification
        status. This is aggregate only — it cannot say which users made the
        accesses.

        Args:
            agent_external_id: Optional external id of an agent, as reported
                by its platform. Narrows the summary to that agent's
                accesses; omit for every agent in the workspace.
            workspace_id: The workspace ID

        Returns:
            Dictionary containing the list of access summaries (key
            "summaries")
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload: Dict[str, Any] = {"workspaceId": workspace_id}
        if agent_external_id:
            payload["agentExternalId"] = agent_external_id
        return await self.make_request(
            "/api/v1/access-decision/summary",
            method="POST",
            json_data=payload
        )

    async def delete_lineage_node(
        self,
        node_id: int,
        force: bool = False
    ) -> Dict[str, Any]:
        """Delete a custom lineage node.
        
        Args:
            node_id: The ID of the lineage node to delete
            force: Force deletion even if node has active edges (the API may not support this)
            
        Returns:
            Dictionary containing deletion status
        """
        # Note: The force parameter might not be supported by the API
        # but we include it for future compatibility
        params = {}
        if force:
            params["force"] = "true"
            
        return await self.make_request(
            f"/api/v2/lineage/nodes/{node_id}",
            method="DELETE",
            params=params if params else None
        )
    
    async def search_schemas(
        self,
        workspace_id: Optional[int] = None,
        schema_name: Optional[str] = None,
        warehouse_ids: Optional[List[int]] = None
    ) -> Dict[str, Any]:
        """Search for schemas in Bigeye.

        Args:
            workspace_id: Required workspace ID for the search
            schema_name: Optional schema name to filter by (supports partial matching)
            warehouse_ids: Optional list of warehouse IDs to filter by

        Returns:
            Dictionary containing schemas
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        params = {
            "workspaceId": workspace_id
        }

        if schema_name:
            params["schema"] = schema_name
            
        if warehouse_ids:
            params["warehouseId"] = warehouse_ids
            
        print(f"[BIGEYE API DEBUG] Schema search params: {params}", file=sys.stderr)
        
        return await self.make_request(
            "/api/v1/schemas",
            method="GET",
            params=params
        )
    
    async def search_tables(
        self,
        workspace_id: Optional[int] = None,
        table_name: Optional[str] = None,
        schema_names: Optional[List[str]] = None,
        warehouse_ids: Optional[List[int]] = None,
        include_columns: bool = False
    ) -> Dict[str, Any]:
        """Search for tables in Bigeye.

        Args:
            workspace_id: Required workspace ID for the search
            table_name: Optional table name to filter by (supports partial matching)
            schema_names: Optional list of schema names to filter by
            warehouse_ids: Optional list of warehouse IDs to filter by
            include_columns: Whether to include column information in the response

        Returns:
            Dictionary containing tables
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        params = {
            "workspaceId": workspace_id
        }

        if table_name:
            params["tableName"] = table_name
            
        if schema_names:
            params["schema"] = schema_names
            
        if warehouse_ids:
            params["warehouseId"] = warehouse_ids
            
        if not include_columns:
            params["ignoreFields"] = True
            
        print(f"[BIGEYE API DEBUG] Table search params: {params}", file=sys.stderr)
        
        return await self.make_request(
            "/api/v1/tables",
            method="GET",
            params=params
        )
    
    async def fetch_tables(
        self,
        table_ids: List[int],
        include_columns: bool = False,
        workspace_id: Optional[int] = None
    ) -> Dict[str, Any]:
        """Fetch specific tables by ID.

        Args:
            table_ids: List of table IDs to fetch
            include_columns: Whether to include column information
            workspace_id: Required workspace ID

        Returns:
            Dictionary containing tables
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload: Dict[str, Any] = {
            "workspaceId": workspace_id,
            "tableIds": table_ids,
        }

        # The /api/v1/tables/fetch endpoint defaults to excluding columns;
        # ignoreFields must be explicitly set to false to include them.
        payload["ignoreFields"] = not include_columns

        return await self.make_request(
            "/api/v1/tables/fetch",
            method="POST",
            json_data=payload
        )

    async def search_columns(
        self,
        workspace_id: Optional[int] = None,
        column_name: Optional[str] = None,
        table_names: Optional[List[str]] = None,
        schema_names: Optional[List[str]] = None,
        warehouse_ids: Optional[List[int]] = None
    ) -> Dict[str, Any]:
        """Search for columns in Bigeye.

        Args:
            workspace_id: Required workspace ID for the search
            column_name: Optional column name to filter by (supports partial matching)
            table_names: Optional list of table names to filter by
            schema_names: Optional list of schema names to filter by
            warehouse_ids: Optional list of warehouse IDs to filter by

        Returns:
            Dictionary containing columns
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        params = {
            "workspaceId": workspace_id
        }

        if column_name:
            params["columnName"] = column_name
            
        if table_names:
            params["tableName"] = table_names
            
        if schema_names:
            params["schema"] = schema_names
            
        if warehouse_ids:
            params["warehouseId"] = warehouse_ids
            
        print(f"[BIGEYE API DEBUG] Column search params: {params}", file=sys.stderr)
        
        return await self.make_request(
            "/api/v1/columns",
            method="GET",
            params=params
        )

    async def catalog_search(
        self,
        search: str,
        data_node_types: Optional[List[str]] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Catalog/global search via POST /api/v2/search.

        Unlike the broken /api/v1/search, this endpoint honors the query string,
        type filters, and limit. The workspace is taken from the
        x-bigeye-workspace-id header (set by make_request), not the body.

        Args:
            search: The query string to search for.
            data_node_types: Optional list of DataNodeType enum names to filter by
                (e.g. ["DATA_NODE_TYPE_TABLE"]).
            limit: Optional maximum number of results to return.

        Returns:
            The raw SearchResponse: {"results": [{<oneOfKey>: {...}}, ...]}.
        """
        # Workspace travels in the x-bigeye-workspace-id header (added by
        # make_request from self.workspace_id); validate it's present.
        self._resolve_workspace_id()
        payload: Dict[str, Any] = {"search": search}
        if data_node_types:
            payload["types"] = [{"dataNodeType": t} for t in data_node_types]
        if limit is not None:
            payload["limit"] = limit

        print(f"[BIGEYE API DEBUG] Catalog search payload: {payload}", file=sys.stderr)

        return await self.make_request(
            "/api/v2/search",
            method="POST",
            json_data=payload,
        )

    async def get_table_level_metric_names(self) -> Dict[str, Any]:
        """Get the list of table-level metric names from the Bigeye API.

        Returns:
            Dictionary containing the table-level metric names
        """
        return await self.make_request(
            "/api/v1/metrics/table-level-metric-names",
            method="GET",
        )

    async def create_metric(
        self,
        warehouse_id: int,
        dataset_id: int,
        metric_name: str,
        column_name: Optional[str] = None,
        name: Optional[str] = None,
        description: Optional[str] = None,
        lookback_type: Optional[str] = None,
        lookback_interval_type: Optional[str] = None,
        lookback_interval_value: Optional[int] = None,
        filters: Optional[List[str]] = None,
        group_bys: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Create a metric (monitor) via POST /api/v1/metrics.

        Args:
            warehouse_id: The warehouse ID the table belongs to
            dataset_id: The dataset (table) ID to monitor
            metric_name: Predefined metric name (e.g. COUNT_ROWS, PERCENT_NULL)
            column_name: Column to monitor (required for column-level metrics)
            name: Optional display name for the metric
            description: Optional description
            lookback_type: Optional lookback type — DATA_TIME, CLOCK_TIME, or METRIC_TIME
            lookback_interval_type: Optional interval type — only DAYS is supported for metric lookback
            lookback_interval_value: Optional interval value (e.g. 7)
            filters: Optional list of SQL filter expressions
            group_bys: Optional list of column names to group by

        Returns:
            Dictionary containing the created metric
        """
        payload: Dict[str, Any] = {
            "warehouseId": warehouse_id,
            "datasetId": dataset_id,
            "metricType": {
                "predefinedMetric": {
                    "metricName": metric_name,
                },
            },
        }

        if column_name:
            payload["parameters"] = [{"key": "arg1", "columnName": column_name}]

        if name:
            payload["name"] = name
        if description:
            payload["description"] = description

        if lookback_type:
            payload["lookbackType"] = lookback_type
        if lookback_interval_type or lookback_interval_value:
            lookback: Dict[str, Any] = {}
            if lookback_interval_type:
                lookback["intervalType"] = lookback_interval_type
            if lookback_interval_value:
                lookback["intervalValue"] = lookback_interval_value
            payload["lookback"] = lookback

        if filters:
            payload["filters"] = filters
        if group_bys:
            payload["groupBys"] = group_bys

        print(f"[BIGEYE API DEBUG] Creating metric: {payload}", file=sys.stderr)

        return await self.make_request(
            "/api/v1/metrics",
            method="POST",
            json_data=payload,
        )

    async def list_tags(
        self,
        search: Optional[str] = None,
        page_size: int = 50,
        page_cursor: Optional[str] = None,
    ) -> Dict[str, Any]:
        """List workspace tags via POST /api/v2/tags/fetch.

        Args:
            search: Optional search string to filter tags by name
            page_size: Number of tags per page (default 50)
            page_cursor: Cursor for pagination
        """
        payload: Dict[str, Any] = {
            "workspaceId": self.workspace_id,
            "pageSize": page_size,
        }
        if search:
            payload["search"] = search
        if page_cursor:
            payload["pageCursor"] = page_cursor

        return await self.make_request(
            "/api/v2/tags/fetch",
            method="POST",
            json_data=payload,
        )

    async def create_tag(
        self,
        name: str,
        color_hex: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Create a workspace tag via POST /api/v2/tags.

        Args:
            name: Tag display name (max 60 chars)
            color_hex: Optional hex color with # prefix (e.g. "#FF5733")
        """
        tag: Dict[str, Any] = {
            "name": name,
            "workspaceId": self.workspace_id,
        }
        if color_hex:
            tag["colorHex"] = color_hex

        return await self.make_request(
            "/api/v2/tags",
            method="POST",
            json_data={"tag": tag},
        )

    async def update_tag(
        self,
        tag_id: int,
        name: Optional[str] = None,
        color_hex: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Update a workspace tag via PUT /api/v2/tags/{id}.

        Args:
            tag_id: ID of the tag to update
            name: New tag name (optional)
            color_hex: New hex color with # prefix (optional)
        """
        tag: Dict[str, Any] = {"id": tag_id}
        if name:
            tag["name"] = name
        if color_hex:
            tag["colorHex"] = color_hex

        return await self.make_request(
            f"/api/v2/tags/{tag_id}",
            method="PUT",
            json_data={"tag": tag},
        )

    async def delete_tag(self, tag_id: int) -> Dict[str, Any]:
        """Delete a workspace tag via DELETE /api/v2/tags/{id}.

        Args:
            tag_id: ID of the tag to delete
        """
        return await self.make_request(
            f"/api/v2/tags/{tag_id}",
            method="DELETE",
        )

    async def tag_entity(
        self,
        tag_id: int,
        entity_id: int,
        entity_type: str,
    ) -> Dict[str, Any]:
        """Apply a workspace tag to an entity via POST /api/v2/tags/tag.

        Args:
            tag_id: ID of the workspace tag
            entity_id: ID of the entity to tag
            entity_type: Enum string e.g. TAGGABLE_ENTITY_TYPE_METRIC
        """
        return await self.make_request(
            "/api/v2/tags/tag",
            method="POST",
            json_data={
                "tag": {
                    "entityId": entity_id,
                    "entityType": entity_type,
                    "workspaceTag": {"id": tag_id},
                },
                "createTagIfDoesNotExist": False,
            },
        )

    async def untag_entity(
        self,
        tag_id: int,
        entity_id: int,
        entity_type: str,
    ) -> Dict[str, Any]:
        """Remove a workspace tag from an entity via POST /api/v2/tags/untag.

        Args:
            tag_id: ID of the workspace tag
            entity_id: ID of the entity to untag
            entity_type: Enum string e.g. TAGGABLE_ENTITY_TYPE_METRIC
        """
        return await self.make_request(
            "/api/v2/tags/untag",
            method="POST",
            json_data={
                "tag": {
                    "entityId": entity_id,
                    "entityType": entity_type,
                    "workspaceTag": {"id": tag_id},
                },
            },
        )

    async def get_entity_tags(
        self,
        entity_type: str,
        entity_id: int,
    ) -> Dict[str, Any]:
        """Get all tags on an entity via GET /api/v1/tags/{entity_type}/{entity_id}.

        Uses the v1 endpoint because v2 has no 'all tags on entity X' query.

        Args:
            entity_type: Enum string e.g. TAGGABLE_ENTITY_TYPE_METRIC
            entity_id: ID of the entity
        """
        return await self.make_request(
            f"/api/v1/tags/{entity_type}/{entity_id}",
        )

    async def list_glossary_terms(
        self,
        search: Optional[str] = None,
        statuses: Optional[List[str]] = None,
        owner_ids: Optional[List[int]] = None,
        page_size: int = 50,
        page_cursor: Optional[str] = None,
        sort_field: Optional[str] = None,
        sort_direction: Optional[str] = None,
    ) -> Dict[str, Any]:
        """List/search glossary terms via POST /api/v1/glossary-terms/fetch.

        This is a POST despite being a read, matching GlossaryTermResource.fetch.
        Workspace is resolved from the x-bigeye-workspace-id header, not the body.

        Args:
            search: Optional search string matched against term name + synonyms
            statuses: Optional list of GlossaryTermStatus enum names to filter by
            owner_ids: Optional list of owner user IDs to filter by
            page_size: Number of terms per page (default 50)
            page_cursor: Cursor for pagination
            sort_field: GlossaryTermSortField enum name (default GLOSSARY_TERM_SORT_FIELD_NAME)
            sort_direction: SortDirection enum name (default ascending)
        """
        payload: Dict[str, Any] = {"pageSize": page_size}
        if search:
            payload["search"] = search
        if statuses:
            payload["statuses"] = statuses
        if owner_ids:
            payload["ownerIds"] = owner_ids
        if page_cursor:
            payload["pageCursor"] = page_cursor
        if sort_field:
            payload["sortField"] = sort_field
        if sort_direction:
            payload["sortDirection"] = sort_direction

        return await self.make_request(
            "/api/v1/glossary-terms/fetch",
            method="POST",
            json_data=payload,
        )

    async def get_glossary_term(self, term_id: int) -> Dict[str, Any]:
        """Get a single glossary term via GET /api/v1/glossary-terms/{id}.

        Args:
            term_id: ID of the glossary term
        """
        return await self.make_request(f"/api/v1/glossary-terms/{term_id}")

    async def create_glossary_term(
        self,
        name: str,
        description: Optional[str] = None,
        synonyms: Optional[List[str]] = None,
        examples: Optional[str] = None,
        status: Optional[str] = None,
        owner_id: Optional[int] = None,
        steward_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Create a glossary term via POST /api/v1/glossary-terms.

        Args:
            name: Term name, unique per workspace (case-insensitive, among non-deleted terms)
            description: Optional markdown description
            synonyms: Optional list of synonym strings
            examples: Optional free-text examples
            status: Optional GlossaryTermStatus enum name (defaults to GLOSSARY_TERM_STATUS_DRAFT)
            owner_id: Optional owner user ID. Omit to default to the creating user; pass 0 for no owner.
            steward_id: Optional steward user ID
        """
        payload: Dict[str, Any] = {
            "workspaceId": self.workspace_id,
            "name": name,
        }
        if description is not None:
            payload["description"] = description
        if synonyms is not None:
            payload["synonyms"] = synonyms
        if examples is not None:
            payload["examples"] = examples
        if status:
            payload["status"] = status
        if owner_id is not None:
            payload["owner"] = {"id": owner_id}
        if steward_id is not None:
            payload["steward"] = {"id": steward_id}

        return await self.make_request(
            "/api/v1/glossary-terms",
            method="POST",
            json_data=payload,
        )

    async def update_glossary_term(
        self,
        term_id: int,
        name: Optional[str] = None,
        description: Optional[str] = None,
        synonyms: Optional[List[str]] = None,
        examples: Optional[str] = None,
        status: Optional[str] = None,
        owner_id: Optional[int] = None,
        steward_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Update a glossary term via PUT /api/v1/glossary-terms/{id}.

        Scalar fields are a full replacement, not a patch -- any field passed here
        overwrites the existing value entirely (synonyms is a full list replacement).
        Fields omitted (left None) are not sent, so the server leaves them unchanged.

        Args:
            term_id: ID of the term to update
            name: New name (optional)
            description: New markdown description (optional)
            synonyms: New full list of synonyms, replacing the existing list (optional)
            examples: New examples text (optional)
            status: New GlossaryTermStatus enum name (optional)
            owner_id: New owner user ID; pass 0 to clear (optional)
            steward_id: New steward user ID; pass 0 to clear (optional)
        """
        payload: Dict[str, Any] = {}
        if name is not None:
            payload["name"] = name
        if description is not None:
            payload["description"] = description
        if synonyms is not None:
            payload["synonyms"] = synonyms
        if examples is not None:
            payload["examples"] = examples
        if status:
            payload["status"] = status
        if owner_id is not None:
            payload["owner"] = {"id": owner_id}
        if steward_id is not None:
            payload["steward"] = {"id": steward_id}

        return await self.make_request(
            f"/api/v1/glossary-terms/{term_id}",
            method="PUT",
            json_data=payload,
        )

    async def delete_glossary_term(self, term_id: int) -> Dict[str, Any]:
        """Soft-delete a glossary term via DELETE /api/v1/glossary-terms/{id}.

        Also soft-deletes the term's entity links in the same transaction.

        Args:
            term_id: ID of the term to delete
        """
        return await self.make_request(
            f"/api/v1/glossary-terms/{term_id}",
            method="DELETE",
        )

    async def link_glossary_term_entities(
        self,
        term_id: int,
        entity_refs: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Link entities to a glossary term via POST /api/v1/glossary-terms/{id}/links.

        Upserts -- re-linking an already-linked pair is a no-op. Returns a per-ref
        result so partial failures (e.g. a nonexistent entity) are reportable.

        Args:
            term_id: ID of the glossary term
            entity_refs: List of {"entityType": "DATA_NODE_TYPE_...", "entityId": int} refs.
                Allowed entityType values: DATA_NODE_TYPE_SOURCE, DATA_NODE_TYPE_SCHEMA,
                DATA_NODE_TYPE_TABLE, DATA_NODE_TYPE_COLUMN.
        """
        return await self.make_request(
            f"/api/v1/glossary-terms/{term_id}/links",
            method="POST",
            json_data={"refs": entity_refs},
        )

    async def unlink_glossary_term_entities(
        self,
        term_id: int,
        entity_refs: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Unlink entities from a glossary term via DELETE /api/v1/glossary-terms/{id}/links.

        Args:
            term_id: ID of the glossary term
            entity_refs: List of {"entityType": "DATA_NODE_TYPE_...", "entityId": int} refs
        """
        return await self.make_request(
            f"/api/v1/glossary-terms/{term_id}/links",
            method="DELETE",
            json_data={"refs": entity_refs},
        )

    async def get_glossary_term_links(
        self,
        term_id: int,
        search: Optional[str] = None,
        page_cursor: Optional[str] = None,
        page_size: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Get entities linked to a glossary term via GET /api/v1/glossary-terms/{id}/links.

        Args:
            term_id: ID of the glossary term
            search: Optional search string to filter linked entities
            page_cursor: Cursor for pagination
            page_size: Number of links per page
        """
        params: Dict[str, Any] = {}
        if search:
            params["search"] = search
        if page_cursor:
            params["pageCursor"] = page_cursor
        if page_size:
            params["pageSize"] = page_size

        return await self.make_request(
            f"/api/v1/glossary-terms/{term_id}/links",
            params=params,
        )

    async def fetch_glossary_terms_for_entities(
        self,
        entity_refs: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Get glossary terms linked to one or more entities via POST /api/v1/glossary-terms/links/fetch.

        Batched asset-side reverse lookup: given entity refs, returns the terms linked
        to each one. Workspace is resolved from the header when not set on refs.

        Args:
            entity_refs: List of {"entityType": "DATA_NODE_TYPE_...", "entityId": int} refs
        """
        return await self.make_request(
            "/api/v1/glossary-terms/links/fetch",
            method="POST",
            json_data={"refs": entity_refs},
        )

    async def list_catalog_attribute_definitions(self) -> Dict[str, Any]:
        """List the workspace's attribute definitions via GET /api/v1/catalog-attributes/definition.

        Workspace is resolved from the x-bigeye-workspace-id header.
        """
        return await self.make_request("/api/v1/catalog-attributes/definition")

    async def get_catalog_attributes_bulk(
        self,
        entity_refs: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Get the attributes of up to 1000 entities via POST /api/v1/catalog-attributes/get/bulk.

        Entities that don't exist or that the caller can't view are left out of the
        response rather than reported as errors.

        Args:
            entity_refs: List of {"entityType": "CATALOG_ENTITY_TYPE_...", "entityId": int} refs
        """
        return await self.make_request(
            "/api/v1/catalog-attributes/get/bulk",
            method="POST",
            json_data={"entities": entity_refs},
        )

    async def _check_catalog_attribute_merge(self, entity_ref: Dict[str, Any]) -> Dict[str, Any]:
        """Check that set/bulk honors ``merge``. Returns {} if so, otherwise an error dict.

        Bigeye before 2.102.0 ignores the unknown ``merge`` field and replaces instead,
        deleting every attribute the request doesn't list. No endpoint reports the version,
        so this sends an entry every version rejects before touching the entity: only merge
        mode checks for blank keys, and other versions stop at the overlong one.
        """
        result = await self.make_request(
            "/api/v1/catalog-attributes/set/bulk",
            method="POST",
            json_data={
                "entities": [
                    {**entity_ref, "attributes": [{"key": "", "value": ""}, {"key": "x" * 251, "value": ""}]}
                ],
                "merge": True,
            },
        )
        if result.get("error"):
            return result
        reasons = [f.get("reason") or "" for f in result.get("failures", [])]
        if len(reasons) == 1 and "blank" in reasons[0].lower():
            return {}
        return {
            "error": True,
            "message": (
                "This Bigeye version can't update individual catalog attributes without replacing "
                "all of them (needs 2.102.0 or later). Nothing was changed."
            ),
        }

    async def merge_catalog_attributes(
        self,
        entity_refs: List[Dict[str, Any]],
        attributes: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Set attributes on up to 100 entities, keeping their others, via POST /api/v1/catalog-attributes/set/bulk.

        Each entity succeeds or fails on its own; see ``failures`` in the response.

        Args:
            entity_refs: List of {"entityType": "CATALOG_ENTITY_TYPE_...", "entityId": int} refs
            attributes: List of {"key": ..., "value": str} or, for people attributes,
                {"key": ..., "principalValues": [PrincipalRef]}
        """
        unsupported = await self._check_catalog_attribute_merge(entity_refs[0])
        if unsupported:
            return unsupported
        result = await self.make_request(
            "/api/v1/catalog-attributes/set/bulk",
            method="POST",
            json_data={
                "entities": [{**ref, "attributes": attributes} for ref in entity_refs],
                "merge": True,
            },
        )
        if result.get("error") and "status_code" not in result:
            # No response, e.g. a timeout. Entities commit one by one, so some may be done.
            result["message"] += ". Some changes may have been applied; read the attributes to check."
        return result

    async def search_lineage_v2(
        self,
        search_string: str,
        workspace_id: Optional[int] = None,
        limit: int = 100
    ) -> Dict[str, Any]:
        """Search for lineage nodes using the v2 search API.
        
        This uses Bigeye's path-based search format where you can search using:
        - warehouse/schema/table/column format
        - Partial names with wildcards (*)
        - Individual component names
        
        Args:
            search_string: Search string in path format (e.g., "SNOWFLAKE/SALES/ORDERS")
            workspace_id: The workspace ID to search in
            limit: Maximum number of results (default: 100)
            
        Returns:
            Dictionary containing search results with node details
            
        Examples:
            - "SNOWFLAKE/SALES" - Find all objects in SNOWFLAKE.SALES schema
            - "*/ORDERS" - Find all ORDERS tables across any schema
            - "CUSTOMER*" - Find all objects starting with CUSTOMER
            - "PROD_REPL/DIM_CUSTOMER/CUSTOMER_ID" - Find specific column
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        print(f"[BIGEYE API DEBUG] === search_lineage_v2 called ===", file=sys.stderr)
        print(f"[BIGEYE API DEBUG] Parameters:", file=sys.stderr)
        print(f"[BIGEYE API DEBUG]   search_string: '{search_string}' (type: {type(search_string)})", file=sys.stderr)
        print(f"[BIGEYE API DEBUG]   workspace_id: {workspace_id} (type: {type(workspace_id)})", file=sys.stderr)
        print(f"[BIGEYE API DEBUG]   limit: {limit} (type: {type(limit)})", file=sys.stderr)
        
        # Ensure workspace_id is an integer
        try:
            workspace_id = int(workspace_id)
            print(f"[BIGEYE API DEBUG] Converted workspace_id to int: {workspace_id}", file=sys.stderr)
        except Exception as e:
            print(f"[BIGEYE API DEBUG] ERROR converting workspace_id: {e}", file=sys.stderr)
            return {
                "error": True,
                "message": f"Invalid workspace_id: {workspace_id} - must be an integer"
            }
        
        payload = {
            "search": search_string,
            "workspaceId": workspace_id,
            "limit": limit
        }
        
        print(f"[BIGEYE API DEBUG] Created payload:", file=sys.stderr)
        print(f"[BIGEYE API DEBUG]   {payload}", file=sys.stderr)
        print(f"[BIGEYE API DEBUG] Payload keys: {list(payload.keys())}", file=sys.stderr)
        print(f"[BIGEYE API DEBUG] Calling make_request with:", file=sys.stderr)
        print(f"[BIGEYE API DEBUG]   path: /api/v2/lineage/search", file=sys.stderr)
        print(f"[BIGEYE API DEBUG]   method: POST", file=sys.stderr)
        print(f"[BIGEYE API DEBUG]   json_data: {payload}", file=sys.stderr)
        
        return await self.make_request(
            "/api/v2/lineage/search",
            method="POST",
            json_data=payload
        )

    async def fetch_data_classes(
        self,
        workspace_id: Optional[int] = None,
        search: Optional[str] = None,
        sensitivities: Optional[List[str]] = None,
        page_size: Optional[int] = None,
        page_cursor: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Fetch data classification categories via POST /api/v1/sds/data-class/fetch.

        Args:
            workspace_id: The workspace ID
            search: Optional search string to filter by name
            sensitivities: Optional list of sensitivity level filters
            page_size: Optional number of results per page
            page_cursor: Optional pagination cursor
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload: Dict[str, Any] = {
            "workspaceId": workspace_id,
        }
        if search:
            payload["search"] = search
        if sensitivities:
            payload["sensitivities"] = sensitivities
        if page_size is not None:
            payload["pageSize"] = page_size
        if page_cursor:
            payload["pageCursor"] = page_cursor

        return await self.make_request(
            "/api/v1/sds/data-class/fetch",
            method="POST",
            json_data=payload,
        )

    async def fetch_scan_findings(
        self,
        workspace_id: Optional[int] = None,
        table_ids: Optional[List[int]] = None,
        column_ids: Optional[List[int]] = None,
        data_class_ids: Optional[List[int]] = None,
        sensitivities: Optional[List[str]] = None,
        positive_or_negative_findings: Optional[str] = None,
        search: Optional[str] = None,
        page_size: Optional[int] = None,
        page_cursor: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Fetch aggregate scan findings via POST /api/v1/sds/scan-job/findings/aggregate.

        Args:
            workspace_id: The workspace ID
            table_ids: Optional list of table IDs to filter by
            column_ids: Optional list of column IDs to filter by
            data_class_ids: Optional list of data class IDs to filter by
            sensitivities: Optional list of sensitivity level filters
            positive_or_negative_findings: Optional "TRUE" or "FALSE" to filter findings
            search: Optional search string to filter results
            page_size: Optional number of results per page
            page_cursor: Optional pagination cursor
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload: Dict[str, Any] = {
            "workspaceId": workspace_id,
        }
        if table_ids:
            payload["tableIds"] = table_ids
        if column_ids:
            payload["columnIds"] = column_ids
        if data_class_ids:
            payload["dataClassIds"] = data_class_ids
        if sensitivities:
            payload["sensitivities"] = sensitivities
        if positive_or_negative_findings:
            payload["positiveOrNegativeFindings"] = positive_or_negative_findings
        if search:
            payload["search"] = search
        if page_size is not None:
            payload["pageSize"] = page_size
        if page_cursor:
            payload["pageCursor"] = page_cursor

        return await self.make_request(
            "/api/v1/sds/scan-job/findings/aggregate",
            method="POST",
            json_data=payload,
        )

    async def fetch_snapshot_findings(
        self,
        workspace_id: Optional[int] = None,
        table_ids: Optional[List[int]] = None,
        column_ids: Optional[List[int]] = None,
        schema_ids: Optional[List[int]] = None,
        source_ids: Optional[List[int]] = None,
        scan_job_ids: Optional[List[int]] = None,
        scan_run_ids: Optional[List[int]] = None,
        classifier_ids: Optional[List[int]] = None,
        data_class_ids: Optional[List[int]] = None,
        sensitivities: Optional[List[str]] = None,
        positive_or_negative_findings: Optional[str] = None,
        page_size: Optional[int] = None,
        page_cursor: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Fetch snapshot scan findings via POST /api/v1/sds/scan-job/findings/snapshot.

        Unlike aggregate findings (current state across all runs), snapshot findings
        show results from specific scan runs.
        """
        workspace_id = self._resolve_workspace_id(workspace_id)
        payload: Dict[str, Any] = {"workspaceId": workspace_id}
        if table_ids:
            payload["tableIds"] = table_ids
        if column_ids:
            payload["columnIds"] = column_ids
        if schema_ids:
            payload["schemaIds"] = schema_ids
        if source_ids:
            payload["sourceIds"] = source_ids
        if scan_job_ids:
            payload["scanJobIds"] = scan_job_ids
        if scan_run_ids:
            payload["scanRunIds"] = scan_run_ids
        if classifier_ids:
            payload["classifierIds"] = classifier_ids
        if data_class_ids:
            payload["dataClassIds"] = data_class_ids
        if sensitivities:
            payload["sensitivities"] = sensitivities
        if positive_or_negative_findings:
            payload["positiveOrNegativeFindings"] = positive_or_negative_findings
        if page_size is not None:
            payload["pageSize"] = page_size
        if page_cursor:
            payload["pageCursor"] = page_cursor

        return await self.make_request(
            "/api/v1/sds/scan-job/findings/snapshot",
            method="POST",
            json_data=payload,
        )