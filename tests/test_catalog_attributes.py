"""Catalog attribute tools, called through the MCP server with the Bigeye API faked."""
import json

import httpx
import pytest

import bigeye_api
import server
from bigeye_api import BigeyeAPIClient


@pytest.fixture
def api(monkeypatch):
    """Fake the Bigeye API. Set api.reply to (status, body); requests land in api.requests."""

    class Api:
        reply = (200, {})
        requests = []

    fake = Api()
    fake.requests = []
    fake.respond = lambda request: fake.reply

    def handle(request):
        fake.requests.append(request)
        status, body = fake.respond(request)
        return httpx.Response(status, json=body)

    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        bigeye_api.httpx,
        "AsyncClient",
        lambda **kw: real_client(transport=httpx.MockTransport(handle), **kw),
    )
    client = BigeyeAPIClient(api_url="https://bigeye.test", api_key="k", workspace_id=7)
    monkeypatch.setattr(server, "get_api_client", lambda: client)
    return fake


async def call(name, **args):
    content = await server.mcp.call_tool(name, args)
    blocks = content[0] if isinstance(content, tuple) else content
    return json.loads(blocks[0].text)


@pytest.mark.asyncio
async def test_reads_attributes_and_reports_omitted_entities(api):
    api.reply = (200, {"responses": [{
        "entityType": "CATALOG_ENTITY_TYPE_DATASET",
        "entityId": "12",  # int64 as protobuf JSON
        "attributes": [
            {"key": "bigeye.owner", "value": "", "type": "CATALOG_ATTRIBUTE_TYPE_PEOPLE",
             "displayName": "Owner", "principalValues": [
                 {"user": {"id": 3, "displayName": "Ada"}},
                 {"group": {"id": 4, "displayName": "Data Eng"}},
                 {"email": "x@example.com"}]},
            {"key": "bigeye.certification", "value": "Certified",
             "type": "CATALOG_ATTRIBUTE_TYPE_SINGLE_SELECT", "displayName": "Certification"},
            {"key": "legacy", "value": "abc"},
        ],
    }]})

    result = await call("get_catalog_attributes", entity_type="table", entity_ids=[12, 99, 12])

    request = api.requests[0]
    assert (request.method, request.url.path) == ("POST", "/api/v1/catalog-attributes/get/bulk")
    assert request.headers["x-bigeye-workspace-id"] == "7"
    assert json.loads(request.content) == {"entities": [
        {"entityType": "CATALOG_ENTITY_TYPE_DATASET", "entityId": 12},
        {"entityType": "CATALOG_ENTITY_TYPE_DATASET", "entityId": 99},
    ]}
    assert result["not_found_or_no_access"] == [99]
    assert result["entities"] == [{"entity_id": 12, "attributes": [
        {"key": "bigeye.owner", "display_name": "Owner", "type": "PEOPLE", "value": [
            {"type": "user", "id": 3, "name": "Ada"},
            {"type": "group", "id": 4, "name": "Data Eng"},
            {"type": "email", "email": "x@example.com"}]},
        {"key": "bigeye.certification", "display_name": "Certification",
         "type": "SINGLE_SELECT", "value": "Certified"},
        {"key": "legacy", "display_name": None, "type": None, "value": "abc"},
    ]}]


@pytest.mark.asyncio
async def test_entity_without_attributes_is_not_reported_missing(api):
    api.reply = (200, {"responses": [{"entityId": 5}]})
    result = await call("get_catalog_attributes", entity_type="COLUMN", entity_ids=[5])
    assert result["entities"] == [{"entity_id": 5, "attributes": []}]
    assert "not_found_or_no_access" not in result


@pytest.mark.asyncio
async def test_pending_change_is_kept_apart_from_the_current_value(api):
    api.reply = (200, {"responses": [{"entityId": 5, "attributes": [
        {"key": "bigeye.certification", "value": "Draft",
         "type": "CATALOG_ATTRIBUTE_TYPE_SINGLE_SELECT",
         "pendingChangeApproval": {"proposedValue": "Certified", "issueId": 88,
                                   "requestedBy": {"id": 3, "displayName": "Ada"}}},
        # A proposed first value: no current value or type.
        {"key": "bigeye.owner", "pendingChangeApproval": {
            "proposedValue": '["user:3"]',
            "proposedPrincipalValues": [{"user": {"id": 3, "displayName": "Ada"}}]}},
    ]}]})
    result = await call("get_catalog_attributes", entity_type="TABLE", entity_ids=[5])
    certification, owner = result["entities"][0]["attributes"]
    assert certification["value"] == "Draft"
    assert certification["pending_change"] == {
        "proposed_value": "Certified", "requested_by": "Ada", "issue_id": 88}
    assert owner["value"] is None
    assert owner["pending_change"]["proposed_value"] == [{"type": "user", "id": 3, "name": "Ada"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("args", [
    {"entity_type": "METRIC", "entity_ids": [1]},
    {"entity_type": "TABLE", "entity_ids": []},
    {"entity_type": "TABLE", "entity_ids": list(range(1, 1002))},
], ids=["bad type", "no ids", "too many ids"])
async def test_invalid_input_makes_no_request(api, args):
    assert "error" in await call("get_catalog_attributes", **args)
    assert api.requests == []


@pytest.mark.asyncio
async def test_lists_definitions(api):
    api.reply = (200, {"definitions": [
        {"id": "1", "key": "trust", "type": "CATALOG_ATTRIBUTE_TYPE_SINGLE_SELECT",
         "displayName": "Trust", "allowedValues": ["Gold", "Bronze"], "targetValues": ["Gold"],
         "semanticRole": "CATALOG_ATTRIBUTE_SEMANTIC_ROLE_CERTIFICATION",
         "showsOnNodeTypes": ["DATA_NODE_TYPE_TABLE"], "requiresApproval": True},
        {"id": "2", "key": "notes", "type": "CATALOG_ATTRIBUTE_TYPE_TEXT",
         "semanticRole": "CATALOG_ATTRIBUTE_SEMANTIC_ROLE_UNSPECIFIED"},
    ]})
    result = await call("list_catalog_attribute_definitions")
    assert api.requests[0].url.path == "/api/v1/catalog-attributes/definition"
    trust, notes = result["definitions"]
    assert trust["semantic_role"] == "CERTIFICATION"
    assert trust["target_values"] == ["Gold"]
    assert trust["applies_to"] == ["TABLE"]
    assert trust["requires_approval"] is True
    assert notes["semantic_role"] is None
    assert notes["applies_to"] == []


@pytest.mark.asyncio
@pytest.mark.parametrize("name,args", [
    ("list_catalog_attribute_definitions", {}),
    ("get_catalog_attributes", {"entity_type": "TABLE", "entity_ids": [1]}),
])
async def test_api_errors_are_surfaced(api, name, args):
    api.reply = (403, {"message": "denied"})
    result = await call(name, **args)
    assert "403" in result["error"]


CERT = {"key": "bigeye.certification", "displayName": "Certification",
        "type": "CATALOG_ATTRIBUTE_TYPE_SINGLE_SELECT", "allowedValues": ["Certified", "Draft"]}
DEFINITIONS = [
    CERT,
    {"key": "bigeye.owner", "displayName": "Owner", "type": "CATALOG_ATTRIBUTE_TYPE_PEOPLE"},
    {"key": "bigeye.critical_data_element", "type": "CATALOG_ATTRIBUTE_TYPE_BOOLEAN"},
    {"key": "regions", "type": "CATALOG_ATTRIBUTE_TYPE_MULTI_SELECT"},
    {"key": "tier", "type": "CATALOG_ATTRIBUTE_TYPE_NUMBER"},
]


@pytest.fixture
def backend(api):
    """A fake that validates like the backend, with or without merge support, and stores writes."""

    class Backend:
        supports_merge = True
        stored = {}
        denied = set()
        probe_status = 200

    fake = Backend()
    fake.stored = {}

    def respond(request):
        if request.method == "GET":
            return 200, {"definitions": DEFINITIONS}
        if fake.probe_status != 200:
            return fake.probe_status, {"message": "nope"}
        body = json.loads(request.content)
        merge = body.get("merge") and fake.supports_merge
        out = {"successes": [], "failures": [], "mergeResults": []}
        for entity in body["entities"]:
            ref = {"entityType": entity["entityType"], "entityId": str(entity["entityId"])}
            keys = [a["key"] for a in entity["attributes"]]
            reason = None
            if merge and any(not k.strip() for k in keys):
                reason = "Keys must not be blank."
            elif any(len(k) > 250 for k in keys):
                reason = "Keys must be less than 250 characters."
            elif entity["entityId"] in fake.denied:
                reason = "Entity not found or not accessible."
            if reason:
                out["failures"].append({"entity": ref, "reason": reason})
                continue
            rows = fake.stored.setdefault(entity["entityId"], {})
            if not merge:
                rows.clear()
            rows.update({a["key"]: a for a in entity["attributes"]})
            out["successes"].append({**ref, "attributes": list(rows.values())})
            if merge:
                out["mergeResults"].append({"entity": ref, "attributesChanged": len(keys)})
        return 200, out

    api.respond = respond
    fake.api = api
    return fake


async def set_attributes(attributes, ids=(1,), entity_type="TABLE"):
    return await call(
        "set_catalog_attributes", entity_type=entity_type, entity_ids=list(ids), attributes=attributes)


@pytest.mark.asyncio
async def test_set_keeps_other_attributes_and_reports_each_entity(backend):
    backend.stored = {1: {"notes": {"key": "notes", "value": "keep me"}}}
    backend.denied = {2}
    result = await set_attributes({"Bigeye.Certification": "Certified"}, ids=[1, 2])

    assert backend.stored[1]["notes"]["value"] == "keep me"
    assert result["failed"] == [{"entity_id": 2, "reason": "Entity not found or not accessible."}]
    [ok] = result["succeeded"]
    assert (ok["entity_id"], ok["attributes_changed"]) == (1, 1)
    assert [(a["key"], a["value"]) for a in ok["attributes"]] == [("bigeye.certification", "Certified")]


@pytest.mark.asyncio
async def test_set_never_writes_to_a_server_without_merge(backend):
    backend.supports_merge = False
    before = {"notes": {"key": "notes", "value": "keep me"}}
    backend.stored = {1: dict(before)}
    result = await set_attributes({"bigeye.certification": "Certified"})
    assert result["error"].startswith("This Bigeye version")
    assert backend.stored == {1: before}


@pytest.mark.asyncio
async def test_set_stops_when_the_merge_check_fails(backend):
    backend.probe_status = 403
    assert "403" in (await set_attributes({"bigeye.certification": "Certified"}))["error"]
    assert len(backend.api.requests) == 2  # definitions, then the check
    assert backend.stored == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("key,value,sent", [
    ("bigeye.critical_data_element", True, {"value": "true"}),
    ("bigeye.critical_data_element", False, {"value": "false"}),
    ("tier", 0, {"value": "0"}),
    ("regions", ["EU", "US"], {"value": '["EU", "US"]'}),
    ("bigeye.owner", [], {"principalValues": []}),
    ("bigeye.owner",
     [{"type": "user", "id": 3, "name": "Ada"}, {"type": "group", "id": "4"}, "x@example.com"],
     {"principalValues": [{"user": {"id": 3}}, {"group": {"id": 4}}, {"email": "x@example.com"}]}),
])
async def test_set_encodes_each_type(backend, key, value, sent):
    result = await set_attributes({key: value})
    assert result["failed"] == []
    assert backend.stored[1][key] == {"key": key, **sent}


@pytest.mark.asyncio
@pytest.mark.parametrize("attributes", [
    {},
    {"certfication": "Certified"},
    {"bigeye.certification": None},
    {"bigeye.certification": " "},
    {"bigeye.owner": ["Ada"]},
    {"bigeye.certification": "Certified", "bigeye.owner": [{"type": "user"}]},
])
async def test_set_rejects_bad_attributes_without_writing(backend, attributes):
    assert "error" in await set_attributes(attributes)
    assert all(r.method == "GET" for r in backend.api.requests)


@pytest.mark.asyncio
async def test_set_suggests_the_key_for_a_display_name(backend):
    result = await set_attributes({"Certification": "Certified"})
    assert result["did_you_mean"] == ["bigeye.certification"]


@pytest.mark.asyncio
async def test_set_rejects_more_than_100_entities(backend):
    assert "error" in await set_attributes({"tier": 1}, ids=range(1, 102))
    assert backend.api.requests == []


@pytest.mark.asyncio
async def test_set_timeout_says_changes_may_have_applied(backend):
    respond = backend.api.respond

    def time_out_on_write(request):
        if len(backend.api.requests) == 3:  # after definitions and the merge check
            raise httpx.ReadTimeout("slow", request=request)
        return respond(request)

    backend.api.respond = time_out_on_write
    assert "may have been applied" in (await set_attributes({"tier": 1}))["error"]
