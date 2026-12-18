"""update_metric and delete_metric: request shapes and result reporting, with the API faked."""
import copy
import os

os.environ.setdefault("MCP_TRANSPORT", "streamable-http")
os.environ.setdefault("BIGEYE_TELEMETRY", "false")

import pytest  # noqa: E402

import bigeye_api  # noqa: E402
import server  # noqa: E402
from request_credentials import current_credentials  # noqa: E402

NOT_FOUND = {"error": True, "status_code": 404, "message": ""}
NO_CONTENT = {"raw_response": "", "status_code": 204}

METRIC = {
    "id": 42,
    "scheduleFrequency": {"intervalType": "MINUTES_TIME_INTERVAL_TYPE", "intervalValue": 0},
    "filters": ["status = 'open'"],
    "groupBys": ["region"],
    "thresholds": [{"autoThreshold": {"sensitivity": "AUTOTHRESHOLD_SENSITIVITY_NARROW"}}],
    "warehouseId": 7,
    "datasetId": 9,
    "metricType": {"predefinedMetric": {"metricName": "COUNT_ROWS"}},
    "lookback": {"intervalType": "DAYS_TIME_INTERVAL_TYPE", "intervalValue": 2},
    "lookbackType": "DATA_TIME_LOOKBACK_TYPE",
    "metricCreationState": "METRIC_CREATION_STATE_MANUAL",
    "name": "Row count",
    "description": "",
    "metricSchedule": {
        "scheduleFrequency": {"intervalType": "MINUTES_TIME_INTERVAL_TYPE", "intervalValue": 0}
    },
}


@pytest.fixture
def api(monkeypatch):
    """Route make_request by (method, path) to queued responses and record every call."""
    routes = {}
    calls = []

    async def fake(self, path, method="GET", params=None, json_data=None, timeout=120.0):
        calls.append((method, path, copy.deepcopy(json_data)))
        queue = routes.get((method, path))
        if not queue:
            raise AssertionError(f"unexpected request {method} {path}")
        return queue.pop(0) if len(queue) > 1 else queue[0]

    def route(method, path, *responses):
        routes[(method, path)] = list(responses)

    monkeypatch.setattr(bigeye_api.BigeyeAPIClient, "make_request", fake)
    token = current_credentials.set({"api_key": "k", "workspace_id": 1, "url": "https://x"})
    try:
        yield route, calls
    finally:
        current_credentials.reset(token)


def _posted(calls):
    return [body for method, path, body in calls if method == "POST" and path == "/api/v1/metrics"]


@pytest.mark.asyncio
async def test_update_requires_a_field(api):
    _, calls = api
    result = await server.update_metric(metric_id=42)
    assert "No fields to update" in result["error"]
    assert calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"schedule_frequency_hours": 6, "named_schedule_id": 3}, "not both"),
        ({"schedule_frequency_hours": 0}, "at least 1"),
        ({"lookback_interval_value": 0}, "at least 1"),
        ({"lookback_type": "SOMETIMES"}, "Invalid lookback_type"),
        ({"lookback_interval_type": "WEEKS"}, "Invalid lookback_interval_type"),
    ],
)
async def test_update_rejects_bad_arguments_without_calling_the_api(api, kwargs, expected):
    _, calls = api
    result = await server.update_metric(metric_id=42, **kwargs)
    assert expected in result["error"]
    assert calls == []


@pytest.mark.asyncio
async def test_update_sends_the_full_configuration_with_changes_applied(api):
    route, calls = api
    route("GET", "/api/v1/metrics/42", METRIC)
    route("POST", "/api/v1/metrics", {**METRIC, "name": "Orders row count"})

    result = await server.update_metric(
        metric_id=42,
        name="Orders row count",
        filters=[],
        lookback_type="clock_time",
        schedule_frequency_hours=6,
    )

    assert result["success"] is True, result
    assert result["updated_fields"] == ["name", "lookback_type", "filters", "schedule_frequency_hours"]
    [body] = _posted(calls)
    hours = {"intervalType": "HOURS_TIME_INTERVAL_TYPE", "intervalValue": 6}
    assert body == {
        **METRIC,
        "name": "Orders row count",
        "filters": [],
        "lookbackType": "CLOCK_TIME_LOOKBACK_TYPE",
        "scheduleFrequency": hours,
        "metricSchedule": {"scheduleFrequency": hours},
    }


@pytest.mark.asyncio
async def test_update_to_a_named_schedule_drops_the_frequency(api):
    route, calls = api
    route("GET", "/api/v1/metrics/42", METRIC)
    route("POST", "/api/v1/metrics", METRIC)

    await server.update_metric(metric_id=42, named_schedule_id=3)

    [body] = _posted(calls)
    assert "scheduleFrequency" not in body
    assert body["metricSchedule"] == {"namedSchedule": {"id": 3}}


@pytest.mark.asyncio
async def test_update_lookback_value_keeps_the_interval_type(api):
    route, calls = api
    route("GET", "/api/v1/metrics/42", METRIC)
    route("POST", "/api/v1/metrics", METRIC)

    await server.update_metric(metric_id=42, lookback_interval_value=7)

    [body] = _posted(calls)
    assert body["lookback"] == {"intervalType": "DAYS_TIME_INTERVAL_TYPE", "intervalValue": 7}
    assert body["lookbackType"] == METRIC["lookbackType"]


@pytest.mark.asyncio
async def test_update_of_a_missing_metric_saves_nothing(api):
    route, calls = api
    route("GET", "/api/v1/metrics/42", NOT_FOUND)

    result = await server.update_metric(metric_id=42, name="x")

    assert result == {"error": "Metric 42 not found"}
    assert _posted(calls) == []


@pytest.mark.asyncio
async def test_update_surfaces_an_api_rejection(api):
    route, _ = api
    route("GET", "/api/v1/metrics/42", METRIC)
    route("POST", "/api/v1/metrics", {"error": True, "status_code": 403, "message": "Access denied"})

    result = await server.update_metric(metric_id=42, name="x")

    assert result == {"error": "API error (status 403): Access denied"}


@pytest.mark.asyncio
async def test_delete_reports_deleted_rejected_and_missing_metrics(api):
    route, calls = api
    route("GET", "/api/v1/metrics/1", {**METRIC, "id": 1, "name": "manual"}, NOT_FOUND)
    route("DELETE", "/api/v1/metrics/1", NO_CONTENT)
    autometric = {**METRIC, "id": 2, "name": "freshness",
                  "metricCreationState": "METRIC_CREATION_STATE_AUTOMATIC_SETUP"}
    route("GET", "/api/v1/metrics/2", autometric,
          {**autometric, "metricCreationState": "METRIC_CREATION_STATE_REJECTED_AUTO"})
    route("DELETE", "/api/v1/metrics/2", NO_CONTENT)
    route("GET", "/api/v1/metrics/3", NOT_FOUND)

    result = await server.delete_metric(metric_ids=[1, 2, 3, 1])

    assert result["deleted"] == [{"metric_id": 1, "name": "manual"}]
    assert result["rejected"] == [{"metric_id": 2, "name": "freshness"}]
    assert result["failed"] == [{"metric_id": 3, "reason": "Metric not found"}]
    assert result["success"] is False
    assert [path for method, path, _ in calls if method == "DELETE"] == [
        "/api/v1/metrics/1",
        "/api/v1/metrics/2",
    ]


@pytest.mark.asyncio
async def test_delete_surfaces_an_api_rejection(api):
    route, _ = api
    route("GET", "/api/v1/metrics/5", {**METRIC, "id": 5})
    route("DELETE", "/api/v1/metrics/5",
          {"error": True, "status_code": 400, "message": "Cannot delete a metric from BigConfig."})

    result = await server.delete_metric(metric_ids=[5])

    assert result["failed"] == [{
        "metric_id": 5,
        "name": "Row count",
        "reason": "API error (status 400): Cannot delete a metric from BigConfig.",
    }]
    assert result["success"] is False


@pytest.mark.asyncio
async def test_delete_all_succeeding_reports_success(api):
    route, _ = api
    route("GET", "/api/v1/metrics/1", {**METRIC, "id": 1}, NOT_FOUND)
    route("DELETE", "/api/v1/metrics/1", NO_CONTENT)

    result = await server.delete_metric(metric_ids=[1])

    assert result["success"] is True
    assert "error" not in result


@pytest.mark.asyncio
@pytest.mark.parametrize("ids", [[], list(range(1, 102))])
async def test_delete_rejects_empty_or_oversized_requests(api, ids):
    _, calls = api
    result = await server.delete_metric(metric_ids=ids)
    assert "error" in result
    assert calls == []


@pytest.mark.asyncio
async def test_create_metric_still_validates_lookback(api):
    _, calls = api
    result = await server.create_metric(
        table_name="orders", metric_type="COUNT_ROWS", lookback_type="SOMETIMES"
    )
    assert "Invalid lookback_type" in result["error"]
    assert calls == []


def _batch_bodies(calls):
    return [body for method, path, body in calls if method == "PUT" and path == "/api/v1/metrics/batch"]


@pytest.mark.asyncio
async def test_bulk_update_sends_only_the_requested_changes(api):
    route, calls = api
    route("PUT", "/api/v1/metrics/batch", {"successfulMetricIds": [1, 2], "failedMetricEdits": []})

    result = await server.bulk_update_metrics(
        metric_ids=[1, 2, 1], schedule_frequency_hours=24, lookback_interval_value=3,
        filters=["amount > 0"],
    )

    assert result["success"] is True, result
    assert result["updated_metric_ids"] == [1, 2]
    [body] = _batch_bodies(calls)
    assert body == {
        "metricIds": [1, 2],
        "metricConfiguration": {
            "metricType": {},
            "lookback": {"intervalType": "DAYS_TIME_INTERVAL_TYPE", "intervalValue": 3},
            "filters": ["amount > 0"],
            "metricSchedule": {
                "scheduleFrequency": {"intervalType": "HOURS_TIME_INTERVAL_TYPE", "intervalValue": 24}
            },
        },
    }


@pytest.mark.asyncio
async def test_bulk_update_reports_companions_and_failures(api):
    route, _ = api
    route("PUT", "/api/v1/metrics/batch", {
        "successfulMetricIds": ["1", "8"],
        "failedMetricEdits": [{"metricId": "2", "reason": "Cannot edit a metric from Bigconfig"}],
    })

    result = await server.bulk_update_metrics(metric_ids=[1, 2], named_schedule_id=4)

    assert result["updated_metric_ids"] == [1]
    assert result["companion_metric_ids"] == [8]
    assert result["failed"] == [{"metric_id": 2, "reason": "Cannot edit a metric from Bigconfig"}]
    assert result["success"] is False
    assert "1 failed" in result["error"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"metric_ids": []}, "at least one metric ID"),
        ({"metric_ids": list(range(1, 102)), "description": "x"}, "Too many metrics"),
        ({"metric_ids": [1]}, "No fields to update"),
        ({"metric_ids": [1], "filters": []}, "cannot be empty"),
        ({"metric_ids": [1], "description": ""}, "cannot be empty"),
        ({"metric_ids": [1], "schedule_frequency_hours": 2, "named_schedule_id": 3}, "not both"),
    ],
)
async def test_bulk_update_rejects_bad_arguments_without_calling_the_api(api, kwargs, expected):
    _, calls = api
    result = await server.bulk_update_metrics(**kwargs)
    assert expected in result["error"]
    assert calls == []


@pytest.mark.asyncio
async def test_update_timeout_warns_that_the_change_may_still_apply(api):
    route, _ = api
    route("GET", "/api/v1/metrics/42", METRIC)
    route("POST", "/api/v1/metrics", {"error": True, "message": "Request timed out after 300.0 seconds"})

    result = await server.update_metric(metric_id=42, filters=["x > 1"])

    assert "timed out" in result["error"]
    assert "may still apply" in result["hint"]
