import asyncio, json
from engine_project.agent.telemetry import Resource, LogLine, MetricPoint, MetricInfo
from engine_project.agent.telemetry_tools import ListMetricsTool, DescribeResourceTool, DescribeResourceArgs, QueryLogsArgs, QueryLogsTool, GetMetricTool
from engine_project.agent.tools import ToolRegistry
from engine_project.agent.models import ToolCall
from datetime import datetime, timezone
import pytest 


# 1. The pretend data source. It only knows ONE resource: "orders-consumer".
class FakeSource:
    def __init__(self, metric_points=2):
        self.calls = []   # every call the tools make, so tests can check what was passed
        self.metric_points = metric_points

    async def describe_resource(self, scenario_id, resource_id):
        if resource_id == "orders-consumer":
            return Resource(resource_id="orders-consumer", kind="lambda", config={"retries": 3})
        return None

    async def query_logs(self, scenario_id, start, end, filter, level, limit):
        
        T0 = datetime(2026, 3, 10, 14, 0, tzinfo=timezone.utc)
        self.calls.append(("query_logs", scenario_id, filter, level, limit))
        all_lines = [
            LogLine(ts=T0, source="orders-consumer", level="ERROR",
                    message=f"Failed to parse record {i}", fields={"shardId": "shard-b"})
            for i in range(5)
        ]
        return all_lines[:limit]

    async def get_metric(self, scenario_id, name, start, end, statistic, split_by_dimension, period_minutes):
        self.calls.append(("get_metric", scenario_id, name, statistic, split_by_dimension, period_minutes))
        T0 = datetime(2026, 3, 10, 14, 0, tzinfo=timezone.utc)
        return [
            MetricPoint(ts=T0, value=200.0 + i *10)
            for i in range(self.metric_points)
        ]

    async def list_metrics(self, scenario_id):
        self.calls.append(("list_metrics", scenario_id))
        return [
            MetricInfo(name="IteratorAge", dimensions=["shard-a", "shard-b"]),
        ]

def test_describe_resource_unknown_id():
    tool = DescribeResourceTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id = "call_1",
        tool_name = "describe_resource",
        argument = '{"resource_id": "does-not-exist"}', # JSON text, like an LLM sends
    )

    result = asyncio.run(registry.run(call))

    # 5. Check the answer
    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "does-not-exist" in result.error_message

def test_describe_resource_known_id():
    tool = DescribeResourceTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id="call_1",
        tool_name="describe_resource",
        argument='{"resource_id": "orders-consumer"}',
    )

    result = asyncio.run(registry.run(call))
    assert result.ok is True
    data = json.loads(result.output)   
    assert data["resource_id"] == "orders-consumer"
    assert data["kind"] == "lambda"
    assert data["config"] == {"retries": 3}
   
#if the LLM asks for logs correctly does it get the log lines back ?
def test_query_logs_returns_lines():
    tool = QueryLogsTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id="call_3",
        tool_name="query_logs",
        argument=
        '{"start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z"}',
    )

    result = asyncio.run(registry.run(call))

    assert result.ok is True
    data = json.loads(result.output)
    assert len(data["lines"]) == 5
    assert data["lines"][0]["message"] == "Failed to parse record 0"
    assert data["truncated"] is False

def test_query_logs_rejects_limit_over_200():
    tool = QueryLogsTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id="call_3",
        tool_name="query_logs",
        argument=
        '{"start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z", "limit":500}',
    )

    result = asyncio.run(registry.run(call))

    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "limit" in result.error_message

def test_query_logs_truncated_when_limit_reached():
    tool = QueryLogsTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id="call_3",
        tool_name="query_logs",
        argument=
        '{"start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z", "limit":5}',
    )

    result = asyncio.run(registry.run(call))

    assert result.ok is True
    data = json.loads(result.output)
    assert len(data["lines"]) == 5
    assert data["truncated"] is True
    assert "oldest first" in data["note"]

def test_query_logs_not_truncated_below_limit():
    tool = QueryLogsTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id="call_3",
        tool_name="query_logs",
        argument=
        '{"start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z", "limit":10}',
    )

    result = asyncio.run(registry.run(call))
    assert result.ok is True
    data = json.loads(result.output)
    assert len(data["lines"]) == 5
    assert data["truncated"] is False
    assert "note" not in data

def test_get_metric_returns_points():
    tool = GetMetricTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool]) #find the tool

    call = ToolCall(
        provider_id = "call_3",
        tool_name = "get_metric",
        argument='{"name": "IteratorAge", "start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z"}'
    )

    result = asyncio.run(registry.run(call))
    assert result.ok is True
    data = json.loads(result.output)
    assert len(data) == 2
    assert data[0]["value"] == 200.0
    assert data[1]["value"] == 210.0

def test_get_metric_missing_required_fields():
    tool = GetMetricTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id = "call_3",
        tool_name = "get_metric",
        argument='{"name": "IteratorAge", "start": "2026-03-10T14:00:00Z"}'
    )

    result = asyncio.run(registry.run(call))
    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "end" in result.error_message

def test_get_metric_rejects_misspelled_field():
    tool = GetMetricTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id = "call_3",
        tool_name = "get_metric",
        argument='{"name": "IteratorAge", "start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z", "split_by_deimension":true}'
    )
    result = asyncio.run(registry.run(call))
    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "split_by_deimension" in result.error_message

def test_get_metric_uses_tool_scenario_not_llm():
    # Part 1: the tool's scenario_id reaches the source
    source = FakeSource()
    registry = ToolRegistry([GetMetricTool("my-scenario", source)])

    call = ToolCall(
        provider_id="call_1",
        tool_name="get_metric",
        argument='{"name": "IteratorAge", "start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z"}',
    )
    result = asyncio.run(registry.run(call))

    assert result.ok is True
    assert source.calls[0][1] == "my-scenario"

    # Part 2: the LLM tries to pick another incident and is rejected
    source = FakeSource()
    registry = ToolRegistry([GetMetricTool("my-scenario", source)])

    call = ToolCall(
        provider_id="call_2",
        tool_name="get_metric",
        argument='{"name": "IteratorAge", "start": "2026-03-10T14:00:00Z", '
                 '"end": "2026-03-10T15:00:00Z", "scenario_id": "other-incident"}',
    )
    result = asyncio.run(registry.run(call))

    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert source.calls == []

def test_list_metrics_returns_metrics():
    tool = ListMetricsTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id="call-1",
        tool_name="list_metrics",
        argument="{}"
    )

    result  = asyncio.run(registry.run(call))
    assert result.ok is True
    data = json.loads(result.output)
    assert len(data) == 1
    assert data[0]["name"] == "IteratorAge"
    assert data[0]["dimensions"] == ["shard-a", "shard-b"]

def test_list_metrics_rejects_extra_fields():
    tool = ListMetricsTool("some-scenario", FakeSource())
    registry = ToolRegistry([tool])

    call = ToolCall(
        provider_id="call-1",
        tool_name="list_metrics",
        argument='{"name": "IteratorAge"}'
    )

    result  = asyncio.run(registry.run(call))
    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "name" in result.error_message

def test_unknown_tool_returns_permanent_error():
    registry = ToolRegistry([ListMetricsTool("some-scenario", FakeSource())])

    call = ToolCall(
        provider_id="call_1",
        tool_name="delete_database",
        argument="{}",
    )


    result = asyncio.run(registry.run(call))

    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "delete_database" in result.error_message

def test_duplicate_tool_names_raise():
    with pytest.raises(ValueError):
        ToolRegistry([
            ListMetricsTool("some-scenario", FakeSource()),
            ListMetricsTool("some-scenario", FakeSource()),
        ])

def test_get_metric_too_many_points():
    tool = GetMetricTool("some-scenario", FakeSource(metric_points=301))
    registry = ToolRegistry([tool]) #find the tool
    
    call = ToolCall(
        provider_id = "call_3",
        tool_name = "get_metric",
        argument='{"name": "IteratorAge", "start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z"}'
    )

    result = asyncio.run(registry.run(call))
    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "period_minutes" in result.error_message


def test_get_metric_rejects_zero_period():
    source = FakeSource()
    tool = GetMetricTool("some-scenario", source)
    registry = ToolRegistry([tool]) #find the tool
    
    call = ToolCall(
        provider_id = "call_3",
        tool_name = "get_metric",
        argument='{"name": "IteratorAge", "start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z","period_minutes": 0}'
    )


    result = asyncio.run(registry.run(call))
    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "period_minutes" in result.error_message
    assert source.calls == []


def test_query_logs_passes_level_to_source():
    source = FakeSource()
    registry = ToolRegistry([QueryLogsTool("some-scenario", source)])

    call = ToolCall(
        provider_id="call_4",
        tool_name="query_logs",
        argument=
        '{"start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z", "level": "ERROR"}',
    )

    result = asyncio.run(registry.run(call))

    assert result.ok is True
    assert source.calls == [("query_logs", "some-scenario", None, "ERROR", 30)]

def test_query_logs_rejects_unknown_level():
    registry = ToolRegistry([QueryLogsTool("some-scenario", FakeSource())])

    call = ToolCall(
        provider_id="call_5",
        tool_name="query_logs",
        argument=
        '{"start": "2026-03-10T14:00:00Z", "end": "2026-03-10T15:00:00Z", "level": "CRITICAL"}',
    )

    result = asyncio.run(registry.run(call))

    assert result.ok is False
    assert result.error_type == "PERMANENT"
    assert "level" in result.error_message
