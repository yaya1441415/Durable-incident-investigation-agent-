import json
from datetime import datetime
from pydantic import BaseModel, ConfigDict, Field
from engine_project.agent.telemetry import TelemetrySource, Statistic
from engine_project.agent.tools import ToolResult


class ListMetricsArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")

class DescribeResourceArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    resource_id: str = Field(
        description="ID of the resource, as seen in logs or metrics "
                    "(for example a function or stream name)",
    )

class GetMetricArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str
    start: datetime
    end: datetime
    statistic: Statistic = "AVERAGE"
    split_by_dimension: bool = False

class QueryLogsArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    start: datetime = Field(description="Start of the window, ISO 8601 in UTC")
    end: datetime = Field(description="End of the window, ISO 8601 in UTC")
    contains: str | None = Field(
        default=None,
        description="Only return lines containing this text (case-insensitive). "
                    "Matches the message, the source, or the structured fields.",
    )
    limit: int = Field(
        default=100, ge=1, le=200,
        description="Maximum number of lines to return (1-200)",
    )

class ListMetricsTool:
    name = "list_metrics"
    description = (
        "Lists the metric names available for the system under investigation, "
        "and the dimensions each metric can be split by."
    )
    parameters = ListMetricsArgs #this tool needs nothing from the LLM
    retry_safe = True # if this tool run twice by accident is that harmless?

    def __init__(self, scenario_id, source):
        self.source = source
        self.scenario_id = scenario_id

    async def execute(self, args: ListMetricsArgs) -> ToolResult:
        metrics = await self.source.list_metrics(self.scenario_id)
        output = json.dumps([m.model_dump(mode="json") for m in metrics])
        return ToolResult(ok=True, output=output)

class GetMetricTool:
    name = "get_metric"
    description = (
        "Returns the values of one metric over a time window, as a list of "
        "data points (timestamp and value), one per minute. "
        "Use it after list_metrics to see how a metric behaved during the incident. "
        "By default, all dimensions (for example shards or hosts) are combined into "
        "one value per minute. Set split_by_dimension to true to get a separate "
        "series for each dimension; do this when you need to know which part is "
        "affected, because combining can hide a problem in a single dimension. "
        "statistic controls how values are combined: AVERAGE (default) smooths "
        "values out, MAXIMUM shows the worst value and is better for spotting spikes. "
        "start and end are ISO 8601 timestamps in UTC. Keep the window short to "
        "limit the number of points returned."
    )
    parameters = GetMetricArgs
    retry_safe = True

    def __init__(self, scenario_id, source):
        self.source = source
        self.scenario_id = scenario_id

    async def execute(self, args: GetMetricArgs) -> ToolResult:
        metrics = await self.source.get_metric(
            self.scenario_id, 
            args.name,
            args.start,
            args.end,
            args.statistic,
            args.split_by_dimension
        )
        output = json.dumps([m.model_dump(mode="json") for m in metrics])
        return ToolResult(ok=True, output=output)

class QueryLogsTool:
    name = "query_logs"
    description = (
        "Returns log lines written by the system during a time window, oldest first. "
        "Each line has a timestamp, the source that wrote it, a level (such as INFO "
        "or ERROR), a message, and structured fields. "
        "Use it after metrics show when and where something went wrong, to find out why. "
        "Use contains to narrow the search, for example to 'error' or an ID you saw "
        "elsewhere. If the result says it was truncated, narrow the window or the "
        "filter instead of raising the limit."
    )
    parameters = QueryLogsArgs
    retry_safe = True

    def __init__(self, scenario_id, source):
        self.source = source
        self.scenario_id = scenario_id

    async def execute(self, args: QueryLogsArgs) -> ToolResult:
        lines = await self.source.query_logs(
            self.scenario_id,
            args.start,
            args.end,
            filter=args.contains,
            limit=args.limit,
        )
        output = json.dumps({
            "lines": [line.model_dump(mode="json") for line in lines],
            "truncated": len(lines) == args.limit, #there may be more logs.
        })
        return ToolResult(ok=True, output=output)

class DescribeResourceTool:
    name = "describe_resource"
    description = (
        "Returns the configuration of one resource in the system, such as a function, "
        "stream or queue: its kind and its settings. "
        "Use it once you suspect a specific resource, to check whether a setting "
        "explains the behaviour you saw (for example retries, timeouts or batch sizes)."
    )
    parameters = DescribeResourceArgs
    retry_safe = True

    def __init__(self, scenario_id, source):
        self.source = source #telemetrySource object the tool reads from
        self.scenario_id = scenario_id

    async def execute(self, args: DescribeResourceArgs) -> ToolResult:
        resource = await self.source.describe_resource(self.scenario_id, args.resource_id)
        if resource is None:
            return ToolResult(
                ok=False,
                error_type="PERMANENT",
                error_message=(
                    f"No resource named '{args.resource_id}'. "
                    "Check the exact ID in the logs or metrics."
                ),
            )
        return ToolResult(ok=True, output=json.dumps(resource.model_dump(mode="json")))       


