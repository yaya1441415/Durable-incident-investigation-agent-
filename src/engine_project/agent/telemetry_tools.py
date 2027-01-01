import json
from datetime import datetime
from typing import Literal
from pydantic import BaseModel, ConfigDict, Field
from engine_project.agent.telemetry import TelemetrySource, Statistic
from engine_project.agent.tools import ToolResult, ToolRegistry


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
    period_minutes: int = Field(
        default=1, ge=1, le=1440,
        description="Minutes per data point. Points in each period are combined using "
            "statistic. Use a large value (15 or 60) to scan a long window, "
            "then 1 to zoom into a short one.",
    )

class QueryLogsArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    start: datetime = Field(description="Start of the window, ISO 8601 in UTC")
    end: datetime = Field(description="End of the window, ISO 8601 in UTC")
    contains: str | None = Field(
        default=None,
        description="Only return lines containing this text (case-insensitive). "
                    "Matches the message, the source, or the structured fields.",
    )
    level: Literal["INFO","ERROR", "WARN"] | None = Field(
        default=None,
        description="Only return lines of this level. Use ERROR to skip routine INFO lines."
    )
    limit: int = Field(
        default= 30, ge=1, le=200,
        description="Maximum number of lines to return (1-200)",
    )

class SubmitDiagnosisArgs(BaseModel):
    model_config = ConfigDict(extra="forbid")
    root_cause: str = Field(description="One or two sentences: what caused the incident")
    evidence: list[str] = Field(description="The specific facts you found that prove it, "
                                            "e.g. a metric value, a log line, a config setting")
    affected_resource: str | None = Field(default=None,
                                           description="ID of the resource at fault, if any")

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
        "data points (timestamp and value), one per period_minutes (default 1). "
        "Use it after list_metrics to see how a metric behaved during the incident. "
        "Start wide: ask for the whole window with a large period_minutes, such as "
        "15 or 60, to find when the problem began. Then zoom in on that time with "
        "a short window and period_minutes=1 to see it in detail. "
        "By default, all dimensions (for example shards or hosts) are combined into "
        "one value per point. Set split_by_dimension to true to get a separate "
        "series for each dimension; do this when you need to know which part is "
        "affected, because combining can hide a problem in a single dimension. "
        "statistic controls how values are combined, across dimensions and within "
        "each period: AVERAGE (default) smooths values out, MAXIMUM shows the worst "
        "value and is better for spotting spikes. "
        "start and end are ISO 8601 timestamps in UTC. "
        "A result over 300 points is refused with an error: if that happens, use a "
        "larger period_minutes or a shorter window."
    )
    parameters = GetMetricArgs
    retry_safe = True
    MAX_POINTS = 300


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
            args.split_by_dimension,
            args.period_minutes,
        )
        if len(metrics) > self.MAX_POINTS:
            return ToolResult(
                ok=False, 
                error_type="PERMANENT", 
                error_message=f"Too many points ({len(metrics)}, max {self.MAX_POINTS}). Use a larger period_minutes or a shorter window.")
        output = json.dumps([m.model_dump(mode="json") for m in metrics])
        return ToolResult(ok=True, output=output)

class QueryLogsTool:
    name = "query_logs"
    description = (
        "Returns log lines written by the system during a time window, oldest first. "
        "Each line has a timestamp, the source that wrote it, a level (such as INFO "
        "or ERROR), a message, and structured fields. "
        "Use it after metrics show when and where something went wrong, to find out why. "
        "Set level to ERROR to skip routine INFO lines. "
        "Use contains to narrow the search to an ID you saw elsewhere, "
        "such as a shard or a resource name. "
        "Returns at most 30 lines by default. If the result says it was truncated, "
        "narrow the window, set level, or change contains instead of raising the limit."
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
            level=args.level,
            limit=args.limit,
        )
        truncated = len(lines) == args.limit  # there may be more logs
        result = {
            "lines": [line.model_dump(mode="json") for line in lines],
            "truncated": truncated,
        }
        if truncated:
            # Tell the model what it is missing and what to do next:
            # the lines are oldest first, so the later part of the window is cut off.
            result["note"] = (
                f"Showing the first {args.limit} lines, oldest first. There may be "
                "more later in the window. Narrow the window, set level, or use contains."
            )
        return ToolResult(ok=True, output=json.dumps(result))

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

class SubmitDiagnosisTool:
    name = "submit_diagnosis"
    description = (
        "Submits your final diagnosis and ends the investigation. "
        "Call it only once you have found the root cause and can back it up with "
        "evidence you saw in the metrics, logs or resource configuration. "
        "Do not call it to report progress or a guess: if you are unsure, keep "
        "investigating with the other tools. "
        "root_cause should say in one or two sentences what caused the incident, "
        "not just the symptom (for example 'a malformed record blocks shardId-002 "
        "on every retry', not 'records are missing'). "
        "evidence should list the specific facts that prove it, each one something "
        "you actually saw: a metric and when it changed, a log message, or a "
        "configuration setting. "
        "This must be the only tool you call in that reply."
    )
    parameters = SubmitDiagnosisArgs
    retry_safe = True


    async def execute(self, args: SubmitDiagnosisArgs) -> ToolResult:
        # The loop catches submit_diagnosis before the registry runs it,
        # so this only runs if something calls it directly.
        return ToolResult(ok=True, output=json.dumps(args.model_dump()))

def build_registry(scenario_id: str, source: TelemetrySource) -> ToolRegistry:
    return ToolRegistry([
        ListMetricsTool(scenario_id, source),
        GetMetricTool(scenario_id, source),
        QueryLogsTool(scenario_id, source),
        DescribeResourceTool(scenario_id, source),
        SubmitDiagnosisTool(),
    ])




