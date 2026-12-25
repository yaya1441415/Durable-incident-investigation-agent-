from pydantic import BaseModel
from typing import Type, Literal, Protocol
from pydantic import ValidationError
from engine_project.agent.models import ToolCall


# what the tool will return.
class ToolResult(BaseModel):
    ok : bool #did it work
    output : str = "" #text the LLM will see
    error_type :  Literal["PERMANENT", "TRANSIENT"] | None = None
    error_message : str | None = None

#the shape every tool must have.
class Tool(Protocol):
    name : str 
    parameters : Type[BaseModel]
    retry_safe: bool
    description: str # the LLm reads it to know what the tool does
    async def execute(self, args: BaseModel) -> ToolResult: ...

# The registry is the bridge between the LLM's JSON and your Python code:
class ToolRegistry:
    def __init__(self, tools: list[Tool]):
        self.tools = {tool.name: tool for tool in tools}
        if len(self.tools) != len(tools):
            raise ValueError("Two tools have the same name")

    def definitions(self) -> list[dict]:
        return [
            {
                "name": tool.name,
                "description": tool.description,
                "parameters": tool.parameters.model_json_schema(),
            } for tool in self.tools.values()
        ]

    def get(self, name: str) -> Tool | None:
        return self.tools.get(name)

    async def run(self, call: ToolCall) -> ToolResult:
        tool = self.tools.get(call.tool_name)
        if tool is None:
            return ToolResult(
                ok=False,
                error_type="PERMANENT",
                error_message=f"Unknown tool: {call.tool_name}",
            )

        try:
            args = tool.parameters.model_validate_json(call.argument)
        except ValidationError as exc:
            return ToolResult(
                ok = False,
                error_type="PERMANENT",
                error_message=f"Invalid arguments for {call.tool_name}: {exc}",
            )
        try:
            return await tool.execute(args)
        except Exception as exc:
            return ToolResult(
                ok=False,
                error_type="TRANSIENT",
                error_message=f"{call.tool_name} failed: {exc}",
            )

