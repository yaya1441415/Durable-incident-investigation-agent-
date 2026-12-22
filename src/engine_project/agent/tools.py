from pydantic import BaseModel
from typing import Type, Literal


# what th etool will return.
class ToolResult(BaseModel):
    ok : bool #did it work
    output : str #text the LLM will see
    error_type :  Literal["PERMANENT", "TRANSIENT"] | None = None
    error_message : str | None = None

#the shape every tool must have.
class Tool:
    name : str 
    parameters : Type[BaseModel]
    retry_safe: bool
    description: str # the LLm reads it to know what th etool does
    async def execute(self, args: BaseModel) -> ToolResult: ...



