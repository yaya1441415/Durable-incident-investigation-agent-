from pydantic import BaseModel
from enum import Enum

class ToolCall(BaseModel):
    provider_id: str
    tool_name: str
    argument: str
    extra: dict | None = None      

class Role(str, Enum):
    SYSTEM = "system"
    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"

class CreateRunRequest(BaseModel):
    task: str 
    scenario_id: str

class Message(BaseModel):
    role: Role
    text: str | None = None
    tool_calls: list[ToolCall] = []
    tool_call_id: str | None = None

class StepType(str, Enum):
    LLM_CALL = "LLM_CALL"
    TOOL_CALL = "TOOL_CALL"
    FINAL = "FINAL"

class RunStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"

class StepStatus(str, Enum):
    STARTED = "STARTED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"

