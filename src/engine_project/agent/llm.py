from pydantic import BaseModel
from engine_project.agent.models import ToolCall

# loop need fixed shape for evert reply.
class LlmResponse(BaseModel):
    content: str | None
    tool_calls: list[ToolCall]
    prompt_tokens: int
    completion_tokens: int


# Represent a fake LLM, plays back answers
# you wrote in advance. (for testing)
class StubLlm:
    def __init__(self, responses):
        self.responses = responses
        self.calls = 0

    async def complete(self, messages, tools) -> LlmResponse:
        resp =  self.responses[self.calls]
        self.calls += 1

        return resp

    

