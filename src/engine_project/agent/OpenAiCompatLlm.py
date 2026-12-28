from openai import AsyncOpenAI
from engine_project.agent.llm import LlmResponse
from engine_project.agent.models import Message, Role, ToolCall


class OpenAiCompatLlm:
    def __init__(self, base_url, api_key, model):
        self.client = AsyncOpenAI(base_url=base_url, api_key=api_key)
        self.model = model


    def _to_openai_message(self, m:Message) -> dict:
        if m.role == Role.TOOL:
            return {
                "role": "tool",
                "tool_call_id": m.tool_call_id,
                "content": m.text
            }
        if m.role == Role.ASSISTANT and m.tool_calls:
            return {
                "role": "assistant",
                "content": m.text,
                "tool_calls": [
                    {
                        "id": tc.provider_id,
                        "type": "function",
                        "function": {
                            "name": tc.tool_name,
                            "arguments": tc.argument,   
                        },
                    }
                    for tc in m.tool_calls
                ],
            }
       
        return {"role": m.role.value, "content": m.text}


    async def complete(self, messages, tools) ->LlmResponse:
        #convert each Message to a dict 
        openai_messages = [self._to_openai_message(m) for m in messages]
        #convert each tool definition
        openai_tools = [{"type":"function", "function": d} for d in tools]
        
        resp = await self.client.chat.completions.create(model = self.model, messages = openai_messages, tools=openai_tools)
        msg = resp.choices[0].message

        tool_calls = [
            ToolCall(
                provider_id=tc.id,
                tool_name=tc.function.name,
                argument=tc.function.arguments,
            )
            for tc in (msg.tool_calls or [])
        ]
        content = msg.content
        usage = resp.usage
        prompt_tokens = usage.prompt_token if usage else 0
        completion_tokens = usage.completion_tokens if usage else 0


        
        return LlmResponse(content=content, tool_calls=tool_calls, prompt_tokens=prompt_tokens, completion_tokens=completion_tokens)









