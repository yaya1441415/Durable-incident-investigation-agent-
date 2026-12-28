from engine_project.agent.OpenAiCompatLlm import OpenAiCompatLlm
from engine_project.agent.models import Message, Role, ToolCall


def make_llm():
    # Creating the client doesn't connect to anything, so a fake key is fine.
    return OpenAiCompatLlm("http://localhost", "fake-key", "fake-model")

def test_user_message():
    out = make_llm()._to_openai_message(Message(role=Role.USER, text="records missing"))

    assert out == {"role": "user", "content": "records missing"}



def test_assistant_message_with_tool_call():
    msg = Message(role=Role.ASSISTANT, text=None, tool_calls=[
        ToolCall(provider_id="call_1", tool_name="list_metrics", argument="{}"),
    ])

    out = make_llm()._to_openai_message(msg)

    assert out == {
        "role": "assistant",
        "content": None,
        "tool_calls": [{
            "id": "call_1",
            "type": "function",
            "function": {"name": "list_metrics", "arguments": "{}"},
        }],
    }

def test_tool_result_message():
    msg = Message(role=Role.TOOL, text='["IteratorAge"]', tool_call_id="call_1")

    out = make_llm()._to_openai_message(msg)

    assert out == {"role": "tool", "tool_call_id": "call_1", "content": '["IteratorAge"]'}
