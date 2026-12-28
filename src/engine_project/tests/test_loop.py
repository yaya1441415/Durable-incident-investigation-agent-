import asyncio, json
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from engine_project.runs import insert_run
from engine_project.agent.llm import StubLlm, LlmResponse
from engine_project.agent.models import ToolCall
from engine_project.agent.telemetry_tools import build_registry
from engine_project.agent.loop import run_agent
from engine_project.tests.test_telemetry_tools import FakeSource

def test_happy_path(db_url):
    llm = StubLlm([
        LlmResponse(
            content=None,
            tool_calls=[ToolCall(provider_id="c1", tool_name="list_metrics", argument="{}")],
            prompt_tokens=100, completion_tokens=10,
        ),
        LlmResponse(content=None, tool_calls=[ToolCall(
            provider_id="c2", tool_name="submit_diagnosis",
            argument=json.dumps({
                "root_cause": "A malformed record blocks shardId-002.",
                "evidence": ["IteratorAge on shardId-002 climbs from 14:15"],
            }),
        )],
        prompt_tokens=200, completion_tokens=30,        
        ),
    ])
    # the tools the loop is allwod to run.
    registry = build_registry("kinesis-poison-record", FakeSource())

    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            run_id = await insert_run(conn, "records missing", "prompt",
                                      {"scenario_id": "kinesis-poison-record"})
            await run_agent(conn, run_id, llm , registry)

            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    "SELECT * FROM run_steps WHERE run_id = %s ORDER BY seq",
                    (run_id,)
                )

                steps = await cur.fetchall()
                await cur.execute("SELECT * FROM agent_runs WHERE id = %s", (run_id,))
                run = await cur.fetchone()

            return steps, run

    steps, run = asyncio.run(scenario())

    # The shape of the run ---
    assert len(steps) == 5
    assert [s["step_type"] for s in steps] == [
        "LLM_CALL", "TOOL_CALL", "LLM_CALL", "TOOL_CALL", "FINAL",
    ]
    assert [s["seq"] for s in steps] == [1, 2, 3, 4, 5]
    assert all(s["status"] == "COMPLETED" for s in steps)
    assert all(s["completed_at"] is not None for s in steps)

    # First model call
    assert steps[0]["input"] == {"message_count": 2}
    assert steps[0]["prompt_tokens"] == 100
    assert steps[0]["completion_tokens"] == 10
    assert steps[0]["latency_ms"] is not None
    assert steps[0]["output"]["tool_calls"][0]["tool_name"] == "list_metrics"

    #step 2: list_metrics ran
    assert steps[1]["input"]["tool_name"] == "list_metrics"
    assert steps[1]["input"]["provider_id"] == "c1"
    assert steps[1]["output"]["ok"] is True
    assert "IteratorAge" in steps[1]["output"]["output"]

    #step 3: second model call, after seeing the tool result
    assert steps[2]["input"] == {"message_count": 4}
    assert steps[2]["prompt_tokens"] == 200

    #step4: submit diagnosis is ran
    assert steps[3]["input"]["tool_name"] == "submit_diagnosis"
    assert steps[3]["output"]["ok"] is True

    #step5: the end
    assert steps[4]["output"]["root_cause"] == "A malformed record blocks shardId-002."

    #The run
    assert run["status"] == "COMPLETED"
    assert run["failure_reason"] is None
    diagnosis = json.loads(run["result"])
    assert diagnosis["root_cause"] == "A malformed record blocks shardId-002."
    assert diagnosis["evidence"] == ["IteratorAge on shardId-002 climbs from 14:15"]

    # usage: 2 model calls, (100 + 10) + (200 + 30) = 340 tokens
    assert run["step_count"] == 2
    assert run["total_tokens"] == 340

    assert llm.calls == 2
 
def run_and_read(db_url, llm, max_steps=None):
    registry = build_registry("kinesis-poison-record", FakeSource())

    async def run_test():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            run_id = await insert_run(conn, "records missing", "prompt",
                                                    {"scenario_id": "kinesis-poison-record"})
            if max_steps is not None:
                await conn.execute(
                    "UPDATE agent_runs SET max_steps = %s WHERE id = %s",
                    (max_steps, run_id),
                )
            
            await run_agent(conn, run_id, llm , registry)

            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute(
                    "SELECT * FROM run_steps WHERE run_id = %s ORDER BY seq",
                    (run_id,)
                )

                steps = await cur.fetchall()
                await cur.execute("SELECT * FROM agent_runs WHERE id = %s", (run_id,))
                run = await cur.fetchone()

                return steps, run

    return asyncio.run(run_test())

# a model that can t submit diagnosis never finishes 
#and it supposed to fail rather than get stuck
def test_never_finishes(db_url):
    llm = StubLlm([
        LlmResponse(content=None,
                    tool_calls=[ToolCall(provider_id="c1", tool_name="list_metrics", argument="{}")],
                    prompt_tokens=100, completion_tokens=10),
        LlmResponse(content=None,
                            tool_calls=[ToolCall(provider_id="c2", tool_name="list_metrics", argument="{}")],
                            prompt_tokens=100, completion_tokens=10),
        LlmResponse(content=None,
                            tool_calls=[ToolCall(provider_id="c3", tool_name="list_metrics", argument="{}")],
                            prompt_tokens=100, completion_tokens=10),
    ])
    steps, run = run_and_read(db_url, llm, max_steps=3)
    
    assert len(steps) == 6
    assert [s["step_type"] for s in steps] == ["LLM_CALL", "TOOL_CALL"] * 3
    assert [s["seq"] for s in steps] == list(range(1, 7))
    assert run["status"] == "FAILED"
    assert run["failure_reason"] == "max_steps reached"
    assert run["result"] is None

    # usage: the counter stops at max_steps, 3 x (100 + 10) = 330 tokens
    assert run["step_count"] == 3
    assert run["step_count"] == run["max_steps"]
    assert run["total_tokens"] == 330

    assert llm.calls == 3

# a plain-text reply doesn't end the run,
# and the model gets told to call submit_diagnosis.
def test_text_only_reply_gets_nudged(db_url):
    llm = StubLlm([
        # 1st answer: plain text, no tool call
        LlmResponse(content="Let me check the logs next.", tool_calls=[],
                    prompt_tokens=100, completion_tokens=10),
        # 2nd answer: a valid diagnosis
        LlmResponse(content=None, tool_calls=[ToolCall(
            provider_id="c1", tool_name="submit_diagnosis",
            argument=json.dumps({
                "root_cause": "A malformed record blocks shardId-002.",
                "evidence": ["IteratorAge on shardId-002 climbs from 14:15"],
            }),
        )], prompt_tokens=200, completion_tokens=30),
    ])
    steps, run = run_and_read(db_url, llm)

    # the text reply ran no tools, so two model calls come back to back
    assert [s["step_type"] for s in steps] == [
        "LLM_CALL", "LLM_CALL", "TOOL_CALL", "FINAL",
    ]

    # the text was saved as the model's reply
    assert steps[0]["output"]["content"] == "Let me check the logs next."
    assert steps[0]["output"]["tool_calls"] == []


    assert steps[1]["input"] == {"message_count": 4}

    assert run["status"] == "COMPLETED"
    assert json.loads(run["result"])["root_cause"] == "A malformed record blocks shardId-002."

    # usage: the text-only reply still cost tokens, so it counts
    # (100 + 10) + (200 + 30) = 340
    assert run["step_count"] == 2
    assert run["total_tokens"] == 340

    assert llm.calls == 2

def test_bad_calls_are_reported_back(db_url):
    llm = StubLlm([
        # 1st answer: a tool that doesn't exist
        LlmResponse(content=None, tool_calls=[ToolCall(
            provider_id="c1", tool_name="delete_database", argument="{}",
        )], prompt_tokens=100, completion_tokens=10),
        # 2nd answer: a diagnosis with root_cause missing
        LlmResponse(content=None, tool_calls=[ToolCall(
            provider_id="c2", tool_name="submit_diagnosis",
            argument=json.dumps({"evidence": ["IteratorAge on shardId-002 climbs"]}),
        )], prompt_tokens=200, completion_tokens=20),
        # 3rd answer: a valid diagnosis
        LlmResponse(content=None, tool_calls=[ToolCall(
            provider_id="c3", tool_name="submit_diagnosis",
            argument=json.dumps({
                "root_cause": "A malformed record blocks shardId-002.",
                "evidence": ["IteratorAge on shardId-002 climbs from 14:15"],
            }),
        )], prompt_tokens=300, completion_tokens=30),
    ])
    steps, run = run_and_read(db_url, llm)


    assert [s["step_type"] for s in steps] == [
        "LLM_CALL", "TOOL_CALL",
        "LLM_CALL", "TOOL_CALL",
        "LLM_CALL", "TOOL_CALL", "FINAL",
    ]

    #unknown tool
    assert steps[1]["status"] == "FAILED"
    assert steps[1]["error_type"] == "PERMANENT"
    assert "delete_database" in steps[1]["error_message"]

    #root cause missing 
    assert steps[3]["status"] == "FAILED"
    assert steps[3]["error_type"] == "PERMANENT"
    assert "root_cause" in steps[3]["error_message"]

    assert steps[2]["input"] == {"message_count": 4}
    assert steps[4]["input"] == {"message_count": 6}

    assert steps[5]["status"] == "COMPLETED"

    assert run["status"] == "COMPLETED"
    assert json.loads(run["result"])["root_cause"] == "A malformed record blocks shardId-002."

    # usage: bad tool calls don't change the count, only model calls do
    # (100 + 10) + (200 + 20) + (300 + 30) = 660
    assert run["step_count"] == 3
    assert run["total_tokens"] == 660

    assert llm.calls == 3

# a fake model whose call always crashes, 
# like a timeout or a network error
class BrokenLlm:
    async def complete(self, messages, tools):
        raise TimeoutError("provider timed out")

# if the model call itself fails, the step and the run must be closed,
# not left STARTED and PENDING forever
def test_llm_error_fails_the_run(db_url):
    steps, run = run_and_read(db_url, BrokenLlm())

    assert len(steps) == 1
    assert steps[0]["step_type"] == "LLM_CALL"
    assert steps[0]["status"] == "FAILED"
    assert steps[0]["error_type"] == "TRANSIENT"
    assert "TimeoutError" in steps[0]["error_message"]
    assert steps[0]["completed_at"] is not None

    assert run["status"] == "FAILED"
    assert "LLM call failed" in run["failure_reason"]
    assert run["result"] is None

    # usage: the only call failed and returned no tokens, so nothing is counted
    assert run["step_count"] == 0
    assert run["total_tokens"] == 0



