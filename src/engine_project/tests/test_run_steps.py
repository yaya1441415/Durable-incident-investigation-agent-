import asyncio, pytest
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from engine_project.runs import insert_run, insert_step, complete_step, fail_step, finish_run
from engine_project.agent.models import StepType, RunStatus

def test_step_and_run_lifecycle(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            run_id = await insert_run(conn, "records missing", "prompt",
                        {"scenario_id": "kinesis-poison-record"})

            #step_1: completes 
            s1 = await insert_step(conn, run_id, 1, StepType.LLM_CALL, {"messages": 2})
            await complete_step(conn, s1, {"text": "hi"},
                                prompt_tokens=100, completion_tokens=20, latency_ms=50)

            # step 2: fails
            s2 = await insert_step(conn, run_id, 2, StepType.TOOL_CALL, {"tool": "delete_database", "args": {}})
            await fail_step(conn, s2, "PERMANENT", "Unknown tool: delete_database")

            await finish_run(conn, run_id, RunStatus.COMPLETED, result="shard 002 stalled")


            ## read everything back
            async with conn.cursor(row_factory=dict_row) as cur:
                await cur.execute("SELECT * FROM run_steps WHERE run_id = %s ORDER BY seq", (run_id,))
                steps = await cur.fetchall()
                await cur.execute("SELECT * FROM agent_runs WHERE id = %s", (run_id,))
                run = await cur.fetchone()

            return s1, s2, steps, run

    s1, s2, steps, run = asyncio.run(scenario())


    assert len(steps) == 2
    assert steps[0]["id"] == s1
    assert steps[1]["id"] == s2


    # step 1: LLM call that completed
    assert steps[0]["seq"] == 1
    assert steps[0]["step_type"] == "LLM_CALL"
    assert steps[0]["status"] == "COMPLETED"
    assert steps[0]["input"] == {"messages": 2}
    assert steps[0]["output"] == {"text": "hi"}
    assert steps[0]["prompt_tokens"] == 100
    assert steps[0]["completion_tokens"] == 20
    assert steps[0]["latency_ms"] == 50
    assert steps[0]["completed_at"] is not None
    assert steps[0]["error_type"] is None


    # step 2: tool call that failed
    assert steps[1]["seq"] == 2
    assert steps[1]["step_type"] == "TOOL_CALL"
    assert steps[1]["status"] == "FAILED"
    assert steps[1]["error_type"] == "PERMANENT"
    assert steps[1]["error_message"] == "Unknown tool: delete_database"
    assert steps[1]["output"] is None
    assert steps[1]["completed_at"] is not None


    # the run
    assert run["status"] == "COMPLETED"
    assert run["result"] == "shard 002 stalled"
    assert run["failure_reason"] is None


def test_finish_run_twice_raises(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            run_id = await insert_run(conn, "t", "p", {"scenario_id": "kinesis-poison-record"})
            await finish_run(conn, run_id, RunStatus.COMPLETED, result="done")
            with pytest.raises(ValueError):
                await finish_run(conn, run_id, RunStatus.FAILED, failure_reason= "late")

    asyncio.run(scenario())


def test_complete_failed_step_raises(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            run_id = await insert_run(conn, "t", "p", {"scenario_id": "kinesis-poison-record"})
            step_id = await insert_step(conn, run_id, 1, StepType.TOOL_CALL, {})
            await fail_step(conn, step_id, "PERMANENT", "boom")
            with pytest.raises(ValueError):
                await complete_step(conn, step_id, {"text": "too late"})

    asyncio.run(scenario())