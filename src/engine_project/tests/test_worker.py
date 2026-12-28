import json
import asyncio
from psycopg import AsyncConnection
from psycopg.rows import dict_row
from engine_project.runs import insert_run, fetch_run, claim_run
from engine_project.worker import process
from engine_project.agent.llm import StubLlm, LlmResponse
from engine_project.agent.models import ToolCall
from engine_project.tests.test_telemetry_tools import FakeSource


async def empty_queue(conn):
    # Other tests share this database and may leave PENDING runs behind.
    # Cancel them so claim_run can only find the runs this test creates.
    await conn.execute(
        "UPDATE agent_runs SET status = 'CANCELLED' WHERE status = 'PENDING'"
    )

def test_claim_run_takes_pending_run(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            await empty_queue(conn)
            run_id = await insert_run(conn, "t", "p", {"scenario_id": "kinesis-poison-record"})

            claimed = await claim_run(conn, "worker-1")

            run = await fetch_run(conn, run_id)
            cur = await conn.execute(
                "SELECT worker_id FROM agent_runs WHERE id = %s", (run_id,)
            )
            worker_id = (await cur.fetchone())[0]
            return run_id, claimed, run, worker_id

    run_id, claimed, run, worker_id = asyncio.run(scenario())

    assert claimed == run_id
    assert run["status"] == "RUNNING"
    assert worker_id == "worker-1"

def test_claim_run_returns_none_when_nothing_pending(db_url):
    async def scenario():
        async with await  AsyncConnection.connect(db_url, autocommit=True) as conn:
            await empty_queue(conn)
            return await claim_run(conn, "worker-1")
    assert asyncio.run(scenario()) is None

def test_claim_run_does_not_claim_twice(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            await empty_queue(conn)
            run_id = await insert_run(conn, "t", "p", {"scenario_id": "kinesis-poison-record"})

            first = await claim_run(conn, "worker-1")
            second = await claim_run(conn, "worker-2")
            return run_id, first, second
    
    run_id, first, second = asyncio.run(scenario())
    assert first == run_id
    assert second is None

def diagnosis_llm():
    # One model reply: submit a diagnosis right away.
    return StubLlm([
        LlmResponse(content=None, tool_calls=[ToolCall(
            provider_id="c1", tool_name="submit_diagnosis",
            argument=json.dumps({
                "root_cause": "A malformed record blocks shardId-002.",
                "evidence": ["IteratorAge on shardId-002 climbs from 14:15"],
            }),
        )], prompt_tokens=100, completion_tokens=10),
    ])

async def get_run_row(conn, run_id):
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute("SELECT * FROM agent_runs WHERE id = %s", (run_id,))
        return await cur.fetchone()

def test_process_completes_a_run(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            await empty_queue(conn)
            run_id = await insert_run(conn, "records missing", "prompt",
                                      {"scenario_id": "kinesis-poison-record"})
            handled = await process(conn, diagnosis_llm(), FakeSource(), "worker-1")
            return handled, await get_run_row(conn, run_id)

    handled, run = asyncio.run(scenario())

    assert handled is True
    assert run["status"] == "COMPLETED"
    assert run["worker_id"] == "worker-1"

def test_process_returns_false_when_queue_empty(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            await empty_queue(conn)
            return await process(conn, diagnosis_llm(), FakeSource(), "worker-1")

    assert asyncio.run(scenario()) is False

def test_process_fails_run_without_scenario_id(db_url):
    async def scenario():
        async with await AsyncConnection.connect(db_url, autocommit=True) as conn:
            await empty_queue(conn)
            run_id = await insert_run(conn, "t", "p", {})   # no scenario_id
            handled = await process(conn, diagnosis_llm(), FakeSource(), "worker-1")
            return handled, await get_run_row(conn, run_id)

    handled, run = asyncio.run(scenario())

    assert handled is True
    assert run["status"] == "FAILED"
    assert "KeyError" in run["failure_reason"]