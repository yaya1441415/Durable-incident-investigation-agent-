import asyncio
from psycopg import AsyncConnection
from engine_project.runs import insert_run, fetch_run, claim_run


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

