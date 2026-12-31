from uuid import UUID, uuid4
from psycopg.types.json import Jsonb
from typing import TypedDict
from psycopg.rows import dict_row
from psycopg import AsyncConnection
import psycopg
import logging
from engine_project.agent.models import RunStatus, StepType


logger = logging.getLogger(__name__)

#Domain def for DB Record
class AgentRunRecord(TypedDict):
    id: UUID
    task: str
    system_prompt: str
    context: dict
    max_steps: int
    status: str
    step_count: int 
    total_tokens: int 
    result: str | None
    failure_reason: str | None

# Database insertion with Error Handling.
async def insert_run(
        conn: AsyncConnection, 
        task: str, 
        system_prompt: str, 
        context: dict
) -> UUID:
    run_id = uuid4()
    query = """
        INSERT INTO agent_runs (id, task, system_prompt, context)
        VALUES (%s, %s, %s, %s)
    """

    try:
        await conn.execute(
            query,
            (run_id, task, system_prompt, Jsonb(context),)
        )
        return run_id
    except psycopg.Error as exc:
        logger.error("Failed to insert agent_run %s: %s", run_id, exc)
        raise
 
#Explicit query fetching with type safety.
async def fetch_run(
    conn: AsyncConnection, 
    run_id: UUID,
) -> AgentRunRecord | None:
    query = """
        SELECT 
        id, task, system_prompt, context, max_steps, step_count, status, total_tokens, result, failure_reason  
        FROM agent_runs
        WHERE id = %s
    """
    
    try:
        async with conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(query, (run_id,))
            return await cur.fetchone()
    except psycopg.Error as exc: 
        logger.error("Failed to fetch agent_run %s: %s", run_id, exc) 
        raise

# Only the time window: the scenarios table also holds root_cause,
# which must never reach the model.
async def fetch_scenario_window(conn: AsyncConnection, scenario_id: str) -> tuple | None:
    query = "SELECT window_start, window_end FROM scenarios WHERE id = %s"
    try:
        cur = await conn.execute(query, (scenario_id,))
        return await cur.fetchone()   # (window_start, window_end) or None
    except psycopg.Error as exc:
        logger.error("Failed to fetch window for scenario %s: %s", scenario_id, exc)
        raise

async def insert_step(conn, run_id, seq, step_type, input: dict) -> UUID:
    # new run_steps row, status STARTED
    step_id = uuid4()
    query = """
        INSERT INTO run_steps (id, run_id, seq, step_type, input)
        VALUES (%s, %s, %s, %s, %s)
    """

    try:
        await conn.execute(
            query,
            (step_id, run_id, seq, step_type.value, Jsonb(input))
        )
        return step_id
    except psycopg.Error as exc:
        logger.error("Failed to insert run_steps %s: %s", step_id, exc)
        raise

async def complete_step(conn, step_id, output: dict,
                        prompt_tokens=None, completion_tokens=None, latency_ms=None):
    # status COMPLETED, set output and completed_at = now()
    query = """
        UPDATE run_steps 
        SET status = 'COMPLETED',
            output = %s,
            prompt_tokens = %s,
            completion_tokens = %s,
            latency_ms = %s,
            completed_at = now()
        WHERE id = %s AND status = 'STARTED'
    """
    try:
        cur = await conn.execute(
            query,
            (Jsonb(output), prompt_tokens, completion_tokens, latency_ms, step_id)
        )
        if cur.rowcount == 0:
            raise ValueError(f"No STARTED step with id {step_id}")

        return step_id
    except psycopg.Error as exc:
        logger.error("Failed to update run_steps %s: %s", step_id, exc)
        raise

async def fail_step(conn, step_id, error_type, error_message):
    query = """
        UPDATE run_steps 
        SET status = 'FAILED',
            error_type = %s,
            error_message = %s,
            completed_at = now()
        WHERE id = %s AND status = 'STARTED'
    """

    try:
        cur = await conn.execute(
            query,
            (error_type, error_message, step_id)
        )
        if cur.rowcount == 0:
            raise ValueError(f"No STARTED step with id {step_id}")

        return step_id
    except psycopg.Error as exc:
        logger.error("Failed to update run_steps %s: %s", step_id, exc)
        raise

async def finish_run(
    conn: AsyncConnection,
    run_id: UUID,
    status: RunStatus,
    result: str | None = None,
    failure_reason: str | None = None,
) -> None:
    # A run can only end as COMPLETED or FAILED.
    if status not in (RunStatus.COMPLETED, RunStatus.FAILED):
        raise ValueError(f"finish_run needs COMPLETED or FAILED, got {status}")

    # Only a run that is still going can be finished: a COMPLETED run
    # can't later be marked FAILED.
    query = """
        UPDATE agent_runs
        SET status = %s,
            result = %s,
            failure_reason = %s,
            updated_at = now()
        WHERE id = %s
          AND status IN ('PENDING', 'RUNNING')
    """

    try:
        cur = await conn.execute(
            query,
            (status.value, result, failure_reason, run_id),
        )
    except psycopg.Error as exc:
        logger.error("Failed to finish agent_run %s: %s", run_id, exc)
        raise

    if cur.rowcount == 0:
        raise ValueError(f"No unfinished run with id {run_id}")

async def add_usage(conn, run_id, tokens):
    query = """
        UPDATE agent_runs
        SET step_count = step_count + 1,
            total_tokens = total_tokens + %s,
            updated_at = now()
        WHERE id = %s
    """

    try:
        cur = await conn.execute(
            query,
            (tokens, run_id)
        )
        if cur.rowcount == 0:
            raise ValueError(f"No run with id {run_id}")
    except psycopg.Error as exc:
        logger.error("Failed to update usage on agent_runs %s: %s", run_id, exc)
        raise

async def claim_run(conn:AsyncConnection, worker_id:str) -> UUID |None:
    query = """
        UPDATE agent_runs SET 
            status =  'RUNNING',
            worker_id = %s,
            updated_at = now()
        where id = (
            SELECT id FROM agent_runs where 
            status = 'PENDING' ORDER BY created_at LIMIT 1
            FOR UPDATE SKIP LOCKED 
        )
        RETURNING id
    """ 
    try:
        cur = await conn.execute(query, (worker_id,))
        row = await cur.fetchone()

    except psycopg.Error as exc:
        logger.error("Failed to claim a run for worker %s: %s", worker_id, exc)
        raise

    if row is None:
        return None   # nothing was waiting
    return row[0]