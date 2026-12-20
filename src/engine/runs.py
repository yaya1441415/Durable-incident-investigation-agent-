from uuid import UUID, uuid4
from psycopg.types.json import Jsonb
from typing import TypedDict
from psycopg.rows import dict_row
from psycopg import AsyncConnection
import psycopg
import logging


logger = logging.getLogger(__name__)

#Domain def for DB Record
class AgentRunRecord(TypedDict):
    id: UUID
    task: str
    system_prompt: str
    context: dict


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
        SELECT id, task, system_prompt, context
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
    