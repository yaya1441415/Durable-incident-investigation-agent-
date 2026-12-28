import logging, os, socket, sys, asyncio
from engine_project.agent.llm import StubLlm, LlmResponse
from engine_project.runs import claim_run, fetch_run, finish_run
from engine_project.agent.telemetry_tools import build_registry
from engine_project.agent.models import RunStatus
from engine_project.agent.telemetry import PostgresTelemetrySource
from engine_project.agent.loop import run_agent
from engine_project.agent.models import ToolCall
from psycopg_pool import AsyncConnectionPool
from engine_project.config import settings
from psycopg import AsyncConnection


logger = logging.getLogger(__name__)
POLL_SECONDS = 2


async def process(conn, llm, source, worker_id) -> bool:
    run_id = await claim_run(conn, worker_id)
    if run_id is None:
        return False
    try:
        run = await fetch_run(conn, run_id)
        scenario_id = run["context"]["scenario_id"]
        registry = build_registry(scenario_id, source)
        await run_agent(conn, run_id, llm, registry)
    except Exception as exc:
        # Something other than the model broke. Close the run as FAILED,
        # so it doesn't stay RUNNING forever.
        logger.exception("Run %s failed in the worker", run_id)
        try:
            await finish_run(conn, run_id, RunStatus.FAILED,
                        failure_reason=f"Worker error: {type(exc).__name__}: {exc}")
        except Exception:
            # The run was already finished, or the database is down.
            # Log it, and don't hide the first error.
            logger.exception("Could not mark run %s as FAILED", run_id)

    return True     

def make_llm():
    # TEMPORARY until the Ollama adapter exists: a fake model that submits
    # a diagnosis straight away, so you can watch runs go through the worker.
    reply = LlmResponse(content=None, tool_calls=[ToolCall(
        provider_id="stub", tool_name="submit_diagnosis",
        argument='{"root_cause": "stub diagnosis", "evidence": ["none: stub model"]}',
    )], prompt_tokens=0, completion_tokens=0)
    return StubLlm([reply] * 1000)

async def run_worker(llm) -> None:
    worker_id = f"{socket.gethostname()}-{os.getpid()}"
    logger.info("Worker %s started", worker_id)

    async with AsyncConnectionPool(settings.database_url, open=False) as pool:
        source = PostgresTelemetrySource(pool) #takes a pool 
        async with await AsyncConnection.connect(settings.database_url, autocommit=True) as conn:
            while True:
                handled = await process(conn, llm, source, worker_id)
                if not handled:
                    await asyncio.sleep(POLL_SECONDS)

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    if sys.platform == "win32":
        # psycopg's async mode can't run on Windows' default event loop.
        asyncio.run(run_worker(make_llm()), loop_factory=asyncio.SelectorEventLoop)
    else:
        asyncio.run(run_worker(make_llm()))

