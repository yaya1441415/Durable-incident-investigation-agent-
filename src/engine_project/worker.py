import logging
from engine_project.runs import claim_run, fetch_run, finish_run
from engine_project.agent.telemetry_tools import build_registry
from engine_project.agent.models import RunStatus
from engine_project.agent.telemetry import PostgresTelemetrySource
from engine_project.agent.loop import run_agent

logger = logging.getLogger(__name__)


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


