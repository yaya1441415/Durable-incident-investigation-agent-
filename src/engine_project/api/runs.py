# engine/runs/router.py
from fastapi import APIRouter, Depends, HTTPException, status
from engine_project.db import get_conn
from psycopg import AsyncConnection
from uuid import UUID
from engine_project.agent.prompts import system_prompt
from engine_project.agent.models import CreateRunRequest
from engine_project.runs import insert_run, fetch_run, fetch_scenario_window
import logging

router = APIRouter(prefix="/api/runs", tags=["runs"])

logger = logging.getLogger(__name__)

@router.post("", status_code=201)
async def create_run(req: CreateRunRequest, conn: AsyncConnection = Depends(get_conn, scope="function")):
    # Before the try: otherwise the except below turns this 404 into a 500.
    window = await fetch_scenario_window(conn, req.scenario_id)
    if window is None:
        raise HTTPException(status_code=404, detail="Unknown scenario")
    start, end = window

    # The model needs the window to choose start/end for its tool calls.
    task = f"{req.task}\nIncident window: {start.isoformat()} to {end.isoformat()}"
    context = {"scenario_id": req.scenario_id}
    try:
        run_id = await insert_run(conn, task, system_prompt, context)    
        return {"id": run_id}
    except Exception as exc:
        logger.error("Failed to create run for task '%s': %s", req.task, exc)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, 
            detail="Failed to initialize investigation run.",
        ) from exc
        
@router.get("/{run_id}")
async def get_run(run_id: UUID, conn: AsyncConnection = Depends(get_conn, scope="function")):
    run = await fetch_run(conn, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Run not found")
    return run
