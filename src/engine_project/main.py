from fastapi import Depends, FastAPI
from engine_project.db import pool
from contextlib import asynccontextmanager
from engine_project.api.runs import router


@asynccontextmanager
async def lifespan(app: FastAPI):
    await pool.open(wait=True)
    try:
        yield
    finally:
        await pool.close()



app = FastAPI(lifespan= lifespan)

app.include_router(router)


