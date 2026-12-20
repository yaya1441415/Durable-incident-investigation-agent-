# One pool for teh whole app.
from psycopg_pool import AsyncConnectionPool
from engine_project.config import settings

pool = AsyncConnectionPool(settings.database_url, open=False)

async def get_conn():
    async with pool.connection() as conn:
        yield conn