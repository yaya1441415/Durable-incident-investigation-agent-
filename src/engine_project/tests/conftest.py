import sys, os, asyncio, pytest
os.environ.setdefault("DATABASE_URL", "postgresql://placeholder")
os.environ.setdefault("LLM_BASE_URL", "http://placeholder")
os.environ.setdefault("LLM_API_KEY", "placeholder")
os.environ.setdefault("LLM_MODEL", "placeholder")

from typing import Generator
from fastapi.testclient import TestClient
from testcontainers.community.postgres import PostgresContainer
from engine_project.migrate import migrate
from engine_project.seed import seed


# switch th etraffi controller for async app from proactor to selector
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())


@pytest.fixture(scope="session")
def db_url():
    with PostgresContainer("postgres:16", driver=None) as pg:
        url = pg.get_connection_url()
        migrate(url)
        seed(url)
        yield url


# Session scope: the app's pool (db.py) is created once at import and can't be
# reopened after the lifespan closes it, so every test shares one TestClient.
@pytest.fixture(scope="session")
def client(db_url: str) -> Generator[TestClient, None, None]:
    # settings may already be loaded from .env (test_worker imports the worker,
    # which imports config), so setting the env var is too late. Overwrite the
    # loaded value instead, before db.py builds the pool from it.
    from engine_project.config import settings
    settings.database_url = db_url
    from engine_project.main import app
    from engine_project import db
    # Fail loudly instead of silently testing against the dev database.
    assert db.pool.conninfo == db_url, "app pool was built before the test DB URL was set"
    with TestClient(app) as c:
        yield c
        