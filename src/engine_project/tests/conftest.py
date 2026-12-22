import sys, os, asyncio, pytest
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


@pytest.fixture
def client(db_url: str) -> Generator[TestClient, None, None]:
    os.environ["DATABASE_URL"] = db_url
    from engine_project.main import app
    with TestClient(app) as c:
        yield c
        