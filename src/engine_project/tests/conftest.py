import asyncio
import sys
from typing import Generator
import pytest
from fastapi.testclient import TestClient
from engine_project.main import app
from dotenv import load_dotenv

# switch th etraffi controller for async app from proactor to selector
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

# Point the app at the test database
load_dotenv(".env.test", override=True)

@pytest.fixture
def client() -> Generator[TestClient, None, None]:
    with TestClient(app) as c:
        yield c