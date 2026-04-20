# tests/conftest.py — igual que invbroker-hexgonal

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient


@pytest.fixture(scope="session")
def anyio_backend():
    return "asyncio"


@pytest.fixture(scope="session")
def _app():
    from src.app import app
    return app


@pytest_asyncio.fixture(scope="function")
async def app(_app):
    from src.app import lifespan
    async with lifespan(_app):
        yield _app


@pytest_asyncio.fixture(scope="function")
async def client(app):
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        yield ac
