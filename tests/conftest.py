from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from database import get_connection
from main import app
from repositories.cache import ResultCache
from repositories.predictions import PredictionRepository
from routers.predict import get_prediction_repository
from services import moderation


@pytest.fixture
def fast_model(monkeypatch):
    monkeypatch.setattr(moderation, "model_delay", AsyncMock())


@pytest.fixture
def stub_cache():
    cache = AsyncMock(spec=ResultCache)
    cache.get_task.return_value = None
    cache.get_item.return_value = None
    return cache


@pytest.fixture
async def client(connection, monkeypatch, stub_cache):
    async def test_connection():
        return connection

    @asynccontextmanager
    async def connect():
        yield connection

    monkeypatch.setitem(app.dependency_overrides, get_connection, test_connection)
    monkeypatch.setitem(
        app.dependency_overrides, get_prediction_repository,
        lambda: PredictionRepository(stub_cache, connect),
    )
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
        yield http
