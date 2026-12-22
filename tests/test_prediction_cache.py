from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import uuid4

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient

from database import get_connection, get_database_url
from jobs.moderation_worker import handle_message
from main import app
from repositories.cache import ResultCache, open_cache
from repositories.postgres import ItemRepository, UserRepository
from repositories.predictions import PredictionRepository
from repositories.tasks import TaskRepository
from routers.predict import get_prediction_repository
from services import moderation


pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.parametrize("method,lookup,value", [
    ("get_task", "get_task", {"task_id": 7, "status": "pending"}),
    ("predict_item", "get_item", False),
])
async def test_hit_does_not_open_database(stub_cache, method, lookup, value):
    read_cache = getattr(stub_cache, lookup)
    read_cache.return_value = value
    connect = Mock(side_effect=AssertionError("cache hit opened PostgreSQL"))
    repo = PredictionRepository(stub_cache, connect)
    assert await getattr(repo, method)(7) == value
    read_cache.assert_awaited_once_with(7)
    stub_cache.set_task.assert_not_awaited()
    stub_cache.set_item.assert_not_awaited()
    connect.assert_not_called()


@pytest.mark.parametrize("row", [None, {"task_id": 8, "status": "completed", "is_violation": False}])
async def test_task_miss_reads_database_and_caches_existing_row(monkeypatch, stub_cache, row):
    lookup = AsyncMock(return_value=row)
    monkeypatch.setattr(TaskRepository, "get", lookup)

    @asynccontextmanager
    async def connect():
        yield MagicMock()

    repo = PredictionRepository(stub_cache, connect)
    assert await repo.get_task(8) == row
    stub_cache.get_task.assert_awaited_once_with(8)
    lookup.assert_awaited_once_with(8)
    if row is None:
        stub_cache.set_task.assert_not_awaited()
    else:
        stub_cache.set_task.assert_awaited_once_with(8, row)


async def test_item_miss_writes_negative_prediction(monkeypatch, stub_cache, fast_model):
    ad = SimpleNamespace(is_verified_seller=True, images_qty=0)
    lookup = AsyncMock(return_value=ad)
    monkeypatch.setattr(ItemRepository, "get_for_prediction", lookup)

    @asynccontextmanager
    async def connect():
        yield MagicMock()

    repo = PredictionRepository(stub_cache, connect)
    assert await repo.predict_item(7) is False
    stub_cache.get_item.assert_awaited_once_with(7)
    stub_cache.set_item.assert_awaited_once_with(7, False)
    lookup.assert_awaited_with(7, lock=True)


async def test_close_invalidates_item_and_all_its_tasks(monkeypatch):
    close = AsyncMock(return_value=True)
    delete = AsyncMock(return_value=[8, 9])
    monkeypatch.setattr(ItemRepository, "close", close)
    monkeypatch.setattr(TaskRepository, "delete_for_item", delete)

    @asynccontextmanager
    async def connect():
        yield MagicMock()

    redis = AsyncMock()
    repo = PredictionRepository(ResultCache(redis), connect)
    assert await repo.close(7)
    close.assert_awaited_once_with(7)
    delete.assert_awaited_once_with(7)
    redis.delete.assert_awaited_once_with("moderation:item:7", "moderation:task:8", "moderation:task:9")


async def test_model_delay_uses_sample_without_blocking(monkeypatch):
    sample = Mock(return_value=2.75)
    sleep = AsyncMock()
    monkeypatch.setattr(moderation.random, "uniform", sample)
    monkeypatch.setattr(moderation.asyncio, "sleep", sleep)
    await moderation.model_delay()
    sample.assert_called_once_with(0.1, 6.0)
    sleep.assert_awaited_once_with(2.75)


@pytest.fixture
async def real_cache():
    async with open_cache() as cache:
        yield cache


@pytest.mark.integration
async def test_redis_stores_values_with_ttl_and_deletes_multiple_keys(real_cache):
    task_id, item_id = uuid4().int, uuid4().int
    first, second = f"moderation:task:{task_id}", f"moderation:item:{item_id}"
    try:
        assert await real_cache.get_task(task_id) is None
        await real_cache.set_task(task_id, {"is_violation": None, "status": "pending"})
        await real_cache.set_item(item_id, False)
        assert await real_cache.get_task(task_id) == {"is_violation": None, "status": "pending"}
        assert await real_cache.get_item(item_id) is False
        for key in (first, second):
            assert 295 <= await real_cache.client.ttl(key) <= 300
        await real_cache.delete_item(item_id, [task_id])
        assert await real_cache.client.exists(first, second) == 0
    finally:
        await real_cache.delete_item(item_id, [task_id])


@pytest.fixture
async def connection():
    conn = await asyncpg.connect(get_database_url())
    tx = conn.transaction()
    await tx.start()
    try:
        yield conn
    finally:
        await tx.rollback()
        await conn.close()


@pytest.fixture
async def item(connection, real_cache):
    seller_id = await UserRepository(connection).create("Ян", "Серов", True, 0)
    item_id = await ItemRepository(connection).create(seller_id, "Стол", "Деревянный", 3, 0)
    try:
        yield item_id
    finally:
        await real_cache.delete_item(item_id, [])


@pytest.fixture
def pool(connection):
    @asynccontextmanager
    async def acquire(*, timeout=None):
        yield connection

    return SimpleNamespace(acquire=acquire)


@pytest.fixture
async def http(connection, pool, real_cache, monkeypatch, fast_model):
    async def get_test_connection():
        return connection

    repo = PredictionRepository(real_cache, pool.acquire)
    monkeypatch.setitem(app.dependency_overrides, get_connection, get_test_connection)
    monkeypatch.setitem(app.dependency_overrides, get_prediction_repository, lambda: repo)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest.fixture
async def create_task(http, real_cache, item):
    task_ids = []

    async def create():
        response = await http.post("/async_predict", json={"item_id": item})
        assert response.status_code == 200
        task_id = response.json()["task_id"]
        task_ids.append(task_id)
        return task_id

    yield create
    for task_id in task_ids:
        await real_cache.delete_task(task_id)


@pytest.mark.integration
@pytest.mark.parametrize("deleted,status", [(False, "completed"), (True, "failed")])
async def test_worker_invalidates_cached_pending(
    http, create_task, connection, item, pool, real_cache, deleted, status
):
    task_id = await create_task()
    url = f"/moderation_result/{task_id}"
    assert (await http.get(url)).json()["status"] == "pending"
    assert (await real_cache.get_task(task_id))["status"] == "pending"
    payload = await connection.fetchval(
        "SELECT payload FROM outbox WHERE key = $1 AND payload->>'task_id' = $2",
        str(item), str(task_id),
    )
    if deleted:
        await connection.execute("DELETE FROM advertisements WHERE id = $1", item)
    producer = AsyncMock()
    record = SimpleNamespace(topic="moderation.requests", partition=0, offset=0,
                             value=payload.encode(), key=str(item).encode())
    await handle_message(pool, producer, record, real_cache)
    assert await real_cache.get_task(task_id) is None
    result = (await http.get(url)).json()
    assert result["status"] == status
    assert await real_cache.get_task(task_id) == result
    if deleted:
        assert result["error_message"]
        producer.send_and_wait.assert_awaited_once()
    else:
        assert result["is_violation"] is False
        producer.send_and_wait.assert_not_awaited()


@pytest.mark.integration
async def test_close_clears_item_and_all_task_results(http, connection, item, create_task, real_cache):
    params = {"item_id": item}
    first = await http.post("/simple_predict", params=params)
    assert first.status_code == 200 and first.json() is False
    assert await real_cache.get_item(item) is False
    await http.post("/simple_predict", params=params)
    moderation.model_delay.assert_awaited_once()

    tasks = [await create_task(), await create_task()]
    for task in tasks:
        result = await http.get(f"/moderation_result/{task}")
        assert result.status_code == 200
        assert await real_cache.get_task(task) == result.json()

    for _ in range(2):
        response = await http.post("/close", params=params)
        assert response.status_code == 200
        assert response.json() == {"item_id": item, "is_closed": True}
    assert await connection.fetchval("SELECT is_closed FROM advertisements WHERE id=$1", item)
    assert await connection.fetchval("SELECT count(*) FROM moderation_results WHERE item_id=$1", item) == 0
    assert await real_cache.get_item(item) is None
    for task in tasks:
        assert await real_cache.get_task(task) is None
        assert (await http.get(f"/moderation_result/{task}")).status_code == 404
    assert (await http.post("/simple_predict", params=params)).status_code == 404
    assert (await http.post("/async_predict", json=params)).status_code == 404


@pytest.mark.integration
async def test_close_missing_item(http, connection, item):
    await connection.execute("DELETE FROM advertisements WHERE id=$1", item)
    assert (await http.post("/close", params={"item_id": item})).status_code == 404
