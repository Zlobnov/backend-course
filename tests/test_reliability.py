import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from database import get_database_url
from main import app
from repositories.cache import ResultCache
from repositories.postgres import ItemRepository
from routers.predict import get_prediction_repository
from schemas import Advertisement
from services import moderation
from services.tracing import trace_id


pytestmark = pytest.mark.anyio
AD = Advertisement(seller_id=4, is_verified_seller=False, item_id=42, name="Стол",
                   description="Деревянный", category=1, images_qty=0)


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def pool():
    connection = MagicMock()
    connection.fetchval = AsyncMock(return_value=1)
    pool = SimpleNamespace(acquire=AsyncMock(return_value=connection), release=AsyncMock())
    return pool


@pytest.fixture
def redis():
    client = AsyncMock()
    client.get.return_value = None
    return client


@pytest.fixture
async def api(pool, redis, monkeypatch):
    monkeypatch.setattr(app, "state", SimpleNamespace(pool=pool, cache=ResultCache(redis)))
    async with AsyncClient(
        transport=ASGITransport(app=app, raise_app_exceptions=False), base_url="http://test"
    ) as client:
        yield client


async def test_route_template_and_unmatched(api, monkeypatch):
    repo = AsyncMock()
    repo.get_task.return_value = {"status": "pending"}
    monkeypatch.setitem(app.dependency_overrides, get_prediction_repository, lambda: repo)
    known = dict(method="GET", path="/moderation_result/{task_id}", status="200")
    unknown = dict(method="GET", path="unmatched", status="404")
    before = sample("http_requests_total", **known)
    missing = sample("http_requests_total", **unknown)
    for task_id in (1, 2):
        assert (await api.get(f"/moderation_result/{task_id}")).status_code == 200
        assert REGISTRY.get_sample_value(
            "http_requests_total", {**known, "path": f"/moderation_result/{task_id}"}
        ) is None
    assert (await api.get("/does-not-exist")).status_code == 404
    assert sample("http_requests_total", **known) - before == 2
    assert sample("http_requests_total", **unknown) - missing == 1


async def test_unhandled_exception(api, monkeypatch):
    repo = AsyncMock()
    repo.get_task.side_effect = RuntimeError("test")
    monkeypatch.setitem(app.dependency_overrides, get_prediction_repository, lambda: repo)
    labels = dict(method="GET", path="/moderation_result/{task_id}", status="500")
    count = sample("http_requests_total", **labels)
    active = sample("http_in_flight_requests")
    response = await api.get("/moderation_result/1", headers={"X-Request-ID": "failed-request"})
    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "failed-request"
    assert sample("http_requests_total", **labels) - count == 1
    assert sample("http_in_flight_requests") == active


async def test_trace_is_unique_and_not_a_label(api):
    outer = trace_id.get()
    first, second = await asyncio.gather(api.get("/"), api.get("/"))
    ids = {first.headers["X-Request-ID"], second.headers["X-Request-ID"]}
    assert len(ids) == 2 and all(ids)
    assert trace_id.get() == outer
    metrics = (await api.get("/metrics")).text
    assert "trace_id=" not in metrics
    assert all(value not in metrics for value in ids)


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict?item_id=42"])
async def test_model_timeout(api, endpoint, monkeypatch):
    monkeypatch.setattr(ItemRepository, "get_for_prediction", AsyncMock(return_value=AD))
    monkeypatch.setattr(moderation, "MODEL_DELAY_MIN_S", 0.02)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MAX_S", 0.02)
    monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", 0.002)
    before = sample("model_predictions_total", result="timeout")
    active = sample("model_in_flight")
    response = await api.post(endpoint, json=AD.model_dump())
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1
    assert sample("model_in_flight") == active


async def test_injected_failure_frees_slot(api, monkeypatch, fast_model):
    slots = asyncio.Semaphore(1)
    monkeypatch.setattr(moderation, "slots", slots)
    monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 1)
    before = sample("model_predictions_total", result="error")
    assert (await api.post("/predict", json=AD.model_dump())).status_code == 503
    assert sample("model_predictions_total", result="error") - before == 1
    assert not slots.locked()


@pytest.mark.parametrize("endpoint", ["/predict", "/simple_predict?item_id=42"])
async def test_load_shedding(api, monkeypatch, endpoint, fast_model):
    monkeypatch.setattr(ItemRepository, "get_for_prediction", AsyncMock(return_value=AD))
    monkeypatch.setattr(moderation, "slots", asyncio.Semaphore(1))
    monkeypatch.setattr(moderation, "MODEL_QUEUE_TIMEOUT_S", 0.002)
    before = sample("model_rejected_total")
    async with moderation.slots:
        response = await api.post(endpoint, json=AD.model_dump())
        assert response.status_code == 503
        assert response.headers["Retry-After"] == "1"
        assert sample("model_rejected_total") - before == 1
        moderation.model_delay.assert_not_awaited()
        assert await moderation.run_model(lambda: True, sync=False)
    assert (await api.post(endpoint, json=AD.model_dump())).status_code == 200


async def test_redis_disconnect(api, pool, redis, monkeypatch, fast_model):
    redis.get.side_effect = redis.set.side_effect = ConnectionError("offline")
    monkeypatch.setattr(ItemRepository, "get_for_prediction", AsyncMock(return_value=AD))
    before = sample("cache_requests_total", result="error")
    response = await api.post("/simple_predict?item_id=42")
    assert response.status_code == 200 and response.json() is True
    assert sample("cache_requests_total", result="error") - before == 2
    assert pool.acquire.await_count == pool.release.await_count == 2


async def test_close_during_inference_does_not_restore_cache(api, pool, redis, monkeypatch):
    monkeypatch.setattr(ItemRepository, "get_for_prediction", AsyncMock(side_effect=[AD, None]))

    async def delay():
        pool.release.assert_awaited_once()

    monkeypatch.setattr(moderation, "model_delay", delay)
    assert (await api.post("/simple_predict?item_id=42")).status_code == 404
    redis.set.assert_not_awaited()


async def test_exhausted_pool(api, pool):
    pool.acquire.side_effect = TimeoutError()
    before = sample("db_pool_timeouts_total")
    assert (await api.post("/simple_predict?item_id=42")).status_code == 503
    assert sample("db_pool_timeouts_total") - before == 1
    pool.acquire.assert_awaited_once_with(timeout=0.2)


@pytest.mark.parametrize("postgres_ok,redis_ok,code,body", [
    (True, True, 200, {"status": "ok"}),
    (False, True, 503, {"status": "unavailable", "dependency": "postgres"}),
    (True, False, 200, {"status": "degraded", "dependency": "redis"}),
    (False, False, 503, {"status": "unavailable", "dependency": "postgres"}),
])
async def test_health(api, pool, redis, postgres_ok, redis_ok, code, body):
    if not postgres_ok:
        pool.acquire.return_value.fetchval.side_effect = TimeoutError()
    if not redis_ok:
        redis.ping.side_effect = ConnectionError()
    assert (await api.get("/health/live")).status_code == 200
    pool.acquire.assert_not_awaited()
    redis.ping.assert_not_awaited()
    response = await api.get("/health/ready")
    assert response.status_code == code and response.json() == body
    pool.acquire.return_value.fetchval.assert_awaited_once_with("SELECT 1")
    metrics = (await api.get("/metrics")).text
    for path in ("/metrics", "/health/live", "/health/ready"):
        assert f'path="{path}"' not in metrics


@pytest.mark.integration
async def test_real_pool_recovers_after_exhaustion(api, monkeypatch):
    async with asyncpg.create_pool(get_database_url(), min_size=1, max_size=1) as pool:
        monkeypatch.setattr(app.state, "pool", pool)
        async with pool.acquire():
            async with asyncio.timeout(1):
                response = await api.post("/simple_predict?item_id=42")
            assert response.status_code == 503
        assert (await api.get("/health/ready")).json() == {"status": "ok"}
