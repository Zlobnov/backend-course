import asyncio
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock
from uuid import UUID

import asyncpg
import pytest
from aiokafka import TopicPartition
from prometheus_client import REGISTRY

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_one, update_metrics
from repositories.cache import ResultCache
from repositories.tasks import TaskRepository
from services import moderation
from services.moderation import ModerationService
from services.tracing import trace_id


pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_model")]


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels)


@pytest.fixture
def record(event):
    return SimpleNamespace(
        topic="moderation.requests", partition=1, offset=8, key=str(event["item_id"]).encode(),
        value=json.dumps(event).encode(),
    )


@pytest.mark.integration
async def test_relay_sends_only_unpublished_events(connection, event):
    producer = AsyncMock()
    await connection.execute("UPDATE outbox SET created_at = now() - interval '30 seconds'")
    await update_metrics(connection)
    count = sample("outbox_unpublished")
    age = sample("outbox_oldest_unpublished_age_seconds")
    assert await publish_one(connection, producer)
    await update_metrics(connection)
    assert count - sample("outbox_unpublished") == 1
    assert age - sample("outbox_oldest_unpublished_age_seconds") == pytest.approx(30)
    args = producer.send_and_wait.await_args
    assert args.args[0] == "moderation.requests"
    assert args.kwargs["key"] == str(event["item_id"]).encode()
    assert json.loads(args.kwargs["value"]) == event
    assert await connection.fetchval("SELECT published_at IS NOT NULL FROM outbox")
    assert not await publish_one(connection, producer)
    producer.send_and_wait.assert_awaited_once()


@pytest.mark.integration
async def test_trace_passes_through_outbox_and_kafka(
    client, item_id, connection, pool, stub_cache, monkeypatch
):
    outer = trace_id.get()
    response = await client.post(
        "/async_predict", json={"item_id": item_id}, headers={"X-Request-ID": "test-trace"}
    )
    assert response.headers["X-Request-ID"] == "test-trace"
    assert await connection.fetchval("SELECT trace_id FROM outbox") == "test-trace"
    assert trace_id.get() == outer
    producer = AsyncMock()
    assert await publish_one(connection, producer)
    args = producer.send_and_wait.await_args.kwargs
    assert args["headers"] == [("trace_id", b"test-trace")]
    assert trace_id.get() == outer

    async def predict(callback, *, sync):
        assert not sync
        assert trace_id.get() == "test-trace"
        return callback()

    monkeypatch.setattr(moderation, "run_model", predict)
    message = SimpleNamespace(topic="moderation.requests", partition=0, offset=0, **args)
    await worker.handle_message(pool, producer, message, stub_cache)
    assert trace_id.get() == outer


@pytest.mark.integration
async def test_publish_failure_leaves_event_for_retry(connection, event):
    producer = AsyncMock()
    producer.send_and_wait.side_effect = TimeoutError("broker unavailable")
    with pytest.raises(TimeoutError):
        await publish_one(connection, producer)
    assert await connection.fetchval("SELECT published_at FROM outbox") is None
    producer.send_and_wait.side_effect = None
    assert await publish_one(connection, producer)


@pytest.mark.integration
async def test_duplicate_event_runs_prediction_once(stub_cache, pool, event, connection, monkeypatch, record):
    predict = Mock(wraps=ModerationService.has_violation)
    monkeypatch.setattr(ModerationService, "has_violation", predict)
    completed = sample("moderation_messages_total", status="completed")
    duplicates = sample("moderation_messages_total", status="duplicate")
    timings = sample("moderation_task_e2e_seconds_count")
    await worker.handle_message(pool, AsyncMock(), record, stub_cache)
    await worker.handle_message(pool, AsyncMock(), record, stub_cache)
    assert sample("moderation_messages_total", status="completed") - completed == 1
    assert sample("moderation_messages_total", status="duplicate") - duplicates == 1
    assert sample("moderation_task_e2e_seconds_count") - timings == 1
    predict.assert_called_once()
    assert await connection.fetchval("SELECT event_id FROM processed_events") == UUID(event["event_id"])
    row = await connection.fetchrow("SELECT status, is_violation, processed_at FROM moderation_results")
    assert row["status"] == "completed" and row["is_violation"] is True
    assert row["processed_at"] is not None


@pytest.mark.integration
async def test_temporary_failures_then_success(stub_cache, pool, event, record, connection, monkeypatch):
    original = worker.process_event
    calls = 0

    async def unstable_process(pool, message, cache):
        nonlocal calls
        calls += 1
        if calls < 3:
            raise worker.TemporaryModerationError("timeout")
        return await original(pool, message, cache)

    sleep = AsyncMock()
    producer = AsyncMock()
    monkeypatch.setattr(worker, "process_event", unstable_process)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    before = sample("moderation_retries_total")
    await worker.handle_message(pool, producer, record, stub_cache)
    assert sample("moderation_retries_total") - before == 2
    assert calls == 3 and sleep.await_count == 2
    producer.send_and_wait.assert_not_awaited()
    assert await connection.fetchval("SELECT status FROM moderation_results") == "completed"


@pytest.mark.parametrize("scenario,attempts", [
    ("completed", 1), ("missing_item", 1), ("connection_error", 3),
])
async def test_worker_invalidates_task_on_final_status(monkeypatch, scenario, attempts):
    event = {
        "event_id": "d95d8540-a676-43d9-a317-287c02feba07",
        "item_id": 7, "task_id": 8, "created_at": "2026-12-01T10:00:00Z",
    }
    record = SimpleNamespace(
        topic="moderation.requests", partition=1, offset=8, key=b"7", value=json.dumps(event).encode(),
    )
    connection = MagicMock()
    connection.fetchval = AsyncMock()
    connection.fetchrow = AsyncMock(return_value={"item_id": 7, "status": "pending"})
    connection.fetchval.side_effect = [True] if scenario == "connection_error" else [False, True]
    failures = 0

    @asynccontextmanager
    async def acquire(*, timeout):
        nonlocal failures
        # После трёх ошибок подключения база снова доступна для записи failed.
        if scenario == "connection_error" and failures < 3:
            failures += 1
            raise asyncpg.PostgresConnectionError("offline")
        yield connection

    ad = None if scenario == "missing_item" else SimpleNamespace(is_verified_seller=False, images_qty=0)
    monkeypatch.setattr(worker.ItemRepository, "get_for_prediction", AsyncMock(return_value=ad))
    complete, fail = AsyncMock(return_value=0.1), AsyncMock(return_value=0.1)
    monkeypatch.setattr(TaskRepository, "complete", complete)
    monkeypatch.setattr(TaskRepository, "fail", fail)
    sleep, producer, redis = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)

    await worker.handle_message(SimpleNamespace(acquire=acquire), producer, record, ResultCache(redis))
    redis.delete.assert_awaited_once_with("moderation:task:8")
    assert sleep.await_count == attempts - 1
    if scenario == "completed":
        complete.assert_awaited_once_with(8, 7, True)
        fail.assert_not_awaited()
        producer.send_and_wait.assert_not_awaited()
    else:
        complete.assert_not_awaited()
        producer.send_and_wait.assert_awaited_once()
        sent = producer.send_and_wait.await_args
        assert sent.args == ("moderation.requests.dlq",)
        assert sent.kwargs["key"] == record.key
        payload = json.loads(sent.kwargs["value"])
        assert payload["message"] == event
        assert payload["attempts"] == attempts
        if scenario == "connection_error":
            assert failures == 3
            assert payload["error_type"] == "TemporaryModerationError"
            assert payload["error_message"] == "offline"
        else:
            assert payload["error_type"] == "PermanentModerationError"
            assert payload["error_message"] == "Объявление не найдено"
        fail.assert_awaited_once_with(8, payload["error_message"])


@pytest.mark.parametrize("failure", [TimeoutError, moderation.ModelError])
async def test_worker_retries_model_without_holding_connection(stub_cache, monkeypatch, failure):
    task = {
        "event_id": "d95d8540-a676-43d9-a317-287c02feba07",
        "item_id": 1, "task_id": 1, "created_at": "2026-12-01T10:00:00Z",
    }
    connection = AsyncMock()
    connection.fetchval.return_value = False
    connection.fetchrow.return_value = {"item_id": 1, "status": "pending"}
    busy = False

    @asynccontextmanager
    async def acquire(*, timeout):
        nonlocal busy
        busy = True
        try:
            yield connection
        finally:
            busy = False

    async def fail_model():
        assert not busy
        raise failure()

    monkeypatch.setattr(worker.ItemRepository, "get_for_prediction", AsyncMock())
    monkeypatch.setattr(moderation, "model_delay", fail_model)
    monkeypatch.setattr(worker, "backoff_delay", lambda attempt: 0)
    before = sample("moderation_retries_total")
    with pytest.raises(worker.TemporaryModerationError) as error:
        await worker.handle_with_retry(SimpleNamespace(acquire=acquire), task, stub_cache)
    assert error.value.attempts == 3
    assert isinstance(error.value.__cause__, failure)
    assert sample("moderation_retries_total") - before == 2


@pytest.mark.parametrize(("error_class", "attempts"), [(worker.TemporaryModerationError, 3),
                                                      (worker.PermanentModerationError, 1)])
@pytest.mark.integration
async def test_failed_task_moves_to_dlq(stub_cache, pool, event, record, connection, monkeypatch, error_class, attempts):
    process = AsyncMock(side_effect=error_class("test error"))
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "process_event", process)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    producer = AsyncMock()
    retries = sample("moderation_retries_total")
    dlq = sample("moderation_dlq_total")
    failed = sample("moderation_messages_total", status="failed")
    await worker.handle_message(pool, producer, record, stub_cache)
    assert sample("moderation_retries_total") - retries == attempts - 1
    assert sample("moderation_dlq_total") - dlq == 1
    assert sample("moderation_messages_total", status="failed") - failed == 1
    assert process.await_count == attempts
    assert sleep.await_count == attempts - 1
    producer.send_and_wait.assert_awaited_once()
    args = producer.send_and_wait.await_args
    assert args.args[0] == "moderation.requests.dlq"
    assert args.kwargs["key"] == record.key
    dlq = json.loads(args.kwargs["value"])
    assert dlq["message"] == event
    assert dlq["error_type"] == error_class.__name__
    assert dlq["error_message"] == "test error"
    assert dlq["attempts"] == attempts
    assert dlq["failed_at"]
    assert (dlq["topic"], dlq["partition"], dlq["offset"]) == ("moderation.requests", 1, 8)
    row = await connection.fetchrow("SELECT status, is_violation, error_message FROM moderation_results")
    assert row["status"] == "failed" and row["is_violation"] is None
    assert "test error" in row["error_message"]


@pytest.mark.integration
async def test_dlq_outage_leaves_offset_and_task_for_redelivery(stub_cache, pool, connection, event, record):
    await connection.execute("DELETE FROM advertisements WHERE id = $1", event["item_id"])
    partition = TopicPartition(record.topic, record.partition)
    consumer, producer = AsyncMock(), AsyncMock()
    consumer.getmany.return_value = {partition: [record]}
    producer.send_and_wait.side_effect = TimeoutError("DLQ offline")
    dlq = sample("moderation_dlq_total")
    with pytest.raises(TimeoutError):
        await worker.consume(pool, consumer, producer, asyncio.Event(), stub_cache)
    assert sample("moderation_dlq_total") - dlq == 0
    consumer.commit.assert_not_awaited()
    assert await connection.fetchval("SELECT status FROM moderation_results") == "pending"
    assert await connection.fetchval("SELECT count(*) FROM processed_events") == 0

    producer.send_and_wait.side_effect = None
    await worker.handle_message(pool, producer, record, stub_cache)
    assert await connection.fetchval("SELECT status FROM moderation_results") == "failed"
    failure = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert failure["error_type"] == "PermanentModerationError" and failure["attempts"] == 1
    await worker.handle_message(pool, producer, record, stub_cache)
    assert producer.send_and_wait.await_count == 2  # Failed publish, successful retry, then duplicate.
    assert sample("moderation_dlq_total") - dlq == 1


async def test_shutdown_commits_in_flight_message_before_exit(stub_cache, monkeypatch):
    stop = asyncio.Event()
    partition = TopicPartition("moderation.requests", 2)
    record = SimpleNamespace(topic=partition.topic, partition=partition.partition, offset=17)
    consumer = AsyncMock()
    consumer.getmany.return_value = {partition: [record]}
    sequence = []

    async def handle(*args):
        stop.set()
        sequence.append("processed")

    async def commit(offsets):
        assert offsets == {partition: 18}
        sequence.append("committed")

    consumer.commit.side_effect = commit
    monkeypatch.setattr(worker, "handle_message", handle)
    await worker.consume(Mock(), consumer, AsyncMock(), stop, stub_cache)
    assert sequence == ["processed", "committed"]
    consumer.getmany.assert_awaited_once()


@pytest.mark.parametrize(("attempt", "expected"), [(0, 0.25), (1, 0.5), (2, 1.0), (12, 8.0)])
@pytest.mark.parametrize("jitter_fraction", [0.0, 0.37, 1.0])
def test_backoff_with_jitter(monkeypatch, attempt, expected, jitter_fraction):
    def uniform(left, right):
        assert left == 0.0 and right == 0.1
        return right * jitter_fraction

    monkeypatch.setattr(worker.random, "uniform", uniform)
    assert worker.backoff_delay(attempt) == pytest.approx(expected + 0.1 * jitter_fraction)
