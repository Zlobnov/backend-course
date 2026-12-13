import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from aiokafka import TopicPartition

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_one
from services.moderation import ModerationService


pytestmark = [pytest.mark.anyio, pytest.mark.usefixtures("fast_model")]


@pytest.fixture
def record(event):
    return SimpleNamespace(
        topic="moderation.requests", partition=1, offset=8, key=str(event["item_id"]).encode(),
        value=json.dumps(event).encode(),
    )


@pytest.mark.integration
async def test_relay_sends_only_unpublished_events(connection, event):
    producer = AsyncMock()
    assert await publish_one(connection, producer)
    args = producer.send_and_wait.await_args
    assert args.args[0] == "moderation.requests"
    assert args.kwargs["key"] == str(event["item_id"]).encode()
    assert json.loads(args.kwargs["value"]) == event
    assert await connection.fetchval("SELECT published_at IS NOT NULL FROM outbox")
    assert not await publish_one(connection, producer)
    producer.send_and_wait.assert_awaited_once()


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
async def test_duplicate_event_runs_prediction_once(stub_cache, pool, event, connection, monkeypatch):
    predict = Mock(wraps=ModerationService.has_violation)
    monkeypatch.setattr(ModerationService, "has_violation", predict)
    await worker.process_event(pool, event, stub_cache)
    await worker.process_event(pool, event, stub_cache)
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
    await worker.handle_message(pool, producer, record, stub_cache)
    assert calls == 3 and sleep.await_count == 2
    producer.send_and_wait.assert_not_awaited()
    assert await connection.fetchval("SELECT status FROM moderation_results") == "completed"


@pytest.mark.parametrize(("error_class", "attempts"), [(worker.TemporaryModerationError, 3),
                                                      (worker.PermanentModerationError, 1)])
@pytest.mark.integration
async def test_failed_task_moves_to_dlq(stub_cache, pool, event, record, connection, monkeypatch, error_class, attempts):
    process = AsyncMock(side_effect=error_class("test error"))
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "process_event", process)
    monkeypatch.setattr(worker.asyncio, "sleep", sleep)
    producer = AsyncMock()
    await worker.handle_message(pool, producer, record, stub_cache)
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
    with pytest.raises(TimeoutError):
        await worker.consume(pool, consumer, producer, asyncio.Event(), stub_cache)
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
