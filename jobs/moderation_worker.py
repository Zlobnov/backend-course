import asyncio
import json
import logging
import os
import random
import signal
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError
from prometheus_client import Counter, Histogram, start_http_server
from pydantic import AwareDatetime, BaseModel, Field, ValidationError
from redis.exceptions import RedisError

from database import get_database_url
from jobs.kafka import BROKERS, DLQ, REQUESTS
from repositories.cache import open_cache, task_key
from repositories.postgres import ItemRepository
from services import moderation
from services.moderation import ModerationService
from services.tracing import configure_logging, trace_scope

logger = logging.getLogger(__name__)

messages = Counter("moderation_messages_total", "Final outcome per message", ["status"])
for status in ("completed", "duplicate", "failed"):
    messages.labels(status=status)
retries = Counter("moderation_retries_total", "Retries after a temporary failure")
dlq = Counter("moderation_dlq_total", "Messages published to the dead letter queue")
# Сюда входят ожидание в очереди, до трёх вызовов модели и паузы между ними.
task_e2e = Histogram(
    "moderation_task_e2e_seconds", "Seconds from task creation to final status",
    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 15, 30, 60, 120, 300, 600),
)


class TemporaryModerationError(Exception):
    attempts = 1


class PermanentModerationError(Exception):
    attempts = 1


class Event(BaseModel):
    event_id: UUID
    item_id: int = Field(strict=True, gt=0, le=2_147_483_647)
    task_id: int = Field(strict=True, gt=0, le=2_147_483_647)
    created_at: AwareDatetime


def backoff_delay(attempt: int, base=0.25, max_delay=8.0, jitter=0.1) -> float:
    return min(base * 2 ** attempt, max_delay) + random.uniform(0, jitter)


async def claim_event(connection, event_id: UUID) -> bool:
    inserted = await connection.fetchval(
        "INSERT INTO processed_events (event_id) VALUES ($1) "
        "ON CONFLICT DO NOTHING RETURNING event_id", event_id,
    )
    if inserted is None:
        logger.info("Повтор события %s, пропускаю", event_id)
    return inserted is not None


async def process_event(pool, event: dict, cache) -> str:
    try:
        job = Event.model_validate(event)
    except ValidationError as error:
        raise PermanentModerationError(str(error)) from error

    try:
        async with pool.acquire(timeout=1) as connection:
            if await connection.fetchval(
                "SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)", job.event_id
            ):
                return "duplicate"
            task = await connection.fetchrow(
                "SELECT item_id, status FROM moderation_results WHERE id = $1",
                job.task_id,
            )
            if task is None or task["item_id"] != job.item_id:
                raise PermanentModerationError("Задача или объявление не найдены")
            if task["status"] != "pending":
                return "duplicate"
            ad = await ItemRepository(connection).get_for_prediction(job.item_id)
            if ad is None:
                raise PermanentModerationError("Объявление не найдено")

        result = await moderation.run_model(lambda: ModerationService.has_violation(ad), sync=False)

        # Пока работала модель, другой воркер мог завершить задачу, а /close — удалить её.
        async with pool.acquire(timeout=1) as connection, connection.transaction():
            if not await claim_event(connection, job.event_id):
                return "duplicate"
            elapsed = await connection.fetchval(
                "UPDATE moderation_results SET status = 'completed', "
                "is_violation = $2, processed_at = clock_timestamp() "
                "WHERE id = $1 AND status = 'pending' AND item_id = $3 "
                "RETURNING extract(epoch FROM processed_at - created_at)::float8",
                job.task_id, result, job.item_id,
            )
            if elapsed is None:
                if await connection.fetchval(
                    "SELECT 1 FROM moderation_results WHERE id = $1 AND item_id = $2",
                    job.task_id, job.item_id,
                ):
                    return "duplicate"
                raise PermanentModerationError("Задача или объявление не найдены")
            await cache.delete(task_key(job.task_id))
        task_e2e.observe(elapsed)
        return "completed"
    except (asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError, asyncpg.InterfaceError,
            asyncpg.SerializationError, asyncpg.DeadlockDetectedError, OSError, TimeoutError,
            moderation.ModelError) as error:
        raise TemporaryModerationError(str(error) or type(error).__name__) from error


async def handle_with_retry(pool, event: dict, cache) -> str:
    for attempt in range(3):
        try:
            return await process_event(pool, event, cache)
        except PermanentModerationError as error:
            error.attempts = attempt + 1
            raise
        except TemporaryModerationError as error:
            error.attempts = attempt + 1
            if attempt == 2:
                raise
            await asyncio.sleep(backoff_delay(attempt))
            retries.inc()


async def handle_message(pool, producer, record, cache) -> None:
    headers = dict(getattr(record, "headers", ()) or ())
    request_id = headers.get("trace_id") or b"-"
    with trace_scope(request_id.decode(errors="replace")):
        status = await process_message(pool, producer, record, cache)
        messages.labels(status=status).inc()
        logger.info("Воркер обработал сообщение %s:%s, статус %s",
                    record.partition, record.offset, status)


async def process_message(pool, producer, record, cache) -> str:
    # Для битого JSON в DLQ сохраняем исходный текст сообщения.
    raw = record.value or b""
    message = raw.decode("utf-8", errors="replace")
    try:
        try:
            message = json.loads(raw)
        except (ValueError, UnicodeDecodeError) as error:
            raise PermanentModerationError("Некорректный JSON") from error
        return await handle_with_retry(pool, message, cache)
    except (TemporaryModerationError, PermanentModerationError) as error:
        failure = {
            "message": message, "error_type": type(error).__name__, "error_message": str(error),
            "attempts": error.attempts, "failed_at": datetime.now(timezone.utc).isoformat(),
            "topic": record.topic, "partition": record.partition, "offset": record.offset,
        }

    # При недоступной БД или DLQ исключение прервёт цикл до коммита offset.
    elapsed = None
    async with pool.acquire(timeout=1) as connection, connection.transaction():
        if isinstance(message, dict):
            try:
                event_id = UUID(str(message.get("event_id")))
            except ValueError:
                event_id = None
            if event_id is not None and not await claim_event(connection, event_id):
                return "duplicate"
            task_id = message.get("task_id")
            if type(task_id) is int and 0 < task_id <= 2_147_483_647:
                elapsed = await connection.fetchval(
                    "UPDATE moderation_results SET status = 'failed', error_message = $2, "
                    "processed_at = clock_timestamp() WHERE id = $1 AND status = 'pending' "
                    "RETURNING extract(epoch FROM processed_at - created_at)::float8",
                    task_id, failure["error_message"],
                )
                if elapsed is not None:
                    await cache.delete(task_key(task_id))
        await producer.send_and_wait(
            DLQ, value=json.dumps(failure, ensure_ascii=False).encode(), key=record.key,
            headers=getattr(record, "headers", ()),
        )
        dlq.inc()
    if elapsed is not None:
        task_e2e.observe(elapsed)
    return "failed"


async def consume(pool, consumer, producer, stop: asyncio.Event, cache) -> None:
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=1)
        for records in batches.values():
            for record in records:
                await handle_message(pool, producer, record, cache)
                partition = TopicPartition(record.topic, record.partition)
                await consumer.commit({partition: record.offset + 1})


async def main():
    start_http_server(int(os.getenv("WORKER_METRICS_PORT", "8001")))
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    while not stop.is_set():
        consumer = AIOKafkaConsumer(
            REQUESTS, group_id="moderation-worker", bootstrap_servers=BROKERS,
            enable_auto_commit=False, auto_offset_reset="earliest",
        )
        producer = AIOKafkaProducer(bootstrap_servers=BROKERS, acks="all")
        try:
            await producer.start()
            await consumer.start()
            async with (
                asyncpg.create_pool(get_database_url(), min_size=0, max_size=1) as pool,
                open_cache() as cache,
            ):
                await consume(pool, consumer, producer, stop, cache)
        except (KafkaError, RedisError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Связь с хранилищем или брокером прервана: %s", error)
        finally:
            await consumer.stop()
            await producer.stop()
        if not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=1)
            except TimeoutError:
                pass


if __name__ == "__main__":
    configure_logging()
    asyncio.run(main())
