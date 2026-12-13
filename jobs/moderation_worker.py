import asyncio
import json
import logging
import random
import signal
from datetime import datetime, timezone
from uuid import UUID

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError
from pydantic import AwareDatetime, BaseModel, Field, ValidationError
from redis.exceptions import RedisError

from database import get_database_url
from jobs.kafka import BROKERS, DLQ, REQUESTS
from repositories.cache import open_cache, task_key
from repositories.postgres import ItemRepository
from services import moderation
from services.moderation import ModerationService

logger = logging.getLogger(__name__)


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


async def process_event(pool, event: dict, cache) -> None:
    try:
        job = Event.model_validate(event)
    except ValidationError as error:
        raise PermanentModerationError(str(error)) from error

    try:
        async with pool.acquire() as connection, connection.transaction():
            if not await claim_event(connection, job.event_id):
                return
            task = await connection.fetchrow(
                "SELECT item_id, status FROM moderation_results WHERE id = $1 FOR UPDATE",
                job.task_id,
            )
            if task is None or task["item_id"] != job.item_id:
                raise PermanentModerationError("Задача или объявление не найдены")
            if task["status"] != "pending":
                return
            ad = await ItemRepository(connection).get_for_prediction(job.item_id)
            if ad is None:
                raise PermanentModerationError("Объявление не найдено")
            await moderation.model_delay()
            result = ModerationService.has_violation(ad)
            await connection.execute(
                "UPDATE moderation_results SET status = 'completed', "
                "is_violation = $2, processed_at = now() WHERE id = $1",
                job.task_id, result,
            )
            await cache.delete(task_key(job.task_id))
    except (asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError, asyncpg.InterfaceError,
            asyncpg.SerializationError, asyncpg.DeadlockDetectedError, OSError, TimeoutError) as error:
        raise TemporaryModerationError(str(error)) from error


async def handle_with_retry(pool, event: dict, cache) -> None:
    for attempt in range(3):
        try:
            await process_event(pool, event, cache)
            return
        except PermanentModerationError as error:
            error.attempts = attempt + 1
            raise
        except TemporaryModerationError as error:
            error.attempts = attempt + 1
            if attempt == 2:
                raise
            await asyncio.sleep(backoff_delay(attempt))


async def handle_message(pool, producer, record, cache) -> None:
    # Для битого JSON в DLQ сохраняем исходный текст сообщения.
    raw = record.value or b""
    message = raw.decode("utf-8", errors="replace")
    try:
        try:
            message = json.loads(raw)
        except (ValueError, UnicodeDecodeError) as error:
            raise PermanentModerationError("Некорректный JSON") from error
        await handle_with_retry(pool, message, cache)
        return
    except (TemporaryModerationError, PermanentModerationError) as error:
        failure = {
            "message": message, "error_type": type(error).__name__, "error_message": str(error),
            "attempts": error.attempts, "failed_at": datetime.now(timezone.utc).isoformat(),
            "topic": record.topic, "partition": record.partition, "offset": record.offset,
        }

    # При недоступной БД или DLQ исключение прервёт цикл до коммита offset.
    async with pool.acquire() as connection, connection.transaction():
        if isinstance(message, dict):
            try:
                event_id = UUID(str(message.get("event_id")))
            except ValueError:
                event_id = None
            if event_id is not None and not await claim_event(connection, event_id):
                return
            task_id = message.get("task_id")
            if type(task_id) is int and 0 < task_id <= 2_147_483_647:
                changed = await connection.fetchval(
                    "UPDATE moderation_results SET status = 'failed', error_message = $2, "
                    "processed_at = now() WHERE id = $1 AND status = 'pending' RETURNING id",
                    task_id, failure["error_message"],
                )
                if changed is not None:
                    await cache.delete(task_key(task_id))
        await producer.send_and_wait(
            DLQ, value=json.dumps(failure, ensure_ascii=False).encode(), key=record.key,
        )


async def consume(pool, consumer, producer, stop: asyncio.Event, cache) -> None:
    while not stop.is_set():
        batches = await consumer.getmany(timeout_ms=500, max_records=1)
        for records in batches.values():
            for record in records:
                await handle_message(pool, producer, record, cache)
                partition = TopicPartition(record.topic, record.partition)
                await consumer.commit({partition: record.offset + 1})


async def main():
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
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
