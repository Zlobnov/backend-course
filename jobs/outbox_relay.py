import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import Gauge, start_http_server

from database import get_database_url
from jobs.kafka import BROKERS
from services.tracing import configure_logging, trace_scope

logger = logging.getLogger(__name__)

unpublished = Gauge("outbox_unpublished", "Events waiting to be published")
oldest_age = Gauge("outbox_oldest_unpublished_age_seconds", "Age of oldest waiting event")


async def update_metrics(connection):
    row = await connection.fetchrow("""
        SELECT count(*) AS pending,
               coalesce(extract(epoch FROM now() - min(created_at)), 0)::float8 AS age
        FROM outbox WHERE published_at IS NULL
    """)
    unpublished.set(row["pending"])
    oldest_age.set(row["age"])


async def monitor_outbox(pool):
    # Даже когда Kafka не отвечает, нужно видеть, как растёт очередь.
    while True:
        try:
            async with pool.acquire(timeout=1) as connection:
                await update_metrics(connection)
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Не удалось измерить outbox: %s", error)
        await asyncio.sleep(1)


async def publish_one(connection, producer) -> bool:
    async with connection.transaction():
        # Второй relay может взять другой ключ, но не обогнать раннее событие того же ключа.
        row = await connection.fetchrow("""
            SELECT o.id, o.topic, o.key, o.payload, o.trace_id FROM outbox o
            WHERE o.published_at IS NULL AND NOT EXISTS (
                SELECT 1 FROM outbox prev WHERE prev.topic = o.topic AND prev.key = o.key
                  AND prev.id < o.id AND prev.published_at IS NULL
            )
            ORDER BY o.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED
        """)
        if row is None:
            return False
        with trace_scope(row["trace_id"]):
            await producer.send_and_wait(
                row["topic"], key=row["key"].encode(), value=row["payload"].encode(),
                headers=[("trace_id", row["trace_id"].encode())],
            )
            logger.info("Relay отправил событие outbox %s в %s", row["id"], row["topic"])
            await connection.execute("UPDATE outbox SET published_at = now() WHERE id = $1", row["id"])
        return True


async def publish(pool):
    while True:
        producer = AIOKafkaProducer(bootstrap_servers=BROKERS, acks="all")
        try:
            await producer.start()
            while True:
                async with pool.acquire(timeout=1) as connection:
                    sent = await publish_one(connection, producer)
                if not sent:
                    await asyncio.sleep(0.5)
        except (KafkaError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Публикация отложена: %s", error)
        finally:
            await producer.stop()
        await asyncio.sleep(1)


async def main():
    start_http_server(8002)
    async with asyncpg.create_pool(get_database_url(), min_size=0, max_size=2) as pool:
        async with asyncio.TaskGroup() as group:
            group.create_task(monitor_outbox(pool))
            group.create_task(publish(pool))


if __name__ == "__main__":
    configure_logging()
    asyncio.run(main())
