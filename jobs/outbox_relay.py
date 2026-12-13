import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from database import get_database_url
from jobs.kafka import BROKERS

logger = logging.getLogger(__name__)


async def publish_one(connection, producer) -> bool:
    async with connection.transaction():
        # Второй relay может взять другой ключ, но не обогнать раннее событие того же ключа.
        row = await connection.fetchrow("""
            SELECT o.id, o.topic, o.key, o.payload FROM outbox o
            WHERE o.published_at IS NULL AND NOT EXISTS (
                SELECT 1 FROM outbox prev WHERE prev.topic = o.topic AND prev.key = o.key
                  AND prev.id < o.id AND prev.published_at IS NULL
            )
            ORDER BY o.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED
        """)
        if row is None:
            return False
        await producer.send_and_wait(row["topic"], key=row["key"].encode(), value=row["payload"].encode())
        await connection.execute("UPDATE outbox SET published_at = now() WHERE id = $1", row["id"])
        return True


async def main():
    while True:
        producer = AIOKafkaProducer(bootstrap_servers=BROKERS, acks="all")
        try:
            await producer.start()
            async with asyncpg.create_pool(get_database_url(), min_size=1, max_size=1) as pool:
                while True:
                    async with pool.acquire() as connection:
                        sent = await publish_one(connection, producer)
                    if not sent:
                        await asyncio.sleep(0.5)
        except (KafkaError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Публикация отложена: %s", error)
        finally:
            await producer.stop()
        await asyncio.sleep(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
