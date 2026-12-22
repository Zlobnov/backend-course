import asyncio
import logging
from uuid import uuid4

import asyncpg

from database import get_database_url
from services.tracing import configure_logging, trace_scope

CLEANUP_LOCK = 651208
logger = logging.getLogger(__name__)


async def cleanup(connection) -> bool:
    if not await connection.fetchval("SELECT pg_try_advisory_lock($1::bigint)", CLEANUP_LOCK):
        return False
    try:
        async with connection.transaction():
            await connection.execute(
                "DELETE FROM outbox WHERE published_at < now() - interval '1 day'"
            )
            await connection.execute(
                "DELETE FROM processed_events WHERE processed_at < now() - interval '7 days'"
            )
        return True
    finally:
        await connection.execute("SELECT pg_advisory_unlock($1::bigint)", CLEANUP_LOCK)


async def main():
    connection = await asyncpg.connect(get_database_url())
    try:
        if await cleanup(connection):
            logger.info("Очистка outbox и processed_events завершена")
        else:
            logger.info("Очистка пропущена, блокировка занята")
    finally:
        await connection.close()


if __name__ == "__main__":
    configure_logging()
    with trace_scope(uuid4().hex):
        asyncio.run(main())
