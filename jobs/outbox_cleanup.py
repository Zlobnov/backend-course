import asyncio

import asyncpg

from database import get_database_url

CLEANUP_LOCK = 651208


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
        await cleanup(connection)
    finally:
        await connection.close()


if __name__ == "__main__":
    asyncio.run(main())
