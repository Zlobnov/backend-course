import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg


def get_database_url() -> str:
    return os.environ.get(
        "DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw"
    )


async def get_connection() -> AsyncIterator[asyncpg.Connection]:
    connection = await asyncpg.connect(get_database_url())
    try:
        yield connection
    finally:
        await connection.close()


open_connection = asynccontextmanager(get_connection)
