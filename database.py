import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import Request
from prometheus_client import Counter, Gauge

in_use = Gauge("db_pool_in_use", "Checked out PostgreSQL connections")
timeouts = Counter("db_pool_timeouts_total", "Timed out waiting for PostgreSQL")


class DatabaseUnavailable(Exception):
    pass


def get_database_url() -> str:
    return os.environ.get(
        "DATABASE_URL", "postgresql://postgres:postgres@localhost:5435/hw"
    )


@asynccontextmanager
async def open_connection(pool: asyncpg.Pool | None = None):
    if pool is None:  # Однократный запуск скрипта наполнения БД.
        connection = await asyncpg.connect(get_database_url(), timeout=3)
        try:
            yield connection
        finally:
            await connection.close()
        return

    try:
        connection = await pool.acquire(timeout=0.2)
    except TimeoutError as error:
        timeouts.inc()
        raise DatabaseUnavailable from error
    except (OSError, asyncpg.PostgresConnectionError, asyncpg.CannotConnectNowError) as error:
        raise DatabaseUnavailable from error
    with in_use.track_inprogress():
        try:
            yield connection
        finally:
            await pool.release(connection, timeout=1)


async def get_connection(request: Request) -> AsyncIterator[asyncpg.Connection]:
    async with open_connection(request.app.state.pool) as connection:
        yield connection
