import json
from contextlib import asynccontextmanager
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from database import get_database_url
from repositories.postgres import ItemRepository, UserRepository


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def connection():
    migrations = Path(__file__).resolve().parents[2] / "db" / "migrations"
    conn = await asyncpg.connect(get_database_url())
    transaction = conn.transaction()
    await transaction.start()
    try:
        # The relay and cleanup read entire tables. Keep unrelated tasks out of the test.
        schema = f"test_queue_{uuid4().hex}"
        await conn.execute(f'CREATE SCHEMA "{schema}"')
        await conn.execute(f'SET LOCAL search_path TO "{schema}"')
        for migration in sorted(migrations.glob("V*.sql")):
            await conn.execute(migration.read_text())
        yield conn
    finally:
        await transaction.rollback()
        await conn.close()


@pytest.fixture
def pool(connection):
    class TestPool:
        @asynccontextmanager
        async def acquire(self, *, timeout=None):
            yield connection

    return TestPool()


@pytest.fixture
async def item_id(connection):
    seller_id = await UserRepository(connection).create("Иван", "Петров", False, 0)
    return await ItemRepository(connection).create(seller_id, "Велосипед", "Складной", 1, 0)


@pytest.fixture
async def event(client, connection, item_id):
    response = await client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code in (200, 202)
    payload = await connection.fetchval("SELECT payload FROM outbox")
    return json.loads(payload)
